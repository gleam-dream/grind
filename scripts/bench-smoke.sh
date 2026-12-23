#!/usr/bin/env bash
set -euo pipefail

# The short benchmark run: the harness tests (scripts/test-bench.sh), then the
# 1k-job smoke scenario, which exits non-zero (via `grind_bench_ffi:halt/1`) if
# the audit fails, then the activation checks. The tests also run in
# `scripts/ci.sh full`; the runs below do not, because they depend on the host.
#
# BENCH_KEEP=1 leaves the cluster running for interactive follow-up (`psql`,
# another `gleam run -m grind_bench/load -- ...` call, re-reading
# `bench/results/*/raw/*.jsonl`).

port=${GRIND_BENCH_PGPORT:-$((20000 + RANDOM % 20000))}
root="$(mktemp -d "${TMPDIR:-/tmp}/grind-bench-postgres.XXXXXX")"
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
bench_root="$repo_root/bench"
# shellcheck source=scripts/pg-cluster.sh
source "$repo_root/scripts/pg-cluster.sh"
results_dir="${GRIND_BENCH_RESULTS_DIR:-$repo_root/.ci-results/bench-smoke-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$(dirname "$results_dir")"
mkdir "$results_dir"

cleanup() {
  local status=$?
  if [[ -f "$root/postgres.log" ]]; then cp "$root/postgres.log" "$results_dir/postgres.log" || status=1; fi
  if [[ "${BENCH_KEEP:-0}" == "1" ]]; then
    echo "BENCH_KEEP=1: leaving cluster running at 127.0.0.1:$port (data dir: $root/data)"
    echo "  stop it later with: pg_ctl -D '$root/data' -m immediate stop"
    return "$status"
  fi
  stop_cluster || status=1
  rm -rf "$root"
  return "$status"
}
trap cleanup EXIT

bash "$repo_root/scripts/test-bench.sh"

start_bench_cluster "$root" "$port"
create_bench_databases grind_bench

printf 'Disposable PostgreSQL %s at 127.0.0.1:%s (bench database, roles grind_a/grind_ctl)\n' "$(postgres --version | awk '{print $3}')" "$port"

bench_database_url="$(database_url grind_bench grind_a)"
bench_ctl_database_url="$(database_url grind_bench grind_ctl)"

GRIND_BENCH_COMMIT="$(git -C "$repo_root" rev-parse HEAD)"
export GRIND_BENCH_COMMIT
export GRIND_BENCH_DIRTY=0
[[ -z "$(git -C "$repo_root" status --porcelain)" ]] || export GRIND_BENCH_DIRTY=1
GRIND_BENCH_SOURCE_SHA256="$(python3 "$repo_root/scripts/bench-provenance.py" --digest)"
export GRIND_BENCH_SOURCE_SHA256
python3 "$repo_root/scripts/bench-provenance.py" "$results_dir/provenance.json" "$@"
(
  cd "$bench_root"
  GRIND_BENCH_DATABASE_URL="$bench_database_url" \
  GRIND_BENCH_CTL_DATABASE_URL="$bench_ctl_database_url" \
  GRIND_BENCH_RESULTS_DIR="$results_dir" \
  GRIND_BENCH_POSTGRES_LOG="$root/postgres.log" \
  GRIND_BENCH_PG_DATA_DIR="$root/data" \
    gleam run -m grind_bench/load -- smoke 1000
)

echo "bench: smoke (1000 jobs) passed"

# Exercise repaired plan/arrival/pruning paths in the gate as well as their
# instrumentation units. These are activation checks, not a performance matrix.
for scenario in "l2 1 250 0 500" "l3 50 1000" "l5 0 3000" "l5 1 3000" "l7 40 1 4 1" "profile 40 1 4"; do
  read -r -a scenario_args <<< "$scenario"
  activation_log="$root/activation-${scenario// /-}.log"
  (
    cd "$bench_root"
    GRIND_BENCH_DATABASE_URL="$bench_database_url" \
    GRIND_BENCH_CTL_DATABASE_URL="$bench_ctl_database_url" \
    GRIND_BENCH_RESULTS_DIR="$results_dir" \
    GRIND_BENCH_POSTGRES_LOG="$root/postgres.log" \
    GRIND_BENCH_PG_DATA_DIR="$root/data" \
      gleam run -m grind_bench/load -- "${scenario_args[@]}"
  ) | tee "$activation_log"
  if [[ "$scenario" != l2* ]]; then
    grep -Eq '^completion_observer_stop_ack polls=([2-9]|[1-9][0-9]+) harness_pool_restart_retries=[0-9]+$' "$activation_log" || {
      echo "completion observer did not survive multiple queries and acknowledge stop" >&2
      exit 1
    }
    # A retried pgo pool restart keeps the run alive but makes it suspect as
    # evidence (docs/design/design.typ, "Benchmark method").
    grep -Eq ' harness_pool_restart_retries=0$' "$activation_log" || {
      echo "a harness pool restarted during $scenario; repeat the run" >&2
      exit 1
    }
  fi
done
# Exercise real completion-snapshot SQL and both shared sampler call sites.
python3 - "$results_dir" <<'PY_CHECK'
import json
from pathlib import Path
import sys
root = Path(sys.argv[1])
provenance = json.loads((root / "provenance.json").read_text())
for name in ("l7-1x4-r1.jsonl", "profile-1x4.jsonl"):
    data = json.loads((root / "raw" / (name + ".drain.json")).read_text())
    assert data["valid"] and data["outcome"] == "drained", data
    assert data["drain_timeout_ms"] == provenance["drain_timeout_ms"], data
    assert data["source_sha256"] == provenance["source_sha256"], data
    assert data["observer_stopped"] and data["sampler_covers_drain"], data
    assert data["sampler"]["ticks"] >= 2, data
    assert data["sampler"]["first_monotonic_ms"] <= data["drain_started_monotonic_ms"], data
    assert data["sampler"]["last_monotonic_ms"] >= data["drain_ended_monotonic_ms"], data
    counts = data["completion_snapshot"]
    for metric in ("submitted", "handler_started", "handler_completed", "durable_observed", "succeeded_receipts", "state:succeeded"):
        assert counts[metric] == data["expected_jobs"] == 40, (name, metric, data)
    assert sum(value for key, value in counts.items() if key.startswith("state:")) == 40, data
PY_CHECK
[[ "$(python3 "$repo_root/scripts/bench-provenance.py" --digest)" == "$GRIND_BENCH_SOURCE_SHA256" ]] || { echo "source changed during benchmark gate; evidence invalid" >&2; exit 1; }
echo "bench: query plans, open-loop, prune and full-drain sampling activation passed"
