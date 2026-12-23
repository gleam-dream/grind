#!/usr/bin/env bash
set -euo pipefail

# The tests of the benchmark harness on a disposable cluster: the Python tests,
# then bench/'s own `gleam test`, which proves that the audits, the preload
# guard and the instrumentation reject what they must. It measures nothing, so
# `scripts/ci.sh full` runs it; the benchmark runs stay out of CI.

port=${GRIND_BENCH_PGPORT:-$((20000 + RANDOM % 20000))}
root="$(mktemp -d "${TMPDIR:-/tmp}/grind-bench-test.XXXXXX")"
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
bench_root="$repo_root/bench"
# shellcheck source=scripts/pg-cluster.sh
source "$repo_root/scripts/pg-cluster.sh"

cleanup() {
  local status=$?
  stop_cluster || status=1
  if [[ "$status" != 0 && -f "$root/postgres.log" ]]; then
    echo "PostgreSQL log of the failed bench tests:" >&2
    tail -n 100 "$root/postgres.log" >&2
  fi
  rm -rf "$root"
  return "$status"
}
trap cleanup EXIT

python3 -B -m unittest discover -s "$bench_root/test" -p 'test_*.py'

start_bench_cluster "$root" "$port"
create_bench_databases grind_bench_test grind_bench_schema_drift

python3 "$repo_root/scripts/prepare-dependencies.py" --clean "$bench_root"

marker="$root/bench-test-ran"
: >"$marker"
(
  cd "$bench_root"
  GRIND_BENCH_TEST_DATABASE_URL="$(database_url grind_bench_test)" \
  GRIND_BENCH_TEST_SCHEMA_DRIFT_URL="$(database_url grind_bench_schema_drift)" \
  GRIND_BENCH_TEST_MARKER="$marker" \
    gleam test
)
for contract in \
  bench-audit-i1a-red-then-green-passed \
  bench-audit-extra-job-rows-red-then-green-passed \
  bench-audit-submission-count-red-then-green-passed \
  bench-audit-i1b-red-then-green-passed \
  bench-audit-i2-red-then-green-passed \
  bench-audit-i2-duplicate-effects-red-then-green-passed \
  bench-audit-i2-authorized-replay-red-then-green-passed \
  bench-audit-i3-red-then-green-passed \
  bench-audit-i3-quarantine-red-then-green-passed \
  bench-audit-i4-red-then-green-passed \
  bench-audit-i5-missing-ack-red-then-green-passed \
  bench-audit-i5-ack-without-terminal-red-then-green-passed \
  bench-audit-i5-duplicate-ack-red-then-green-passed \
  bench-audit-i5-state-mismatch-red-then-green-passed \
  bench-audit-i6-red-then-green-passed \
  bench-audit-i6-log-scan-red-then-green-passed \
  bench-audit-i7-red-then-green-passed \
  bench-audit-quarantine-real-wiring-passed \
  bench-audit-forwarder-dropped-real-wiring-passed \
  bench-preload-schema-matches-clean-passed \
  bench-preload-column-missing-red-then-green-passed \
  bench-preload-unmirrored-required-column-red-then-green-passed \
  bench-preload-column-by-column-passed \
  bench-instrumentation-lease-log-red-then-green-passed \
  bench-instrumentation-real-ack-delay-passed \
  bench-instrumentation-per-target-activation-passed \
  bench-instrumentation-unrenewed-expiry-visible-passed \
  bench-audit-t2-final-classification-passed; do
  if ! grep -q "$contract" "$marker"; then
    echo "bench contract did not execute: $contract" >&2
    exit 1
  fi
done

echo "bench: audit checker and preload guard mutation tests passed"
