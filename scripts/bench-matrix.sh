#!/usr/bin/env bash
set -euo pipefail

# Item 13: drives the full (reduced-representative, see the L1/L7 point
# lists below) L1 and L7 matrices reproducibly against a disposable
# PostgreSQL cluster, with item 10's grind_a/grind_ctl role split, item 7's
# DB-timestamp timing (handled inside `grind_bench/load` itself), item 8's
# "≥3 repeats, discard a warm-up, report mean/min/max", and item 9's DB CPU
# + pg_stat_statements bucket split (also handled inside `grind_bench/load`,
# via GRIND_BENCH_PG_DATA_DIR). Writes every CSV to
# `bench/results/<date>-<commit>/` (item 13's own provenance requirement);
# raw per-tick JSONL stays gitignored under that directory's own `raw/`.
#
# Not scripts/bench-smoke.sh: that script is bench's own gate (mutation
# tests + one 1k-job smoke run) and is never meant to run the full matrix.
# This script starts its own disposable cluster the same way, but never
# touches scripts/bench-smoke.sh or scripts/test-postgres.sh.
#
# Usage: scripts/bench-matrix.sh [l1|l7|l2|l3|l4|l5|l6|all]  (default: all)

what="${1:-all}"
case "$what" in
  l1|l2|l3|l4|l5|l6|l6t1|l6t2|l7|all) ;;
  *) echo "unknown matrix: $what" >&2; exit 2 ;;
esac

port=${GRIND_BENCH_PGPORT:-$((20000 + RANDOM % 20000))}
root="$(mktemp -d "${TMPDIR:-/tmp}/grind-bench-matrix.XXXXXX")"
results_reserved=0
delay_proxy_pid=""
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
bench_root="$repo_root/bench"
# shellcheck source=scripts/pg-cluster.sh
source "$repo_root/scripts/pg-cluster.sh"

cleanup() {
  local status=$?
  # Retain warm-up context on any matrix failure. It may include earlier
  # successful warm-ups; logs and diagnostic outcomes identify the failed phase.
  if [[ "$status" != 0 && "$results_reserved" == 1 && -d "${warmup_dir:-}" ]]; then
    mkdir "$results_dir/warmup-results-on-failure" || status=1
    cp -R "$warmup_dir/." "$results_dir/warmup-results-on-failure/" || status=1
  fi
  if [[ -n "$delay_proxy_pid" ]]; then kill "$delay_proxy_pid" 2>/dev/null || true; fi
  if [[ "${BENCH_KEEP:-0}" == "1" ]]; then
    if [[ "$results_reserved" == 1 ]]; then
      cp "$root/postgres.log" "$results_dir/postgres.log" || status=1
    fi
    echo "BENCH_KEEP=1: leaving cluster running at 127.0.0.1:$port (data dir: $root/data)"
    echo "  stop it later with: pg_ctl -D '$root/data' -m immediate stop"
    return "$status"
  fi
  stop_cluster || status=1
  if [[ "$results_reserved" == 1 ]]; then
    cp "$root/postgres.log" "$results_dir/postgres.log" || status=1
  fi
  rm -rf "$root"
  return "$status"
}
trap cleanup EXIT

start_cluster "$root" "$port" \
  shared_preload_libraries=pg_stat_statements \
  log_lock_waits=on \
  deadlock_timeout=100 \
  track_io_timing=on \
  max_connections=600 \
  synchronous_standby_names=grind_bench_never_standby \
  synchronous_commit=local

createuser -h 127.0.0.1 -p "$port" -U grind --superuser grind_a
createuser -h 127.0.0.1 -p "$port" -U grind --superuser grind_ctl
create_databases grind_bench
run_sql grind_bench -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"

printf 'Disposable PostgreSQL %s at 127.0.0.1:%s (matrix run)\n' "$(postgres --version | awk '{print $3}')" "$port"

GRIND_BENCH_DATABASE_URL="$(database_url grind_bench grind_a)"
export GRIND_BENCH_DATABASE_URL
GRIND_BENCH_CTL_DATABASE_URL="$(database_url grind_bench grind_ctl)"
export GRIND_BENCH_CTL_DATABASE_URL
export GRIND_BENCH_NETWORK_DELAY_MS="${GRIND_BENCH_NETWORK_DELAY_MS:-0}"
if [[ "$GRIND_BENCH_NETWORK_DELAY_MS" != "0" ]]; then
  proxy_port=$((port + 1))
  python3 "$bench_root/network_delay.py" --listen-port "$proxy_port" --upstream-port "$port" --delay-ms "$GRIND_BENCH_NETWORK_DELAY_MS" --ready "$root/proxy-ready" &
  delay_proxy_pid=$!
  for _ in $(seq 1 100); do
    [[ -f "$root/proxy-ready" ]] && break
    kill -0 "$delay_proxy_pid"
    sleep 0.05
  done
  [[ -f "$root/proxy-ready" ]] || { echo "delay proxy did not start" >&2; exit 1; }
  export GRIND_BENCH_DATABASE_URL="postgres://grind_a@127.0.0.1:$proxy_port/grind_bench?sslmode=disable"
fi
export GRIND_BENCH_POSTGRES_LOG="$root/postgres.log"
export GRIND_BENCH_PG_DATA_DIR="$root/data"
GRIND_BENCH_COMMIT="$(cd "$repo_root" && git rev-parse --short HEAD)"
export GRIND_BENCH_COMMIT
if [[ -n "$(cd "$repo_root" && git status --porcelain)" ]]; then
  export GRIND_BENCH_DIRTY=1
else
  export GRIND_BENCH_DIRTY=0
fi

results_dir="${GRIND_BENCH_RESULTS_DIR:-$bench_root/results/$(date +%Y-%m-%dT%H%M%S)-${GRIND_BENCH_COMMIT}}"
warmup_dir="$root/warmup-results"
export GRIND_BENCH_RESULTS_DIR="$results_dir"
python3 "$repo_root/scripts/bench-provenance.py" --reserve-dir "$results_dir"
results_reserved=1
mkdir -p "$warmup_dir"

GRIND_BENCH_SOURCE_SHA256="$(python3 "$repo_root/scripts/bench-provenance.py" --digest)"
export GRIND_BENCH_SOURCE_SHA256
python3 "$repo_root/scripts/bench-provenance.py" "$results_dir/provenance.json" "$@"
echo "commit=$GRIND_BENCH_COMMIT dirty=$GRIND_BENCH_DIRTY results_dir=$results_dir"

(cd "$bench_root" && gleam build)

repeats=${GRIND_BENCH_REPEATS:-3}
[[ "$repeats" -ge 3 ]] || { echo "at least three measured repeats required" >&2; exit 1; }

# job_count consumers concurrency queues cost_ms
l1_points=(
  "12000 1 10 1 0"
  "20000 2 10 1 0"
  "10000 1 50 1 0"
  "30000 4 10 2 0"
  "25000 4 10 1 10"
)

# job_count consumers concurrency
l7_points=(
  "9000 1 50"
  "33000 5 10"
  "46000 10 5"
)

# Zero, 100k and one million retained rows; actual counts and plans are retained.
l2_points=(
  "1 50 0 10000"
  "1 50 100000 10000"
  "1 50 1000000 10000"
  "1 250 0 10000"
  "1 250 100000 10000"
  "1 250 1000000 10000"
  "8 50 0 10000"
  "8 50 100000 10000"
  "8 50 1000000 10000"
  "8 250 0 10000"
  "8 250 100000 10000"
  "8 250 1000000 10000"
)

# arrival_per_sec duration_ms -- fixed 4xC10 shape, baked into run_l3 itself.
l3_points=(
  "50 5000"
  "200 5000"
  "1000 5000"
)

# Fixed resource budget and equal work; enough duration for lock sampling.
l4_points=(
  "4 hot 40000"
  "16 hot 40000"
  "64 hot 40000"
  "4 cold 40000"
  "16 cold 40000"
  "64 cold 40000"
)

# pruner_on duration_ms
l5_points=(
  "0 10000"
  "1 10000"
)

# Minimum 3L handler duration, staggered across one further lease.
l6t1_points=(
  "4 4 90000"
  "10 10 90000"
  "50 50 90000"
)

# Targeted default-scale profiles: K sweep at the actual minimum 4D,
# representative boundary cases at the former minimum and default lease.
# Every tuple is k deadline lease delay concurrency main_pool; each consumer
# also reserves one renewal connection, reported separately in the CSV.
l6t2_points=()
for delay in 3200 4800; do
  for k in 0 3 4 5 6 7 8; do
    l6t2_points+=("$k 4000 16000 $delay 10 10")
  done
  for lease in 24000 30000; do
    for k in 0 5 8; do
      l6t2_points+=("$k 4000 $lease $delay 10 10")
    done
  done
done
# Opt-in selected stress points, not a cartesian expansion of every axis.
if [[ "${GRIND_BENCH_T2_STRESS:-0}" == "1" ]]; then
  l6t2_points+=(
    "8 4000 16000 3200 50 50"
    "8 4000 16000 4800 50 50"
    "8 4000 16000 3200 50 10"
    "8 4000 16000 4800 50 10"
  )
fi
# An explicit file can select a reproducible subset or extra resource shapes.
# Rows contain exactly: K D L ACK_delay concurrency main_pool (positive ints).
if [[ -n "${GRIND_BENCH_T2_PROFILES:-}" ]]; then
  cp "$GRIND_BENCH_T2_PROFILES" "$results_dir/t2-profiles.txt"
  l6t2_points=()
  while read -r k d lease delay concurrency pool extra; do
    [[ -z "${k:-}" || "$k" == \#* ]] && continue
    [[ -z "${extra:-}" && "$k $d $lease $delay $concurrency $pool" =~ ^[0-9]+\ [0-9]+\ [0-9]+\ [0-9]+\ [0-9]+\ [0-9]+$ ]] || { echo "invalid T2 profile row" >&2; exit 1; }
    l6t2_points+=("$k $d $lease $delay $concurrency $pool")
  done < "$results_dir/t2-profiles.txt"
  [[ "${#l6t2_points[@]}" -gt 0 ]] || { echo "empty T2 profile file" >&2; exit 1; }
fi

# Preserve the actual selected workload shapes so evidence validation does not
# maintain a second matrix configuration.
{
  printf 'suite=%s\nrepeats=%s\n' "$what" "$repeats"
  printf 'l1 %s\n' "${l1_points[@]}"
  printf 'l2 %s\n' "${l2_points[@]}"
  printf 'l3 %s\n' "${l3_points[@]}"
  printf 'l4 %s\n' "${l4_points[@]}"
  printf 'l5 %s\n' "${l5_points[@]}"
  printf 'l6_t1 %s\n' "${l6t1_points[@]}"
  printf 'l6_t2 %s\n' "${l6t2_points[@]}"
  printf 'l7 %s\n' "${l7_points[@]}"
} > "$results_dir/matrix-points.txt"

# run_points <load command> <point ...>
#
# Runs every point as one discarded warm-up and then the measured repeats. A
# point holds the command's own arguments, in order, without the repeat.
run_points() {
  local command=$1 point repeat arguments
  shift
  for point in "$@"; do
    read -r -a arguments <<< "$point"
    echo "== $command $point =="
    echo "  warm-up (discarded)"
    (cd "$bench_root" && GRIND_BENCH_RESULTS_DIR="$warmup_dir" gleam run -m grind_bench/load -- "$command" "${arguments[@]}" 0)
    for repeat in $(seq 1 "$repeats"); do
      echo "  repeat $repeat"
      (cd "$bench_root" && gleam run -m grind_bench/load -- "$command" "${arguments[@]}" "$repeat")
    done
  done
}

# selected <suite ...>: whether the requested suite is one of these, or all.
selected() {
  [[ "$what" == all || " $* " == *" $what "* ]]
}

if selected l1; then run_points l1 "${l1_points[@]}"; fi
if selected l7; then
  run_points l7 "${l7_points[@]}"
  echo "== profile 1x50 (coordinator profiling) =="
  (cd "$bench_root" && gleam run -m grind_bench/load -- profile 9000 1 50)
  echo "== profile 5x10 (coordinator profiling) =="
  (cd "$bench_root" && gleam run -m grind_bench/load -- profile 33000 5 10)
fi
if selected l2; then run_points l2 "${l2_points[@]}"; fi
if selected l3; then run_points l3 "${l3_points[@]}"; fi
if selected l4; then run_points l4 "${l4_points[@]}"; fi
if selected l5; then run_points l5 "${l5_points[@]}"; fi
if selected l6 l6t1; then run_points l6t1 "${l6t1_points[@]}"; fi
if selected l6 l6t2; then run_points l6t2 "${l6t2_points[@]}"; fi

[[ "$(python3 "$repo_root/scripts/bench-provenance.py" --digest)" == "$GRIND_BENCH_SOURCE_SHA256" ]] || { echo "source changed during matrix; evidence invalid" >&2; exit 1; }
echo "matrix run complete: $results_dir"
