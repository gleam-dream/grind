#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=scripts/pg-cluster.sh
source "$repo_root/scripts/pg-cluster.sh"
cluster_root="$(mktemp -d "${TMPDIR:-/tmp}/grind-resilience.XXXXXX")"
port=${GRIND_RESILIENCE_PGPORT:-$((20000 + RANDOM % 20000))}
output=${GRIND_RESILIENCE_OUTPUT:-"$repo_root/resilience/results/$(date -u +%Y%m%dT%H%M%SZ)-$$"}
if [[ -e "$output" ]]; then
  echo "Refusing to overwrite existing evidence: $output" >&2
  rm -rf "$cluster_root"
  exit 1
fi
mkdir -p "$(dirname "$output")"
cleanup() {
  local status=$?
  stop_cluster 2>/dev/null || status=1
  if [[ -f "$cluster_root/postgres.log" ]]; then
    mkdir -p "$output" || status=1
    cp "$cluster_root/postgres.log" "$output/postgres.log" || status=1
  fi
  rm -rf "$cluster_root" || status=1
  return "$status"
}
trap cleanup EXIT
start_cluster "$cluster_root" "$port" synchronous_commit=on
create_databases grind_resilience
export RESILIENCE_PGDATA="$cluster_root/data"
(
  cd "$repo_root/resilience"
  gleam build
)
mkdir -p "$(dirname "$output")"
python3 "$repo_root/resilience/run.py" \
  --database-url "$(database_url grind_resilience)" \
  --output "$output" "$@"
echo "Resilience evidence: $output"
