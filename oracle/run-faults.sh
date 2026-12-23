#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=scripts/pg-cluster.sh
source "$repo_root/scripts/pg-cluster.sh"
cluster_root="$(mktemp -d "${TMPDIR:-/tmp}/oban-faults.XXXXXX")"
port=${GRIND_ORACLE_FAULT_PGPORT:-$((20000 + RANDOM % 20000))}
output=${GRIND_ORACLE_FAULT_OUTPUT:-"$repo_root/oracle/results/$(date -u +%Y%m%dT%H%M%SZ)-$$"}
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
create_databases oban_resilience
GRIND_OBAN_TEST_DATABASE_URL="$(database_url oban_resilience)"
export GRIND_OBAN_TEST_DATABASE_URL
(
  cd "$repo_root/oracle"
  mix compile --warnings-as-errors
)
python3 -m unittest discover -s "$repo_root/oracle" -p 'test_*.py' -v
python3 "$repo_root/oracle/faults.py" --database-url "$GRIND_OBAN_TEST_DATABASE_URL" --output "$output" "$@"
echo "Oban independent-VM evidence: $output"
