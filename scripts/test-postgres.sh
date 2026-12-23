#!/usr/bin/env bash
set -euo pipefail

port=${GRIND_TEST_PGPORT:-$((20000 + RANDOM % 20000))}
root="$(mktemp -d "${TMPDIR:-/tmp}/grind-postgres.XXXXXX")"
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
oracle_results=${GRIND_ORACLE_RESULTS_ROOT:-"$repo_root/oracle/results/core-$(date -u +%Y%m%dT%H%M%SZ)-$$"}
log_dir=${GRIND_TEST_LOG_DIR:-"$repo_root/.ci-results/postgres-$(date -u +%Y%m%dT%H%M%SZ)-$$"}
mkdir -p "$log_dir"
# shellcheck source=scripts/pg-cluster.sh
source "$repo_root/scripts/pg-cluster.sh"
cleanup() {
  local status=$?
  if [[ -f "$root/postgres.log" ]]; then
    cp "$root/postgres.log" "$log_dir/postgres.log" || status=1
  fi
  stop_cluster || status=1
  if [[ -d "$oracle_results" && -f "$root/postgres.log" ]]; then
    cp "$root/postgres.log" "$oracle_results/postgres.log" || status=1
  fi
  rm -rf "$root"
  return "$status"
}
trap cleanup EXIT

# Guard against a repeat of the stale-pog-fork build-cache incident: Grind
# once depended on a `lostbean/pog` git fork, and after that dependency was
# dropped for vanilla Hex `pog`, a previously cached `build/` directory kept
# compiled BEAM artifacts from the old fork around, so `gleam test` silently
# ran against it instead of the manifest's own resolved (Hex) source —
# `gleam deps download` alone will not fix this, since it trusts
# `build/packages/packages.toml`'s own record of what is already downloaded
# rather than checking the package directories on disk. Refuse to proceed if
# either manifest still resolves `pog` from anything but Hex, and always run
# `gleam clean` first (the officially supported way to discard a project's
# `build/` directory, forcing every dependency to be downloaded and
# recompiled from the manifest's own sources) so a leftover compiled fork
# can never be silently reused even when the manifest itself is correct.
# This does cost a full rebuild on every gate run; accepted as the simplest
# guard that cannot itself drift from how `gleam` actually tracks its cache.
for manifest in "$repo_root/manifest.toml" "$repo_root/consumer/manifest.toml" "$repo_root/examples/usage/manifest.toml"; do
  if grep -E '^\s*\{ name = "pog",' "$manifest" | grep -qv 'source = "hex"'; then
    echo "$manifest resolves pog from a non-Hex source; refusing to run the gate against a forked dependency" >&2
    exit 1
  fi
done
# Preserve only configuration fingerprints to avoid redundant Hex resolution.
# Downloaded source, packages.toml and all compiled output are still discarded.
python3 "$repo_root/scripts/prepare-dependencies.py" --clean "$repo_root" "$repo_root/consumer" "$repo_root/examples/usage"

# grind_never_standby never connects, so ordinary commits (synchronous_commit=local)
# stay local and fast; a test that raises its own transaction's synchronous_commit
# back to "on" (see the lost-reply tests) will park in SyncRep until
# something terminates that backend — raising it anywhere else would hang forever.
start_cluster "$root" "$port" synchronous_standby_names=grind_never_standby synchronous_commit=local
create_databases \
  grind_test \
  grind_queue_test \
  oban_test \
  grind_oracle_test \
  oban_paired_test \
  grind_owner_a \
  grind_user_schema_fallback \
  grind_migration_collision_submissions \
  grind_migration_collision_resolutions \
  grind_schema_bad \
  grind_schema_fresh \
  grind_schema_markers \
  grind_schema_missing_jobs \
  grind_schema_missing_migrations \
  grind_schema_missing_resolutions \
  grind_schema_missing_ack \
  grind_schema_missing_attempt_sequence \
  grind_schema_missing_unique_submissions \
  grind_schema_missing_fk \
  grind_schema_atomic \
  grind_schema_concurrent \
  grind_schema_partial \
  grind_schema_upgrade \
  grind_schema_upgrade_fresh \
  grind_schema_future_foreign \
  grind_schema_shape \
  grind_schema_mixed_case \
  grind_consumer_test \
  grind_usage_test \
  grind_usage_cigogne \
  grind_repeatable_read_test \
  grind_quarantine_test \
  grind_fault_proxy \
  grind_migration_deadline \
  grind_migration_lock \
  grind_prune_test \
  grind_prune_owner_b \
  grind_squirrel_check \
  grind_cigogne_e2e \
  grind_cigogne_e2e_fresh \
  grind_cigogne_concurrent \
  grind_upgrade_lost_reply
# A dedicated database whose default session isolation is
# `repeatable read`, not this cluster's default `read committed`, so the
# uniqueness admission transaction's dependency on read-committed semantics
# (a plain read after an advisory-lock wait must see what committed while
# waiting) is exercised against a real, differently-configured PostgreSQL
# session rather than assumed from the cluster's own default.
run_sql grind_repeatable_read_test -c \
  "ALTER DATABASE grind_repeatable_read_test SET default_transaction_isolation = 'repeatable read'"

# Grind's schema is now available (applied to a dedicated, otherwise-unused
# database): check that Squirrel's generated src/grind/internal/sql.gleam is
# still up to date with src/**/sql/*.sql before running anything else. This
# is the only place a live database backs `gleam run -m squirrel check`;
# `nix flake check` stays database-free.
apply_migrations grind_squirrel_check "$repo_root"
(
  cd "$repo_root"
  DATABASE_URL="$(database_url grind_squirrel_check)" \
    gleam run -m squirrel check
)

printf 'Disposable PostgreSQL %s at 127.0.0.1:%s (Grind and Oban test databases)\n' "$(postgres --version | awk '{print $3}')" "$port"
GRIND_TEST_DATABASE_URL="$(database_url grind_test)" \
GRIND_TEST_QUEUE_DATABASE_URL="$(database_url grind_queue_test)" \
GRIND_TEST_OWNER_A_URL="$(database_url grind_owner_a)" \
GRIND_TEST_USER_SCHEMA_FALLBACK_URL="$(database_url grind_user_schema_fallback)" \
GRIND_TEST_MIGRATION_COLLISION_SUBMISSIONS_URL="$(database_url grind_migration_collision_submissions)" \
GRIND_TEST_MIGRATION_COLLISION_RESOLUTIONS_URL="$(database_url grind_migration_collision_resolutions)" \
GRIND_TEST_SCHEMA_BAD_URL="$(database_url grind_schema_bad)" \
GRIND_TEST_SCHEMA_FRESH_URL="$(database_url grind_schema_fresh)" \
GRIND_TEST_SCHEMA_MARKERS_URL="$(database_url grind_schema_markers)" \
GRIND_TEST_SCHEMA_MISSING_JOBS_URL="$(database_url grind_schema_missing_jobs)" \
GRIND_TEST_SCHEMA_MISSING_MIGRATIONS_URL="$(database_url grind_schema_missing_migrations)" \
GRIND_TEST_SCHEMA_MISSING_RESOLUTIONS_URL="$(database_url grind_schema_missing_resolutions)" \
GRIND_TEST_SCHEMA_MISSING_ACK_URL="$(database_url grind_schema_missing_ack)" \
GRIND_TEST_SCHEMA_MISSING_ATTEMPT_SEQUENCE_URL="$(database_url grind_schema_missing_attempt_sequence)" \
GRIND_TEST_SCHEMA_MISSING_UNIQUE_SUBMISSIONS_URL="$(database_url grind_schema_missing_unique_submissions)" \
GRIND_TEST_SCHEMA_MISSING_FK_URL="$(database_url grind_schema_missing_fk)" \
GRIND_TEST_SCHEMA_ATOMIC_URL="$(database_url grind_schema_atomic)" \
GRIND_TEST_SCHEMA_CONCURRENT_URL="$(database_url grind_schema_concurrent)" \
GRIND_TEST_SCHEMA_PARTIAL_URL="$(database_url grind_schema_partial)" \
GRIND_TEST_SCHEMA_UPGRADE_URL="$(database_url grind_schema_upgrade)" \
GRIND_TEST_SCHEMA_UPGRADE_FRESH_URL="$(database_url grind_schema_upgrade_fresh)" \
GRIND_TEST_SCHEMA_FUTURE_FOREIGN_URL="$(database_url grind_schema_future_foreign)" \
GRIND_TEST_SCHEMA_SHAPE_URL="$(database_url grind_schema_shape)" \
GRIND_TEST_SCHEMA_MIXED_CASE_URL="$(database_url grind_schema_mixed_case)" \
GRIND_TEST_REPEATABLE_READ_URL="$(database_url grind_repeatable_read_test)" \
GRIND_TEST_QUARANTINE_URL="$(database_url grind_quarantine_test)" \
GRIND_TEST_FAULT_PROXY_URL="$(database_url grind_fault_proxy)" \
GRIND_TEST_MIGRATION_DEADLINE_URL="$(database_url grind_migration_deadline)" \
GRIND_TEST_MIGRATION_LOCK_URL="$(database_url grind_migration_lock)" \
GRIND_TEST_PRUNE_URL="$(database_url grind_prune_test)" \
GRIND_TEST_PRUNE_OWNER_B_URL="$(database_url grind_prune_owner_b)" \
GRIND_TEST_CIGOGNE_E2E_URL="$(database_url grind_cigogne_e2e)" \
GRIND_TEST_CIGOGNE_E2E_FRESH_URL="$(database_url grind_cigogne_e2e_fresh)" \
GRIND_TEST_CIGOGNE_CONCURRENT_URL="$(database_url grind_cigogne_concurrent)" \
GRIND_TEST_UPGRADE_LOST_REPLY_URL="$(database_url grind_upgrade_lost_reply)" \
GRIND_TEST_POSTGRES_LOG="$root/postgres.log" \
  gleam test


  (
  cd "$repo_root/oracle"
  # Hex is not preinstalled anywhere this gate's own toolchain provides —
  # `flake.nix`'s dev shell installs `elixir`/`rebar3` but no Hex archive,
  # and a bare CI runner has no pre-existing `~/.mix` either. `mix deps.get`
  # against a Hex dependency with no Hex client installed triggers Mix's own
  # interactive "install Hex?" prompt; on a non-interactive runner that
  # prompt reads EOF from stdin and Mix aborts instead of installing.
  # Installed into isolated MIX_HOME/HEX_HOME (the disposable "$root" locally,
  # or the explicit GRIND_CI_CACHE on CI) rather
  # than the invoking user's real `~/.mix`/`~/.hex`, and scoped to this one
  # subshell only. MIX_REBAR3 points Mix at the nix store's own `rebar3`
  # (already on PATH from `flake.nix`) instead of letting Mix download and
  # build its own copy over the network.
  # CI shares only its isolated client/archive cache across gate steps.
  export MIX_HOME="${GRIND_CI_CACHE:-$root}/mix"
  export HEX_HOME="${GRIND_CI_CACHE:-$root}/hex"
  export MIX_REBAR3
  MIX_REBAR3="$(command -v rebar3)"
  mix local.hex --force --if-missing
  mix deps.get --check-locked
  mix compile --force --warnings-as-errors
  GRIND_OBAN_TEST_DATABASE_URL="$(database_url oban_test)" \
    mix run run.exs
  GRIND_ORACLE_DATABASE_URL="$(database_url grind_oracle_test)" \
  GRIND_OBAN_TEST_DATABASE_URL="$(database_url oban_paired_test)" \
  GRIND_ORACLE_RESULTS_ROOT="$oracle_results" \
    bash "$repo_root/scripts/run-paired-oracle.sh"
)

(
  cd "$repo_root/consumer"
  GRIND_CONSUMER_DATABASE_URL="$(database_url grind_consumer_test)" \
    gleam test
)

# The usage examples under examples/usage are compiled and run as a test suite.
# Every topic must reach its last assertion, so a renamed or removed API fails
# here instead of leaving a stale example behind.
(
  cd "$repo_root/examples/usage"
  GRIND_USAGE_DATABASE_URL="$(database_url grind_usage_test)" \
  GRIND_USAGE_CIGOGNE_DATABASE_URL="$(database_url grind_usage_cigogne)" \
    gleam test
)
