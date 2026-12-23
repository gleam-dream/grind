# shellcheck shell=bash
# The disposable PostgreSQL cluster behind every gate, benchmark and code
# generation run. Source it, then call `start_cluster`; the caller's own EXIT
# trap calls `stop_cluster` and removes the directory.

cluster_started=0

# start_cluster <root> <port> [name=value ...]
#
# Creates and starts a cluster in <root>/data that logs to <root>/postgres.log,
# with the given server settings. It listens on TCP only, because a socket path
# under a long TMPDIR exceeds the operating system's limit.
start_cluster() {
  cluster_root=$1
  cluster_port=$2
  shift 2
  local options="-h 127.0.0.1 -p $cluster_port -k ''" setting
  for setting in "$@"; do options+=" -c $setting"; done
  if pg_isready -h 127.0.0.1 -p "$cluster_port" >/dev/null 2>&1; then
    echo "port $cluster_port is already in use; refusing to use a non-disposable database" >&2
    exit 1
  fi
  initdb -D "$cluster_root/data" --username=grind --auth-local=trust --auth-host=trust >/dev/null
  if ! pg_ctl -D "$cluster_root/data" -o "$options" -l "$cluster_root/postgres.log" start >/dev/null; then
    cat "$cluster_root/postgres.log" >&2
    exit 1
  fi
  cluster_started=1
}

# start_bench_cluster <root> <port>
#
# The cluster the bench tests and every bench run use. The samplers and audits
# read `pg_stat_statements`, the lock-wait log and I/O timing.
# `max_connections` holds the largest matrix point (8 consumers x 50) plus the
# harness's own connections. The two superuser roles let `pg_stat_activity`
# and `pg_stat_statements` tell Grind's load (`grind_a`) from the harness's
# (`grind_ctl`).
start_bench_cluster() {
  start_cluster "$1" "$2" \
    shared_preload_libraries=pg_stat_statements \
    log_lock_waits=on \
    deadlock_timeout=100 \
    track_io_timing=on \
    max_connections=600 \
    synchronous_standby_names=grind_bench_never_standby \
    synchronous_commit=local
  local role
  for role in grind_a grind_ctl; do
    createuser -h 127.0.0.1 -p "$2" -U grind --superuser "$role"
  done
}

# create_bench_databases <database ...>
create_bench_databases() {
  create_databases "$@"
  local database
  for database in "$@"; do
    run_sql "$database" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
  done
}

# Stops the cluster if it was started, and fails if it cannot.
stop_cluster() {
  [[ "$cluster_started" == 0 ]] ||
    pg_ctl -D "$cluster_root/data" -m immediate stop >/dev/null
}

create_databases() {
  local database
  for database in "$@"; do
    createdb -h 127.0.0.1 -p "$cluster_port" -U grind "$database"
  done
}

# database_url <database> [user]
database_url() {
  echo "postgres://${2:-grind}@127.0.0.1:$cluster_port/$1?sslmode=disable"
}

# run_sql <database> <psql arguments ...>
run_sql() {
  local database=$1
  shift
  psql -h 127.0.0.1 -p "$cluster_port" -U grind -d "$database" -v ON_ERROR_STOP=1 "$@" >/dev/null
}

# apply_migrations <database> <repository root>
#
# Applies the `up` section of every priv/migrations file in name order, as an
# application importing them through cigogne would, so Squirrel inspects the
# schema an application gets. Files marked `up:disable_transaction` count too.
apply_migrations() {
  local up_sql="$cluster_root/schema-up.sql" file section
  : >"$up_sql"
  for file in "$2"/priv/migrations/*.sql; do
    # A file saved with CRLF would otherwise not match the guard lines.
    section="$(tr -d '\r' <"$file" |
      sed -n '/^--- migration:up/,/^--- migration:down$/p' | sed '1d;$d')"
    if [[ -z "$section" ]]; then
      echo "$file has no migration up section; check its --- migration:up/down guards" >&2
      exit 1
    fi
    printf '%s\n' "$section" >>"$up_sql"
  done
  run_sql "$1" -f "$up_sql"
}
