import exception
import fault_proxy
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/otp/actor
import gleam/otp/static_supervisor
import gleam/otp/supervision
import gleam/string
import gleeunit/should
import grind
import grind/internal/pool
import grind/internal/postgres
import grind/internal/store
import grind/support/env.{database_url, with_url}
import pog

@external(erlang, "grind_startup_probe", "resources")
fn resources() -> Dynamic

@external(erlang, "grind_startup_probe", "pool_cache_counts")
fn pool_cache_counts(connection: pog.Connection) -> #(Int, Int)

/// A startup lookup that loses its reply must release its entire tree before
/// returning an error. Retrying the identical settings uses the same pool name.
pub fn postgres_failed_installation_lookup_releases_resources_before_retry_test() {
  use url <- with_url(database_url())
  let assert Ok(config) =
    pog.url_config(process.new_name("startup_proxy_parse"), url)
  let assert Ok(#(proxy, port)) = fault_proxy.start(config.host, config.port)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  let proxy_url =
    "postgres://"
    <> config.user
    <> "@127.0.0.1:"
    <> int.to_string(port)
    <> "/"
    <> config.database
    <> "?sslmode=disable"
  let assert Ok(validated) =
    postgres.settings(proxy_url)
    |> postgres.with_pool_size(1)
    |> postgres.with_unique_lock_wait(100)
    |> postgres.with_statement_deadline(1500)
    |> postgres.validate
  let events = process.new_subject()
  let before = resources()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(
      fault_proxy.OnSql("FROM pg_database WHERE datname = current_database()"),
      fault_proxy.DropReply,
    ),
    events,
  )
  let assert Error(postgres.InstallationQueryFailed(_)) =
    postgres.start(validated)
  let assert Ok(_) = process.receive(events, 1000)
  resources() |> should.equal(before)
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  postgres.migrate(database) |> should.be_ok()
}

/// PostgreSQL 16 has no `transaction_timeout`, so every try would fail there. The
/// proxy makes the start read the version from a setting of this test.
pub fn a_server_before_17_is_refused_by_its_version_test() {
  use url <- with_url(database_url())
  let assert Ok(config) = pog.url_config(process.new_name("startup_old"), url)
  let assert Ok(#(proxy, port)) = fault_proxy.start(config.host, config.port)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(
      fault_proxy.OnSql("server_version_num"),
      fault_proxy.Replace(with: "grind.test_version"),
    ),
    process.new_subject(),
  )

  let assert Error(error) =
    config
    |> pog.host("127.0.0.1")
    |> pog.port(port)
    |> pog.connection_parameter("grind.test_version", "160015")
    |> grind.new
    |> grind.start(process.new_name("startup_old_grind"))

  grind.describe_start_error(error)
  |> should.equal(
    "grind: the database is unavailable: Grind requires PostgreSQL 17 or later, and this server is PostgreSQL 16",
  )
}

/// Grind's connection parameters reach the server, on the pool that it shares
/// with the application and on the one that renews leases. The application's own
/// values do not win.
pub fn the_parameters_of_grind_win_test() {
  use url <- with_url(database_url())
  let expected = [
    #("client_connection_check_interval", "200"),
    #("default_transaction_isolation", "read committed"),
    #("idle_in_transaction_session_timeout", "3000"),
    #("tcp_keepalives_count", "3"),
    #("tcp_keepalives_idle", "5"),
    #("tcp_keepalives_interval", "2"),
    #("tcp_user_timeout", "10000"),
  ]
  let assert Ok(config) = pog.url_config(process.new_name("startup_own"), url)
  let own =
    list.fold(expected, config, fn(config, parameter) {
      let own = case parameter.0 {
        "default_transaction_isolation" -> "serializable"
        _ -> "0"
      }
      config
      |> pog.connection_parameter(parameter.0, own)
      |> pog.connection_parameter(string.uppercase(parameter.0), own)
    })
  let assert Ok(validated) =
    postgres.settings_from_config(own)
    |> postgres.with_unique_lock_wait(100)
    |> postgres.with_statement_deadline(1500)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let renewal = process.new_name("startup_renewal")
  let assert Ok(renewal_pool) =
    pog.start(postgres.renewal_pool_config(database, renewal))
  use <- exception.defer(fn() {
    process.unlink(renewal_pool.pid)
    process.kill(renewal_pool.pid)
  })

  session_values(postgres.connection(database)) |> should.equal(expected)
  session_values(pog.named_connection(renewal)) |> should.equal(expected)
}

/// What the session was started with. A system without one of the TCP options
/// shows 0 as its current value.
fn session_values(connection: pog.Connection) -> List(#(String, String)) {
  let assert Ok(returned) =
    pog.query(
      "SELECT name, reset_val FROM pg_settings WHERE name ~ '^(tcp_|client_connection_check|default_transaction_isolation|idle_in_transaction)' ORDER BY name",
    )
    |> pog.returning({
      use name <- decode.field(0, decode.string)
      use value <- decode.field(1, decode.string)
      decode.success(#(name, value))
    })
    |> pog.execute(on: connection)
  returned.rows
}

pub fn postgres_duplicate_start_preserves_live_pool_and_deadline_test() {
  use url <- with_url(database_url())
  let assert Ok(validated) =
    postgres.settings(url)
    |> postgres.with_pool_size(1)
    |> postgres.with_unique_lock_wait(100)
    |> postgres.with_statement_deadline(1500)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let before = resources()
  let assert Error(postgres.PoolStartFailed(_)) = postgres.start(validated)
  resources() |> should.equal(before)
  postgres.migrate(database) |> should.be_ok()
  store.call_safely(postgres.connection(database), fn(connection) {
    pog.query("SELECT true FROM (SELECT pg_sleep(2.0)) AS deadline_probe")
    |> pog.execute(on: connection)
  })
  |> should.be_error()
  Nil
}

/// The deadline owner has started when pog refuses a registered pool name.
/// OTP must unwind that owner; the unrelated registered process must survive.
pub fn postgres_pool_child_start_failure_releases_deadline_owner_test() {
  let name = process.new_name("grind_postgres_start_failure")
  let assert Ok(blocker) = actor.new(Nil) |> actor.named(name) |> actor.start
  use <- exception.defer(fn() {
    process.unlink(blocker.pid)
    process.kill(blocker.pid)
  })
  let config = pog.default_config(name)
  let before = resources()
  let root =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(pool.supervised(config, 1500))
  pool.start_unlinked(fn() { static_supervisor.start(root) })
  |> should.be_error()
  resources() |> should.equal(before)
}

/// A later sibling can fail after the owned pool has successfully started.
/// This is the same OTP unwind path as any forwarder initialization failure.
pub fn postgres_later_child_start_failure_releases_pool_and_deadline_test() {
  use url <- with_url(database_url())
  let assert Ok(config) =
    pog.url_config(process.new_name("grind_postgres_later_failure"), url)
  let before = resources()
  let root =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(pool.supervised(config, 1500))
    |> static_supervisor.add(
      supervision.worker(fn() {
        Error(actor.InitFailed("injected later child initialization failure"))
      }),
    )
  pool.start_unlinked(fn() { static_supervisor.start(root) })
  |> should.be_error()
  resources() |> should.equal(before)
}

pub fn postgres_close_cleans_own_type_cache_and_preserves_live_sibling_test() {
  use url <- with_url(database_url())
  let assert Ok(first_settings) = postgres.settings(url) |> postgres.validate
  let assert Ok(second_settings) = postgres.settings(url) |> postgres.validate
  let assert Ok(first) = postgres.start(first_settings)
  use <- exception.defer(fn() { postgres.close(first) })
  let assert Ok(_) = postgres.migrate(first)
  let before = resources()
  let assert Ok(second) = postgres.start(second_settings)
  let assert Ok(_) = postgres.migrate(second)
  let assert Ok(_) = postgres.close(second)
  resources() |> should.equal(before)
  // Existing handles and a same-name restart both retain working decoders.
  postgres.migrate(first) |> should.be_ok()
  let assert Ok(reopened) = postgres.start(second_settings)
  let assert Ok(_) = postgres.migrate(reopened)
  let assert Ok(_) = postgres.close(reopened)
  resources() |> should.equal(before)
  postgres.migrate(first) |> should.be_ok()
}

pub fn postgres_reserved_pool_stop_cleans_queried_caches_test() {
  use url <- with_url(database_url())
  let assert Ok(settings) = postgres.settings(url) |> postgres.validate
  let assert Ok(database) = postgres.start(settings)
  use <- exception.defer(fn() { postgres.close(database) })
  let assert Ok(_) = postgres.migrate(database)
  let before = resources()
  let name = process.new_name("grind_postgres_reserved_probe")
  let config = postgres.renewal_pool_config(database, name)
  let root =
    static_supervisor.new(static_supervisor.OneForOne)
    |> static_supervisor.add(pool.supervised(config, 1500))
  let assert Ok(started) =
    pool.start_unlinked(fn() { static_supervisor.start(root) })
  let assert Ok(_) =
    store.call_safely(pog.named_connection(name), fn(connection) {
      pog.query("SELECT 1234 AS owned_renewal_cache_probe")
      |> pog.execute(on: connection)
    })
  let #(types, queries) = pool_cache_counts(pog.named_connection(name))
  { types > 0 && queries > 0 } |> should.equal(True)
  pool.abort_start(started.pid)
  resources() |> should.equal(before)
  postgres.migrate(database) |> should.be_ok()
}

@external(erlang, "grind_startup_probe", "late_type_writer_drain")
fn late_type_writer_drain(
  connection: pog.Connection,
  close: fn() -> Result(Nil, postgres.CloseError),
) -> Bool

@external(erlang, "grind_startup_probe", "late_query_writer_drain")
fn late_query_writer_drain(
  connection: pog.Connection,
  close: fn() -> Result(Nil, postgres.CloseError),
  kill_caller: Bool,
) -> Bool

pub fn postgres_close_waits_for_internal_type_writer_test() {
  use url <- with_url(database_url())
  let assert Ok(settings) = postgres.settings(url) |> postgres.validate
  let assert Ok(database) = postgres.start(settings)
  use <- exception.defer(fn() { postgres.close(database) })
  late_type_writer_drain(postgres.connection(database), fn() {
    postgres.close(database)
  })
  |> should.equal(True)
}

pub fn postgres_close_waits_for_managed_query_cache_writer_test() {
  run_query_writer_drain(False)
}

pub fn postgres_close_releases_dead_managed_caller_test() {
  run_query_writer_drain(True)
}

fn run_query_writer_drain(kill_caller: Bool) {
  use url <- with_url(database_url())
  let assert Ok(settings) = postgres.settings(url) |> postgres.validate
  let assert Ok(database) = postgres.start(settings)
  use <- exception.defer(fn() { postgres.close(database) })
  late_query_writer_drain(
    postgres.connection(database),
    fn() { postgres.close(database) },
    kill_caller,
  )
  |> should.equal(True)
}
