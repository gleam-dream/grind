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
import gleam/result
import gleam/string
import gleeunit/should
import grind
import grind/facade/support.{int_codec}
import grind/internal/pool
import grind/internal/postgres
import grind/internal/store
import grind/support/env.{database_url, unique_test_run_id, with_url}
import grind/worker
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

/// A pooler can drop Grind's connection parameters without a message. The proxy
/// changes one in each session that sends it. A session with the guard off,
/// or in another schema, is refused, and nothing is migrated.
pub fn a_start_checks_the_sessions_it_gets_test() {
  use url <- with_url(database_url())
  let id = int.to_string(unique_test_run_id())
  // As long as "public", which every session can use.
  let absent = "s" <> string.slice("00000" <> id, -5, 5)
  // Quoting changes the case and doubles the quote.
  let present = "Start\"Up " <> id
  let interval = "client_connection_check_interval\u{0000}"
  let schema_of_renewals = fn(schema) {
    "search_path\u{0000}\"" <> schema <> "\""
  }
  let cause =
    ". A connection pooler that drops connection parameters is the probable cause. See \"Behind a connection pooler\" in Grind's README"

  let start = fn(schema, sent, received) {
    start_through_proxy(url, schema, sent, received)
  }
  // Before the first migration the schema does not exist.
  start(present, "none", "none") |> should.equal(Ok(Nil))
  start(present, "none", "none") |> should.equal(Ok(Nil))
  // Any other value is the owner's choice.
  start(present, interval <> "200", interval <> "999") |> should.equal(Ok(Nil))
  start(present, interval <> "200", interval <> "000")
  |> should.equal(Error(
    "grind: the database is unavailable: on the shared pool, client_connection_check_interval is 0, so PostgreSQL would not end what Grind gives up"
    <> cause,
  ))
  start(absent, schema_of_renewals(absent), schema_of_renewals("public"))
  |> should.equal(Error(
    "grind: the database is unavailable: on the connection that renews leases, the schema is \"public\" and not \""
    <> absent
    <> "\""
    <> cause,
  ))
  schema_exists(url, absent) |> should.be_false
  // The schema exists, but the session is in none.
  let quoted = string.replace(present, "\"", "\"\"")
  start(
    present,
    schema_of_renewals(quoted),
    schema_of_renewals(string.repeat("x", string.length(quoted))),
  )
  |> should.equal(Error(
    "grind: the database is unavailable: on the connection that renews leases, there is no current schema, although \""
    <> present
    <> "\" exists"
    <> no_schema_cause,
  ))
}

@external(erlang, "grind_startup_probe", "linked")
fn linked(pid: process.Pid) -> List(process.Pid)

/// A start can be killed while it checks the renewal session. The pool of that
/// check has no other owner, so it must end too.
pub fn a_killed_start_leaves_no_renewal_pool_test() {
  use url <- with_url(database_url())
  let assert Ok(config) = pog.url_config(process.new_name("startup_kill"), url)
  let assert Ok(#(proxy, port)) = fault_proxy.start(config.host, config.port)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  let assert Ok(validated) =
    config
    |> pog.host("127.0.0.1")
    |> pog.port(port)
    |> postgres.settings_from_config
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  // The check waits for a reply that does not come.
  let events = process.new_subject()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(
      fault_proxy.OnSql("FROM pg_database WHERE datname = current_database()"),
      fault_proxy.DropRequest,
    ),
    events,
  )
  let name = process.new_name("startup_killed")
  let start =
    process.spawn_unlinked(fn() {
      postgres.check_renewal_session(database, name, 5000)
    })
  let assert Ok(_) = process.receive(events, 5000)
  let assert [supervisor] = linked(start)
  let monitor = process.monitor(supervisor)

  process.kill(start)

  process.new_selector()
  |> process.select_specific_monitor(monitor, fn(_) { Nil })
  |> process.selector_receive(3000)
  |> should.equal(Ok(Nil))
  process.named(name) |> should.equal(Error(Nil))
}

const no_schema_cause =
  ". The role probably lacks USAGE on it, or a connection pooler dropped search_path. See \"Behind a connection pooler\" in Grind's README"

/// PostgreSQL leaves out a schema that the role may not use, also on a direct
/// connection.
pub fn a_role_that_cannot_use_the_schema_is_told_so_test() {
  use url <- with_url(database_url())
  let role = "startup_role_" <> int.to_string(unique_test_run_id())
  let assert Ok(config) = pog.url_config(process.new_name("startup_role"), url)
  let assert Ok(owner) = pog.start(config)
  use <- exception.defer(fn() {
    process.unlink(owner.pid)
    process.kill(owner.pid)
  })
  let run = fn(sql) {
    let assert Ok(_) = pog.query(sql) |> pog.execute(on: owner.data)
    Nil
  }
  run("CREATE ROLE " <> role <> " LOGIN")
  use <- exception.defer(fn() { run("DROP ROLE " <> role) })
  run("CREATE SCHEMA " <> role)
  use <- exception.defer(fn() { run("DROP SCHEMA " <> role) })

  let assert Ok(config) = pog.url_config(process.new_name("startup_drop"), url)
  start_checked(config |> pog.user(role), role)
  |> should.equal(Error(
    "grind: the database is unavailable: on the shared pool, there is no current schema, although \""
    <> role
    <> "\" exists"
    <> no_schema_cause,
  ))
}

/// `start_checked` through a proxy that replaces `sent`.
fn start_through_proxy(
  url: String,
  schema: String,
  sent: String,
  received: String,
) -> Result(Nil, String) {
  let assert Ok(config) = pog.url_config(process.new_name("startup_drop"), url)
  let assert Ok(#(proxy, port)) = fault_proxy.start(config.host, config.port)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(
      fault_proxy.OnSql(sent),
      fault_proxy.Replace(with: received),
    ),
    process.new_subject(),
  )
  start_checked(config |> pog.host("127.0.0.1") |> pog.port(port), schema)
}

/// Starts Grind with a consumer and its startup migration, and stops it. Gives
/// back why it did not start.
fn start_checked(config: pog.Config, schema: String) -> Result(Nil, String) {
  config
  |> pog.pool_size(1)
  |> grind.new
  |> grind.with_schema(schema)
  |> grind.with_startup_migration
  |> grind.with_worker(
    worker.new(
      "startup.checked",
      input: int_codec(),
      output: int_codec(),
      perform: fn(n) { Ok(n) },
    ),
  )
  |> grind.start(process.new_name("startup_drop_grind"))
  |> result.map_error(grind.describe_start_error)
  |> result.map(fn(started) {
    let assert Ok(_) = grind.stop(started)
    Nil
  })
}

fn schema_exists(url: String, schema: String) -> Bool {
  let assert Ok(config) = pog.url_config(process.new_name("startup_look"), url)
  let assert Ok(started) = pog.start(config)
  use <- exception.defer(fn() {
    process.unlink(started.pid)
    process.kill(started.pid)
  })
  let assert Ok(returned) =
    pog.query("SELECT 1 FROM pg_namespace WHERE nspname = $1")
    |> pog.parameter(pog.text(schema))
    |> pog.execute(on: started.data)
  returned.count == 1
}

/// Grind's `read committed` would silently replace the level that the application
/// chose for its own transactions. So the start is refused before a pool opens.
/// PostgreSQL takes the last of several values, and pog sends the one that was set
/// last first. `options` may not name the setting, whatever its value and wherever
/// the name stands.
pub fn another_isolation_level_of_the_pool_is_refused_test() {
  use url <- with_url(database_url())
  let name = "default_transaction_isolation"
  let start = fn(host, parameters) {
    let assert Ok(config) =
      pog.url_config(process.new_name("startup_level"), url)
    list.fold(parameters, config, fn(config, parameter: #(String, String)) {
      pog.connection_parameter(config, parameter.0, parameter.1)
    })
    |> pog.host(host)
    |> start_checked("public")
  }

  let set = fn(level) { "set " <> name <> " to \"" <> level <> "\"" }
  let named = "name " <> name <> " in \"options\""
  list.each(
    [
      #([#(name, "serializable")], set("serializable")),
      #(
        [#(" Default_Transaction_Isolation ", " Repeatable Read ")],
        set("Repeatable Read"),
      ),
      #(
        [#(name, "serializable"), #(name, "read committed")],
        set("serializable"),
      ),
      #([#("options", "-c work_mem=8MB -c " <> name <> "=serializable")], named),
      #(
        [#("options", "--Default-Transaction\\-Isolation=repeatable\\ read")],
        named,
      ),
      #(
        [#("options", "-c " <> name <> "=read\\ committed\t-c work_mem=8MB")],
        named,
      ),
      #(
        [#("options", "-c application_name=" <> name <> "=serializable")],
        named,
      ),
      #(
        [
          #("options", "-c " <> name <> "=serializable"),
          #(name, "read committed"),
        ],
        named,
      ),
    ],
    fn(refused) {
      // Nothing listens on this host, so an attempt to connect has another error.
      start("grind.invalid", refused.0)
      |> should.equal(Error(
        "grind: the runtime did not start: the connection parameters of the pool "
        <> refused.1
        <> ", and Grind needs \"read committed\" on this pool. Ask for another level at the start of each of your transactions that needs it, with SET TRANSACTION ISOLATION LEVEL, or use a separate pool for them",
      ))
    },
  )

  let assert Ok(pog.Config(host:, ..) as config) =
    pog.url_config(process.new_name("startup_level"), url)
  let supervised =
    pog.connection_parameter(config, name, "serializable")
    |> grind.new
    |> grind.supervised(process.new_name("startup_level_grind"))
  let assert Error(actor.InitFailed(description)) = supervised.start()
  string.contains(description, "to \"serializable\"") |> should.be_true

  use accepted <- list.each([
    [#(name, "Read Committed")],
    [#(name, "read committed"), #(name, "serializable")],
    [#("options", "-c work_mem=8MB")],
  ])
  start(host, accepted) |> should.equal(Ok(Nil))
}

/// Grind's connection parameters reach the server, on the pool that it shares
/// with the application and on the one that renews leases. The application's own
/// values do not win. `start` refuses another isolation level.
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
      case parameter.0 {
        "default_transaction_isolation" -> config
        name ->
          config
          |> pog.connection_parameter(name, "0")
          |> pog.connection_parameter(string.uppercase(name), "0")
      }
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
