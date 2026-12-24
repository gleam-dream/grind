//// A Grind runtime's registered state: the `Database` its consumers and the
//// facade use, found by the runtime's name.
////
//// A reply is copied into the process that asks, so each request returns
//// only what its caller needs. The queue plans hold every registered
//// worker; they stay in this process. Only `queue` hands one plan out, to
//// the process that runs its workers, and `settling` hands out one queue's
//// settlements.

import exception
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import grind/internal/consumer
import grind/internal/postgres
import grind/internal/registry
import pog

/// A handle on a runtime, found by name.
pub type Grind {
  Grind(name: process.Name(Message))
}

pub opaque type Message {
  GetDatabase(reply: process.Subject(postgres.Database))
  GetStopPlan(reply: process.Subject(StopPlan))
  HasQueue(queue: String, reply: process.Subject(Bool))
  GetQueue(queue: String, reply: process.Subject(QueueLookup))
  GetSettling(queue: String, reply: process.Subject(SettleLookup))
}

/// What `grind.stop` needs: the root supervisor and each consumed queue's
/// coordinator with its grace, without the queue's workers.
pub type StopPlan {
  StopPlan(
    root: process.Pid,
    supervised: Bool,
    coordinators: List(#(process.Name(consumer.Message), Int)),
  )
}

/// The database with one queue's plan, when a node's worker uses that queue.
pub type QueueLookup {
  QueueLookup(database: postgres.Database, plan: Option(QueuePlan))
}

/// The database with what settling one queue needs, when a node's worker
/// uses that queue.
pub type SettleLookup {
  SettleLookup(database: postgres.Database, plan: Option(SettlePlan))
}

/// The queue's settlements and endings (`registry.duties`), without the rest
/// of any worker, and its lease.
pub type SettlePlan {
  SettlePlan(duties: registry.Duties, lease_ms: Int)
}

/// One queue a node runs: its registry and validated consumer policies.
pub type QueuePlan {
  QueuePlan(
    name: String,
    workers: registry.Registry,
    policy: consumer.ValidatedPolicy,
    manual: consumer.ValidatedPolicy,
    grace_ms: Int,
  )
}

type Runtime {
  Runtime(
    database: postgres.Database,
    root: process.Pid,
    supervised: Bool,
    /// The queues this node consumes, with their coordinators' names.
    queues: List(#(QueuePlan, process.Name(consumer.Message))),
    /// Every queue the node's workers use, consumed or not.
    plans: List(QueuePlan),
  )
}

/// What the runtime does about the schema before its consumers start.
pub type Startup {
  /// Apply missing migrations first (`grind.with_startup_migration`).
  MigrateFirst
  /// Refuse to start consumers on a schema behind this Grind's migrations.
  RequireCurrentSchema
  /// No consumer starts on this node, so nothing polls the schema early.
  SkipSchemaCheck
}

/// Why the runtime did not start, for `grind.start`'s typed error.
pub type Failure {
  DatabaseUnavailable(pog.QueryError)
  /// The schema's applied version is `found` (`None`: not installed), below
  /// the `required` version this Grind's consumers run against.
  SchemaBehind(found: Option(Int), required: Int)
  StartupMigrationFailed(postgres.StorageError)
}

/// The runtime as a supervised child registered under `name`. It reads the
/// installation identity over the already-running pool, waiting up to the
/// connect timeout, checks the sessions, then settles the schema as `startup`
/// says, before any consumer (a later child) starts. It sends a failure to
/// `failures` when given one.
pub fn child(
  validated: postgres.ValidatedSettings,
  name: process.Name(Message),
  supervised: Bool,
  queues: List(#(QueuePlan, process.Name(consumer.Message))),
  plans: List(QueuePlan),
  failures: Option(process.Subject(Failure)),
  connect_timeout_ms: Int,
  startup: Startup,
  migration_deadline_ms: Int,
) -> supervision.ChildSpecification(Nil) {
  let init_timeout_ms = case startup {
    MigrateFirst ->
      // One bounded transaction per version, plus the schema creation.
      connect_timeout_ms
      + 5000
      + migration_deadline_ms
      * { postgres.latest_schema_version() + 1 }
    RequireCurrentSchema | SkipSchemaCheck -> connect_timeout_ms + 5000
  }
  // The renewal session is checked after the shared pool's.
  let init_timeout_ms = init_timeout_ms + connect_timeout_ms + 5000
  let checked_pool = process.new_name("grind_checked")
  let fail = fn(failure: Failure) {
    case failures {
      Some(failures) -> process.send(failures, failure)
      None -> Nil
    }
    Error(describe_failure(failure))
  }
  supervision.worker(fn() {
    actor.new_with_initialiser(init_timeout_ms, fn(subject) {
      let root = parent_pid()
      case postgres.attach(validated, root) {
        Error(postgres.InstallationQueryFailed(error)) ->
          fail(DatabaseUnavailable(error))
        Error(postgres.PoolStartFailed(_)) ->
          Error("grind: the database pool did not start")
        Ok(database) -> {
          let checked = case queues {
            [] -> Ok(Nil)
            _ ->
              postgres.check_renewal_session(
                database,
                checked_pool,
                connect_timeout_ms,
              )
              |> result.map_error(DatabaseUnavailable)
          }
          let ready =
            result.try(checked, fn(_) { settle_schema(database, startup) })
          case ready {
            Error(failure) -> fail(failure)
            Ok(Nil) ->
              Ok(
                actor.initialised(Runtime(
                  database:,
                  root:,
                  supervised:,
                  queues:,
                  plans:,
                ))
                |> actor.returning(subject),
              )
          }
        }
      }
    })
    |> actor.named(name)
    |> actor.on_message(fn(state, message) {
      case message {
        GetDatabase(reply) -> {
          process.send(reply, state.database)
          actor.continue(state)
        }
        GetStopPlan(reply) -> {
          let Runtime(root:, supervised:, queues:, ..) = state
          let coordinators =
            list.map(queues, fn(entry) {
              let #(plan, coordinator) = entry
              #(coordinator, plan.grace_ms)
            })
          process.send(reply, StopPlan(root:, supervised:, coordinators:))
          actor.continue(state)
        }
        HasQueue(queue, reply) -> {
          process.send(reply, option.is_some(find_plan(state, queue)))
          actor.continue(state)
        }
        GetQueue(queue, reply) -> {
          let plan = find_plan(state, queue)
          process.send(reply, QueueLookup(database: state.database, plan:))
          actor.continue(state)
        }
        GetSettling(queue, reply) -> {
          let plan =
            find_plan(state, queue)
            |> option.map(fn(plan) {
              SettlePlan(
                duties: registry.duties(plan.workers),
                lease_ms: consumer.lease_duration_ms(plan.policy),
              )
            })
          process.send(reply, SettleLookup(database: state.database, plan:))
          actor.continue(state)
        }
      }
    })
    |> actor.start
    |> result.map(fn(started) { actor.Started(started.pid, Nil) })
  })
}

fn find_plan(state: Runtime, queue: String) -> Option(QueuePlan) {
  list.find(state.plans, fn(plan) { plan.name == queue })
  |> option.from_result
}

fn settle_schema(
  database: postgres.Database,
  startup: Startup,
) -> Result(Nil, Failure) {
  case startup {
    SkipSchemaCheck -> Ok(Nil)
    MigrateFirst ->
      postgres.migrate(database) |> result.map_error(StartupMigrationFailed)
    RequireCurrentSchema -> {
      let required = postgres.latest_schema_version()
      case postgres.schema_version(database) {
        Error(error) -> Error(DatabaseUnavailable(error))
        // A newer Grind may have migrated first in a rolling deploy.
        Ok(Some(found)) if found >= required -> Ok(Nil)
        Ok(found) -> Error(SchemaBehind(found:, required:))
      }
    }
  }
}

/// The failure as the child's start error, which a supervisor reports.
fn describe_failure(failure: Failure) -> String {
  case failure {
    DatabaseUnavailable(error) -> describe_unavailable(error)
    SchemaBehind(found:, required:) -> describe_schema_behind(found, required)
    StartupMigrationFailed(error) ->
      "grind: the startup migration failed: " <> string.inspect(error)
  }
}

/// The driver only logs why a server refused a connection, so the text names what
/// Grind itself asks of the server.
pub fn describe_unavailable(error: pog.QueryError) -> String {
  "grind: the database is unavailable: "
  <> case error {
    pog.ConnectionUnavailable ->
      "no connection could be made. Check the address and the credentials, and that the server accepts the connection parameters that Grind adds (see grind.new). It must be PostgreSQL 17 or later. On Windows it refuses client_connection_check_interval, and a pooler can refuse each one that it does not know"
    // Grind's own reason has no SQLSTATE.
    pog.PostgresqlError(code: "", message:, ..) -> message
    _ -> string.inspect(error)
  }
}

pub fn describe_schema_behind(found: Option(Int), required: Int) -> String {
  let found = case found {
    None -> "not installed"
    Some(version) -> "at version " <> int.to_string(version)
  }
  "grind: the schema is "
  <> found
  <> ", but this node's consumers need version "
  <> int.to_string(required)
  <> "; configure grind.with_startup_migration, or run grind.migrate from a runtime without consumers (or apply priv/migrations) before starting this one"
}

/// The running runtime's database, or `Error(Nil)` when none is registered
/// under the handle's name.
pub fn database(grind: Grind) -> Result(postgres.Database, Nil) {
  request(grind, GetDatabase)
}

/// What stopping the runtime needs, without any queue's workers.
pub fn stop_plan(grind: Grind) -> Result(StopPlan, Nil) {
  request(grind, GetStopPlan)
}

/// Whether a worker of this node uses `queue`.
pub fn has_queue(grind: Grind, queue: String) -> Result(Bool, Nil) {
  request(grind, HasQueue(queue, _))
}

/// The database and the plan of `queue`. The plan carries that queue's
/// workers, which are copied into the caller; ask from the process that
/// runs them.
pub fn queue(grind: Grind, queue: String) -> Result(QueueLookup, Nil) {
  request(grind, GetQueue(queue, _))
}

/// The database and what settling `queue` needs. The plan carries the
/// settlements and the endings of the queue's workers, which are copied into
/// the caller.
pub fn settling(grind: Grind, queue: String) -> Result(SettleLookup, Nil) {
  request(grind, GetSettling(queue, _))
}

fn request(
  grind: Grind,
  make: fn(process.Subject(reply)) -> Message,
) -> Result(reply, Nil) {
  case process.named(grind.name) {
    Error(Nil) -> Error(Nil)
    Ok(pid) -> {
      let monitor = process.monitor(pid)
      let reply = process.new_subject()
      let sent =
        exception.rescue(fn() {
          process.send(process.named_subject(grind.name), make(reply))
        })
      let result = case sent {
        Error(_) -> Error(Nil)
        Ok(Nil) ->
          process.new_selector()
          |> process.select_map(reply, Ok)
          |> process.select_specific_monitor(monitor, fn(_) { Error(Nil) })
          |> process.selector_receive(within: 5000)
          |> result.flatten
      }
      process.demonitor_process(monitor)
      result
    }
  }
}

@external(erlang, "grind_runtime_ffi", "put_pool")
pub fn record_pool(
  name: process.Name(Message),
  pool: process.Name(pog.Message),
) -> Nil

@external(erlang, "grind_runtime_ffi", "get_pool")
pub fn recorded_pool(
  name: process.Name(Message),
) -> Result(process.Name(pog.Message), Nil)

@external(erlang, "grind_runtime_ffi", "parent_pid")
fn parent_pid() -> process.Pid

/// Why a new runtime cannot start under a name yet.
pub type PreviousIncarnation {
  /// A runtime is running under this name.
  StillRunning
  /// The previous runtime's root exited, but some of its processes were
  /// still stopping when the wait ended.
  DidNotStop
}

/// Records `root` as the runtime now running under `name`.
@external(erlang, "grind_runtime_ffi", "record_incarnation")
pub fn record_incarnation(name: process.Name(Message), root: process.Pid) -> Nil

/// Waits up to `within_ms` for every process of the runtime last started
/// under `name` to exit, so the next one registers its names only after the
/// previous one released them.
@external(erlang, "grind_runtime_ffi", "await_previous_incarnation")
pub fn await_previous_incarnation(
  name: process.Name(Message),
  within_ms: Int,
) -> Result(Nil, PreviousIncarnation)
