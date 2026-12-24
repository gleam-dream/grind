//// Runs a function of the application inside a transaction of Grind's: a
//// declared settlement or a worker's ending. The function gets the
//// application's `search_path` under `READ COMMITTED`, Grind checks
//// afterwards that the transaction is still its own, and the whole
//// transaction runs in a process of its own with a deadline, so a function that
//// hangs does not hold its caller.

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import grind/internal/job
import grind/internal/postgres/resolution_transaction
import grind/internal/sql
import grind/internal/store
import pog

/// What became of the try of a taken row.
pub type Tried(a) {
  /// `committing` says that COMMIT may have been sent. Without it nothing
  /// committed.
  Tried(result: Result(a, Cut), committing: Bool)
}

/// Why a try has no result of its own.
pub type Cut {
  /// It outlived its deadline and was killed.
  PastDeadline
  /// Its process died.
  Died
}

type Step(taken, a) {
  /// The take's answer. A row comes with the subject that waits for its try.
  Took(Result(Option(#(taken, process.Subject(Try(a)))), pog.QueryError))
  Finished(a)
  Gone
}

/// A try: it runs on the connection of its take, and sends on the subject once
/// COMMIT may be sent. It opens each of its transactions with its cutoff.
pub type Try(a) =
  fn(pog.Connection, Cutoff, process.Subject(Nil)) -> a

/// When Grind kills a try. Only `take_and_try` makes one, so a second transaction
/// of a try cannot start a new budget.
pub opaque type Cutoff {
  Cutoff(at_ms: Int)
}

/// Runs `take`, a committed statement that returns at most one row, and then
/// the try that `choose` gives for that row, on one connection. Without a
/// connection nothing is taken. With two checkouts a pool without a free
/// connection could stop between them, and the row then waited for its next
/// time although nothing had refused it.
///
/// It waits for the connection for at most `within` milliseconds, and the try
/// then has `within` of its own and one second to end. So the wait takes nothing
/// from the function's time, which would postpone the row for nothing too.
///
/// Both run in a process that is killed when the caller ends or when the try is
/// too late. The function can start linked processes,
/// and a crash of one of them must end only this try: no link leads from it to
/// the caller, which also runs the tries of other jobs. The process gets the
/// application's function only when there is a row for it, so a poll that finds
/// nothing copies no worker.
pub fn take_and_try(
  connection: pog.Connection,
  within within: Int,
  take take: pog.Query(taken),
  choose choose: fn(taken) -> Try(a),
) -> Result(Option(#(taken, Tried(a))), pog.QueryError) {
  let steps = process.new_subject()
  let committing = process.new_subject()
  let caller = process.self()
  let pid =
    process.spawn_unlinked(fn() {
      end_with(caller)
      serve(connection, within, take, steps, committing)
    })
  let monitor = process.monitor(pid)
  let gone =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(_) { Gone })
  let next = gone |> process.select(steps)
  // The wait for the connection, and the take.
  let outcome = case process.selector_receive(next, within: 2 * within) {
    Ok(Took(Ok(Some(#(taken, waiting))))) -> {
      process.send(waiting, choose(taken))
      let result = case process.selector_receive(next, within: try_ms(within)) {
        Ok(Finished(result)) -> Ok(result)
        Ok(Gone) | Ok(Took(_)) -> Error(Died)
        Error(Nil) -> {
          stop(pid, gone)
          Error(PastDeadline)
        }
      }
      Ok(Some(#(taken, Tried(result:, committing: sent(committing)))))
    }
    Ok(Took(Ok(None))) -> Ok(None)
    Ok(Took(Error(error))) -> Error(error)
    Ok(Gone) | Ok(Finished(_)) -> Error(pog.QueryTimeout)
    Error(Nil) -> {
      stop(pid, gone)
      Error(pog.QueryTimeout)
    }
  }
  // Leave nothing behind in the mailbox of a long-lived caller.
  process.demonitor_process(monitor)
  let _ = sent(committing)
  let _ = process.receive(steps, within: 0)
  outcome
}

fn serve(
  connection: pog.Connection,
  within: Int,
  take: pog.Query(taken),
  steps: process.Subject(Step(taken, a)),
  committing: process.Subject(Nil),
) -> Nil {
  let started = monotonic_ms()
  let served = {
    // The caller waits twice as long, so a take that starts here is not cut.
    // It also ends this process before the session's own deadline does.
    let deadline_ms = 4 * within + 1000
    use session <- store.session_safely(connection, deadline_ms)
    let served = {
      use Nil <- result.try(case monotonic_ms() - started > within {
        True -> Error(pog.ConnectionUnavailable)
        False -> Ok(Nil)
      })
      use returned <- result.map(store.execute_safely(take, on: session))
      case returned.rows {
        [taken, ..] -> {
          let waiting = process.new_subject()
          process.send(steps, Took(Ok(Some(#(taken, waiting)))))
          let try = process.receive_forever(waiting)
          let cutoff = Cutoff(at_ms: monotonic_ms() + try_ms(within))
          Some(try(session, cutoff, committing))
        }
        [] -> None
      }
    }
    #(store.ReturnSession, served)
  }
  process.send(steps, case served {
    Ok(Some(result)) -> Finished(result)
    Ok(None) -> Took(Ok(None))
    Error(error) -> Took(Error(error))
  })
}

/// How long a try runs before it is killed: its deadline, and a second to end.
fn try_ms(within: Int) -> Int {
  within + 1000
}

/// How long after the kill PostgreSQL ends a try by itself. A node that stands
/// still for less than this still kills first, and the kill must come first: see
/// `open`. One second was too short for that. A server that cannot see the kill
/// keeps the job's row locked for as long as this.
const limit_after_kill_ms = 3000

@external(erlang, "grind_queue_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

/// Kills the process and waits for it to be gone, so a commit intent that it sent
/// before dying is in the mailbox when the caller looks.
fn stop(pid: process.Pid, gone: process.Selector(a)) -> Nil {
  process.kill(pid)
  let _ = process.selector_receive(gone, within: 1000)
  Nil
}

/// Kills the calling process when `other` ends, also when it already has.
fn end_with(other: process.Pid) -> Nil {
  let pid = process.self()
  process.spawn_unlinked(fn() {
    process.new_selector()
    |> process.select_specific_monitor(process.monitor(other), fn(_) {
      process.kill(pid)
    })
    |> process.select_specific_monitor(process.monitor(pid), fn(_) { Nil })
    |> process.selector_receive_forever
  })
  Nil
}

fn sent(committing: process.Subject(Nil)) -> Bool {
  process.receive(committing, within: 0) == Ok(Nil)
}

/// The transaction of a try, the only kind `call` runs a function in.
pub opaque type Open {
  Open(transaction: pog.Connection, search_path: String)
}

/// Makes a transaction that is to lock a job's row the transaction of a try.
/// Must be its first call.
///
/// It is pinned to `READ COMMITTED`, which the function may rely on and
/// `grind.submit_in` requires, even where a pooler dropped the startup
/// parameter that pins the session. It has Grind's schema, also when an
/// earlier function changed the session's.
///
/// And PostgreSQL ends it `limit_after_kill_ms` after the cutoff, when Grind kills it.
/// The kill closes the connection, which the server sees within
/// `client_connection_check_interval`; the limit is for a server that cannot see
/// it. The limit covers the deferred triggers of `COMMIT`. PostgreSQL then
/// switches it off and writes the commit, and nothing limits a wait for the disk
/// or for a synchronous standby. The job has then ended, and the try reports an
/// unknown commit.
///
/// The limit must not come first: without TLS, pgo 0.20 crashes the process of a
/// connection that the server closes, and after six of them in ten seconds it
/// restarts every connection of the pool, the application's too.
pub fn open(
  transaction: pog.Connection,
  installation: job.Installation,
  cutoff: Cutoff,
) -> Result(Open, pog.QueryError) {
  let search_path = resolution_transaction.search_path(installation)
  use _ <- result.try(store.call_safely(transaction, sql.pin_read_committed))
  let left_ms = int.max(cutoff.at_ms - monotonic_ms(), 0)
  let limit_ms = left_ms + limit_after_kill_ms
  store.call_safely(transaction, sql.enter_try(_, search_path, limit_ms))
  |> result.replace(Open(transaction:, search_path:))
}

/// Why the transaction of a `call` must roll back.
pub type CallError(error) {
  /// The function returned this error.
  Returned(error)
  /// One of its statements failed and it went on as if it had not.
  Aborted
  /// It ended the transaction, or replaced it with another.
  Ended
  /// A statement of Grind's around the function failed.
  StorageFailed(reason: String)
}

/// Runs `function` under the application's `search_path`, checks that the
/// transaction is still the same one, and gives it Grind's schema again.
/// An error the function returns wins over what it did to the transaction.
pub fn call(
  open: Open,
  function: fn(pog.Connection) -> Result(a, error),
) -> Result(a, CallError(error)) {
  let Open(transaction:, search_path:) = open
  use id <- result.try(
    transaction_id(transaction)
    |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) }),
  )
  use Nil <- result.try(
    case application_search_path() {
      // A pool Grind owns alone: the function sees Grind's schema.
      None -> Ok(Nil)
      Some(search_path) -> set_search_path(transaction, search_path)
    }
    |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) }),
  )
  use value <- result.try(function(transaction) |> result.map_error(Returned))
  use Nil <- result.try(still_open(transaction, id))
  set_search_path(transaction, search_path)
  |> result.replace(value)
  |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) })
}

fn transaction_id(
  transaction: pog.Connection,
) -> Result(String, pog.QueryError) {
  pog.query("SELECT pg_current_xact_id()::text")
  |> pog.returning(decode.field(0, decode.string, decode.success))
  |> store.execute_safely(on: transaction)
  |> result.map(fn(returned) {
    case returned.rows {
      [id] -> id
      _ -> ""
    }
  })
}

fn set_search_path(
  transaction: pog.Connection,
  search_path: String,
) -> Result(Nil, pog.QueryError) {
  pog.query("SELECT set_config('search_path', $1, true)")
  |> pog.parameter(pog.text(search_path))
  |> store.execute_safely(on: transaction)
  |> result.replace(Nil)
}

fn still_open(
  transaction: pog.Connection,
  id: String,
) -> Result(Nil, CallError(error)) {
  case transaction_id(transaction) {
    Ok(current) if current == id -> Ok(Nil)
    Error(pog.PostgresqlError(code: "25P02", ..)) -> Error(Aborted)
    Ok(_) | Error(_) -> Error(Ended)
  }
}

/// The application's `search_path`, saved by the managed checkout of a pool that
/// it shares with Grind.
@external(erlang, "grind_postgres_ffi", "application_search_path")
fn application_search_path() -> Option(String)
