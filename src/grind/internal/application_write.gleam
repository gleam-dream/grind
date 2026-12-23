//// Runs a function of the application inside a transaction of Grind's: a
//// declared settlement or a worker's ending. The function gets the
//// application's `search_path` under `READ COMMITTED`, Grind checks
//// afterwards that the transaction is still its own, and the whole
//// transaction runs in a process of its own with a deadline, so a function that
//// hangs does not hold its caller.

import gleam/dynamic/decode
import gleam/erlang/process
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
/// COMMIT may be sent.
pub type Try(a) =
  fn(pog.Connection, process.Subject(Nil)) -> a

/// Runs `take`, a committed statement that returns at most one row, and then
/// the try that `choose` gives for that row, on one connection. Without a
/// connection nothing is taken. With two checkouts a pool without a free
/// connection could stop between them, and the row then waited for its next
/// time although nothing had refused it.
///
/// The wait for the connection and the take share `within` milliseconds, and the
/// try then has `within` of its own. The caller gives each one second more to
/// answer. So the wait takes nothing from the function's time, which would
/// postpone the row for nothing too.
///
/// The take has a transaction of its own, so one that is killed while it runs
/// does not commit: the row would wait for its next time without a word. The
/// server ends a take that needs longer than what is left for it, or it would go
/// on and keep the row locked.
///
/// Both run in a process that is killed when the caller ends or when the try is
/// too late. The function can start linked processes, and a crash of one of them
/// must end only this try: no link leads from it to the caller, which also runs
/// the tries of other jobs. The process gets the application's function only
/// when there is a row for it, so a poll that finds nothing copies no worker.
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
  let outcome = case process.selector_receive(next, within: within + 1000) {
    Ok(Took(Ok(Some(#(taken, waiting))))) -> {
      process.send(waiting, choose(taken))
      let result = case process.selector_receive(next, within: within + 1000) {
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
    // The caller ends this process before the session's own deadline does.
    let deadline_ms = 3 * within + 2000
    use session <- store.session_safely(connection, deadline_ms)
    let served = {
      let left = within - { monotonic_ms() - started }
      use Nil <- result.try(case left > 0 {
        True -> Ok(Nil)
        False -> Error(pog.ConnectionUnavailable)
      })
      use returned <- result.map(take_within(session, left, take))
      case returned.rows {
        [taken, ..] -> {
          let waiting = process.new_subject()
          process.send(steps, Took(Ok(Some(#(taken, waiting)))))
          let try = process.receive_forever(waiting)
          Some(try(session, committing))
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

fn take_within(
  session: pog.Connection,
  milliseconds: Int,
  take: pog.Query(taken),
) -> Result(pog.Returned(taken), pog.QueryError) {
  let taken = {
    use transaction <- store.transaction_safely(session)
    use _ <- result.try(limit_statements(transaction, milliseconds))
    store.execute_safely(take, on: transaction)
  }
  use error <- result.map_error(taken)
  case error {
    pog.TransactionRolledBack(error) | pog.TransactionQueryError(error) -> error
  }
}

/// Lets the server end each later statement of the transaction that runs longer
/// than `milliseconds`, and returns the transaction's ID. A stricter limit that
/// the session already has stays.
fn limit_statements(
  transaction: pog.Connection,
  milliseconds: Int,
) -> Result(String, pog.QueryError) {
  pog.query(
    "SELECT pg_current_xact_id()::text, set_config('statement_timeout', LEAST(COALESCE(NULLIF(extract(epoch FROM current_setting('statement_timeout')::interval) * 1000, 0), $1::int), $1::int)::int::text, true)",
  )
  |> pog.parameter(pog.int(milliseconds))
  |> pog.returning(decode.field(0, decode.string, decode.success))
  |> store.execute_safely(on: transaction)
  |> result.map(fn(returned) {
    let assert [id] = returned.rows
    id
  })
}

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

/// A transaction pinned to `READ COMMITTED` and bounded on the server, the only
/// kind `call` runs a function in.
pub opaque type Open {
  Open(transaction: pog.Connection, id: String, deadline_ms: Int)
}

/// Pins the transaction to `READ COMMITTED`, which the function may rely on
/// and `grind.submit_in` requires, even where a pooler dropped the startup
/// parameter that pins the session. Must be the transaction's first call.
///
/// It also lets the server end a statement that runs longer than the storage
/// deadline. Killing the try ends only the client: the statement would go on
/// and keep the job's row locked for every node.
pub fn open(
  transaction: pog.Connection,
  deadline_ms: Int,
) -> Result(Open, pog.QueryError) {
  use _ <- result.try(store.call_safely(transaction, sql.pin_read_committed))
  limit_statements(transaction, deadline_ms)
  |> result.map(Open(transaction:, id: _, deadline_ms:))
}

/// `open` for statements of Grind's own on a session that ran an application's
/// function. A function that ended its transaction may have changed the
/// session's `search_path`, so this scopes the transaction to Grind again.
pub fn open_after(
  transaction: pog.Connection,
  installation: job.Installation,
  deadline_ms: Int,
) -> Result(Nil, String) {
  use _ <- result.try(
    open(transaction, deadline_ms) |> result.map_error(string.inspect),
  )
  resolution_transaction.enter(transaction, installation, deadline_ms)
  |> result.replace(Nil)
  |> result.map_error(string.inspect)
}

/// Why the transaction of a `call` must roll back. `timed_out` says that the
/// function used up the storage deadline and one of its statements failed, as
/// one that the server ended for its length.
pub type CallError(error) {
  /// The function returned this error.
  Returned(error, timed_out: Bool)
  /// One of its statements failed and it went on as if it had not.
  Aborted(timed_out: Bool)
  /// It ended the transaction, or replaced it with another.
  Ended
  /// A statement of Grind's around the function failed.
  StorageFailed(reason: String)
}

/// Runs `function` under the application's `search_path`, checks that the
/// transaction is still the same one, and scopes it to Grind again.
/// An error the function returns wins over what it did to the transaction.
pub fn call(
  open: Open,
  installation: job.Installation,
  function: fn(pog.Connection) -> Result(a, error),
) -> Result(a, CallError(error)) {
  let Open(transaction:, id:, deadline_ms:) = open
  use Nil <- result.try(
    enter_application(transaction)
    |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) }),
  )
  let started = monotonic_ms()
  let returned = function(transaction)
  let late = monotonic_ms() - started >= deadline_ms
  use value <- result.try(
    result.map_error(returned, fn(error) {
      let timed_out = case still_open(transaction, id, late) {
        Error(Aborted(timed_out:)) -> timed_out
        _ -> False
      }
      Returned(error, timed_out:)
    }),
  )
  use Nil <- result.try(still_open(transaction, id, late))
  resolution_transaction.enter(transaction, installation, deadline_ms)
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

/// Sets the application's `search_path`, saved by the managed checkout,
/// for the rest of the transaction. A pool Grind owns alone has none, and
/// the function sees Grind's schema.
fn enter_application(
  transaction: pog.Connection,
) -> Result(Nil, pog.QueryError) {
  case application_search_path() {
    None -> Ok(Nil)
    Some(search_path) ->
      pog.query("SELECT set_config('search_path', $1, true)")
      |> pog.parameter(pog.text(search_path))
      |> store.execute_safely(on: transaction)
      |> result.replace(Nil)
  }
}

fn still_open(
  transaction: pog.Connection,
  id: String,
  late: Bool,
) -> Result(Nil, CallError(error)) {
  case transaction_id(transaction) {
    Ok(current) if current == id -> Ok(Nil)
    Error(pog.PostgresqlError(code: "25P02", ..)) ->
      Error(Aborted(timed_out: late))
    Ok(_) | Error(_) -> Error(Ended)
  }
}

@external(erlang, "grind_postgres_ffi", "application_search_path")
fn application_search_path() -> Option(String)
