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

/// A transaction that ran past its deadline, or whose process died.
/// `committing` says that COMMIT may have been sent, so its outcome is
/// unknown; without it nothing committed.
pub type Cut {
  Cut(committing: Bool, died: Bool)
}

/// Runs `transaction` in a process that is killed when the caller ends or when
/// it outlives `within` milliseconds. The function can start linked processes,
/// and a crash of one of them must end only this try: no link leads from it to
/// the caller, which also runs the tries of other jobs. `transaction` sends on
/// its subject once COMMIT may be sent.
pub fn run_bounded(
  within within: Int,
  transaction transaction: fn(process.Subject(Nil)) -> a,
) -> Result(a, Cut) {
  let reply = process.new_subject()
  let committing = process.new_subject()
  let caller = process.self()
  let pid =
    process.spawn_unlinked(fn() {
      end_with(caller)
      process.send(reply, transaction(committing))
    })
  let monitor = process.monitor(pid)
  let died =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(_) { Error(Nil) })
  let outcome = case
    died
    |> process.select_map(reply, Ok)
    |> process.selector_receive(within:)
  {
    Ok(Ok(outcome)) -> Ok(outcome)
    Ok(Error(Nil)) -> Error(Cut(committing: sent(committing), died: True))
    Error(Nil) -> {
      process.kill(pid)
      // The kill is asynchronous: wait for the process to be gone, so a
      // commit intent it sent before dying is in the mailbox when we look.
      let _ = process.selector_receive(died, within:)
      Error(Cut(committing: sent(committing), died: False))
    }
  }
  // Leave nothing behind in the mailbox of a long-lived caller.
  process.demonitor_process(monitor)
  let _ = sent(committing)
  let _ = process.receive(reply, within: 0)
  outcome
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

/// A transaction pinned to `READ COMMITTED`, the only kind `call` runs a
/// function in.
pub opaque type Open {
  Open(transaction: pog.Connection)
}

/// Pins the transaction to `READ COMMITTED`, which the function may rely on
/// and `grind.submit_in` requires, even where a pooler dropped the startup
/// parameter that pins the session. Must be the transaction's first call.
pub fn open(transaction: pog.Connection) -> Result(Open, pog.QueryError) {
  store.call_safely(transaction, sql.pin_read_committed)
  |> result.replace(Open(transaction:))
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
/// transaction is still the same one, and scopes it to Grind again.
/// An error the function returns wins over what it did to the transaction.
pub fn call(
  open: Open,
  installation: job.Installation,
  deadline_ms: Int,
  function: fn(pog.Connection) -> Result(a, error),
) -> Result(a, CallError(error)) {
  let Open(transaction:) = open
  use id <- result.try(
    transaction_id(transaction)
    |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) }),
  )
  use Nil <- result.try(
    enter_application(transaction)
    |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) }),
  )
  use value <- result.try(function(transaction) |> result.map_error(Returned))
  use Nil <- result.try(still_open(transaction, id))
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
) -> Result(Nil, CallError(error)) {
  case transaction_id(transaction) {
    Ok(current) if current == id -> Ok(Nil)
    Error(pog.PostgresqlError(code: "25P02", ..)) -> Error(Aborted)
    Ok(_) | Error(_) -> Error(Ended)
  }
}

@external(erlang, "grind_postgres_ffi", "application_search_path")
fn application_search_path() -> Option(String)
