//// A worker's ending function (`grind/worker.with_ending`), run between the
//// statement that ends a job and the insert of its acknowledgement receipt
//// (docs/design/design.typ, "Writing with a job's ending"; ADR-0025).

import exception
import gleam/result
import gleam/string
import grind/internal/application_write
import grind/internal/job
import grind/internal/postgres/resolution_transaction
import grind/internal/sql
import grind/internal/store
import grind/internal/worker
import pog

/// Why the attempt could not confirm the ending, which it then acknowledges
/// again. The transaction rolled back, except that a function which sent
/// `COMMIT` itself committed the writes before it.
pub type Failure {
  FunctionFailed(reason: String)
  FunctionCrashed(reason: String)
  /// The acknowledgement outlived the storage deadline and was ended.
  FunctionTimedOut
  /// The function ended or replaced the transaction it was given.
  TransactionEnded
  /// A statement of Grind's around the function failed.
  StorageFailed(reason: String)
}

/// Pins the transaction to `READ COMMITTED`, which `write` may rely on and
/// `grind.submit_in` requires, even where a pooler dropped the startup
/// parameter that pins the session. Must be its first statement.
pub fn pin_isolation(
  transaction: pog.Connection,
) -> Result(Nil, pog.QueryError) {
  store.call_safely(transaction, sql.pin_read_committed)
  |> result.replace(Nil)
}

/// Runs `write` in the open `transaction` under the application's
/// `search_path`, then scopes the transaction to Grind again. An error means
/// the transaction must roll back.
pub fn run(
  transaction: pog.Connection,
  installation: job.Installation,
  deadline_ms: Int,
  write: worker.BoundEnding,
  facts: worker.EndingFacts,
) -> Result(Nil, Failure) {
  use id <- result.try(
    application_write.transaction_id(transaction)
    |> result.map_error(storage_failed),
  )
  use Nil <- result.try(
    application_write.enter_application(transaction)
    |> result.map_error(storage_failed),
  )
  use Nil <- result.try(call(write, transaction, facts))
  use Nil <- result.try(
    application_write.still_open(transaction, id)
    |> result.map_error(fn(broken) {
      case broken {
        application_write.Aborted ->
          FunctionFailed("a failed statement aborted the ending transaction")
        application_write.Ended -> TransactionEnded
      }
    }),
  )
  resolution_transaction.enter(transaction, installation, deadline_ms)
  |> result.replace(Nil)
  |> result.map_error(fn(error) { StorageFailed(string.inspect(error)) })
}

fn call(
  write: worker.BoundEnding,
  transaction: pog.Connection,
  facts: worker.EndingFacts,
) -> Result(Nil, Failure) {
  case exception.rescue(fn() { write(transaction, facts) }) {
    Ok(Ok(Nil)) -> Ok(Nil)
    Ok(Error(reason)) -> Error(FunctionFailed(reason))
    Error(crash) -> Error(FunctionCrashed(string.inspect(crash)))
  }
}

fn storage_failed(error: pog.QueryError) -> Failure {
  StorageFailed(string.inspect(error))
}
