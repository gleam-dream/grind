//// A worker's ending function (`grind/worker.with_ending`), run between the
//// statement that ends a job and the insert of its acknowledgement receipt
//// (docs/design/design.typ, "Writing with a job's ending"; ADR-0025).

import exception
import gleam/result
import gleam/string
import grind/internal/application_write
import grind/internal/job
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

/// Runs `write` in the attempt's `open` transaction. An error means the
/// transaction must roll back.
pub fn run(
  open: application_write.Open,
  installation: job.Installation,
  deadline_ms: Int,
  write: worker.BoundEnding,
  facts: worker.EndingFacts,
) -> Result(Nil, Failure) {
  application_write.call(open, installation, deadline_ms, call(write, _, facts))
  |> result.map_error(fn(error) {
    case error {
      application_write.Returned(failure) -> failure
      application_write.Aborted ->
        FunctionFailed("a failed statement aborted the ending transaction")
      application_write.Ended -> TransactionEnded
      application_write.StorageFailed(reason) -> StorageFailed(reason)
    }
  })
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
