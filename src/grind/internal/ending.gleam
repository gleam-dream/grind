//// A worker's ending function (`grind/worker.with_ending`) with its types
//// erased, run between the statement that ends a job and the insert of its
//// acknowledgement receipt (docs/design/design.typ, "Writing with a job's
//// ending"; ADR-0025).

import exception
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import grind/internal/application_write
import grind/internal/job
import grind/internal/postgres/resolution_transaction
import grind/internal/sql
import grind/internal/store
import grind/internal/worker.{type Worker}
import pog
import sinal/correlation.{type Correlation}

/// What is known about the ending when the job's row is updated.
pub type Request {
  Request(
    job_id: Int,
    input_version: String,
    encoded_input: String,
    attempt: Int,
    state: worker.EndedState,
    cause: Option(worker.BusinessFailureCause),
    error_version: Option(String),
    encoded_error: Option(String),
    reason: String,
    snooze_limit: Option(Int),
    description: String,
    correlation: Correlation,
  )
}

/// Why the job did not end: the transaction rolled back, and the attempt can
/// acknowledge again.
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

/// An erased ending function.
pub type Write =
  fn(pog.Connection, Request) -> Result(Nil, Failure)

/// The worker's ending function, erased, or `None` when it declares none.
/// It captures the input and error codecs and nothing else of the worker,
/// because the attempt process keeps it while the handler runs.
pub fn erase(definition: Worker(input, output, error)) -> Option(Write) {
  case definition.ending {
    None -> None
    Some(write) -> {
      let input_codec = definition.input
      let error_codec = definition.error
      Some(fn(transaction, request) {
        write_erased(input_codec, error_codec, write, transaction, request)
      })
    }
  }
}

fn write_erased(
  input_codec: worker.Codec(input),
  error_codec: Option(worker.Codec(error)),
  write: fn(pog.Connection, worker.Ended(input, error)) -> Result(Nil, String),
  transaction: pog.Connection,
  request: Request,
) -> Result(Nil, Failure) {
  use input <- result.try(
    worker.decode_codec(
      input_codec,
      request.input_version,
      request.encoded_input,
    )
    |> result.map_error(fn(error) { FunctionFailed(string.inspect(error)) }),
  )
  let ended =
    worker.Ended(
      job_id: request.job_id,
      input:,
      attempt: request.attempt,
      state: request.state,
      cause: request.cause,
      error: decode_error(error_codec, request),
      reason: request.reason,
      snooze_limit: request.snooze_limit,
      description: request.description,
      correlation: request.correlation,
    )
  case exception.rescue(fn() { write(transaction, ended) }) {
    Ok(Ok(Nil)) -> Ok(Nil)
    Ok(Error(reason)) -> Error(FunctionFailed(reason))
    Error(crash) -> Error(FunctionCrashed(string.inspect(crash)))
  }
}

fn decode_error(
  codec: Option(worker.Codec(error)),
  request: Request,
) -> Option(error) {
  case codec, request.error_version, request.encoded_error {
    Some(codec), Some(version), Some(encoded) ->
      worker.decode_codec(codec, version, encoded) |> option.from_result
    _, _, _ -> None
  }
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
  write: Write,
  request: Request,
) -> Result(Nil, Failure) {
  use id <- result.try(
    application_write.transaction_id(transaction)
    |> result.map_error(storage_failed),
  )
  use Nil <- result.try(
    application_write.enter_application(transaction)
    |> result.map_error(storage_failed),
  )
  use Nil <- result.try(write(transaction, request))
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

fn storage_failed(error: pog.QueryError) -> Failure {
  StorageFailed(string.inspect(error))
}
