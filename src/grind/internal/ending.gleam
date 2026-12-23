//// The one place that runs a worker's ending function
//// (`grind/worker.with_ending`; docs/design/design.typ, "Answers and
//// endings"; ADR-0026).
////
//// `end_next` takes the next stored answer that is due and that this node has
//// an ending for, in a committed statement that counts the try and postpones
//// the next one. The try then locks the job, runs the function with the stored
//// answer and ends the job, in one transaction. A function that refuses,
//// crashes or hangs leaves the answer stored, and a later try runs it again.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import grind/ended
import grind/internal/answer.{type Stored}
import grind/internal/application_write
import grind/internal/convert
import grind/internal/due.{type Contract}
import grind/internal/events
import grind/internal/postgres.{type Database}
import grind/internal/store
import grind/internal/worker.{type Worker}
import grind/telemetry
import pog
import sinal/correlation.{type Correlation}
import sinal/forwarder

/// A worker's ending with its types erased.
pub type End =
  fn(pog.Connection, Facts) -> Result(Nil, Failure)

/// What the row says about the job that ends.
pub type Facts {
  Facts(
    job_id: Int,
    encoded_input: String,
    attempt: Int,
    answer: Stored,
    correlation: Correlation,
  )
}

/// Why a try ended nothing.
pub type Failure {
  FunctionFailed(reason: String)
  FunctionCrashed(reason: String)
  /// The try outlived the storage deadline and was ended.
  FunctionTimedOut
  /// The function ended or replaced the transaction it was given.
  TransactionEnded
  /// The stored input or error does not decode under the deployed codec.
  Undecodable(reason: String)
  /// A statement of Grind's failed.
  StorageFailed(reason: String)
}

/// The worker's ending, or `None` when it declares none. `grind.with_worker`
/// refuses an ending without an error codec.
pub fn erase(definition: Worker(input, output, error)) -> Option(End) {
  case definition.ending, definition.error {
    Some(write), Some(codec) -> {
      let input_decoder = definition.input.decoder
      let error_decoder = codec.decoder
      Some(fn(transaction, facts) {
        let Facts(job_id:, encoded_input:, attempt:, answer:, correlation:) =
          facts
        use input <- result.try(decoded(encoded_input, input_decoder))
        use cause <- result.try(cause(answer, error_decoder))
        let ended = ended.new(job_id:, input:, attempt:, cause:, correlation:)
        case exception.rescue(fn() { write(transaction, ended) }) {
          Ok(Ok(Nil)) -> Ok(Nil)
          Ok(Error(reason)) -> Error(FunctionFailed(reason))
          Error(crash) -> Error(FunctionCrashed(string.inspect(crash)))
        }
      })
    }
    _, _ -> None
  }
}

fn decoded(encoded: String, decoder: decode.Decoder(a)) -> Result(a, Failure) {
  json.parse(encoded, decoder)
  |> result.map_error(fn(error) { Undecodable(string.inspect(error)) })
}

fn cause(
  stored: Stored,
  decoder: decode.Decoder(error),
) -> Result(ended.Cause(error), Failure) {
  let error = fn(make) {
    answer.error(stored)
    |> option.to_result(Undecodable("the job was admitted without an error"))
    |> result.try(decoded(_, decoder))
    |> result.map(make)
  }
  let text = answer.text(stored)
  case answer.cause(stored) {
    answer.StoredBudgetExhausted -> error(ended.BudgetExhausted)
    answer.StoredRetryDeclined -> error(ended.RetryDeclined)
    answer.StoredSettled ->
      error(ended.SettledAsFailed(_, cancellation_requested: False))
    answer.StoredSettledCancelling ->
      error(ended.SettledAsFailed(_, cancellation_requested: True))
    answer.StoredSnoozeLimitReached ->
      Ok(ended.SnoozeLimitReached(snoozes: answer.snoozes(stored), reason: text))
    answer.StoredOutputRefused | answer.StoredErrorRefused ->
      Ok(ended.ResultRefused(text))
    answer.StoredDiscarded -> Ok(ended.Discarded(text))
    answer.StoredCancelled -> Ok(ended.Cancelled(ended.ByHandler(text)))
    answer.StoredCancelledByCaller -> Ok(ended.Cancelled(ended.ByCaller))
    // Its job ends in the statement's own transaction and never waits.
    answer.StoredInputUnreadable -> Error(Undecodable(text))
  }
}

/// What one call of `end_next` did.
pub type Outcome {
  NothingDue
  /// The function's writes and the job's end with this answer committed
  /// together.
  Ended(job_id: Int, answer: Stored)
  /// Nothing committed. The answer is due again at the time its take set.
  TryFailed(job_id: Int, failure: Failure)
  /// Another settler or an operator ended the job first.
  Superseded(job_id: Int)
  /// The reply to COMMIT was lost or cut. The next take finds the job ended,
  /// or its answer still due.
  CommitUnknown(job_id: Int)
}

/// The job an outcome is about, or `None` for `NothingDue`.
pub fn outcome_job_id(outcome: Outcome) -> Option(Int) {
  case outcome {
    NothingDue -> None
    Ended(job_id:, ..)
    | TryFailed(job_id:, ..)
    | Superseded(job_id:)
    | CommitUnknown(job_id:) -> Some(job_id)
  }
}

type Taken {
  Taken(
    job_id: Int,
    queue: String,
    contract: Contract,
    attempt: telemetry.AttemptRef,
    ending_try: Int,
    correlation: Correlation,
  )
}

/// The answers that a take may choose from.
type Candidates {
  AllBut(already: List(Int))
  Only(job_id: Int)
}

/// Takes the answer of the job `job_id`, when it is due, and runs one try. The
/// attempt that stored the answer calls this, so a burst of endings runs in
/// as many processes as it has attempts.
pub fn end_job(
  database: Database,
  queue: String,
  ending: #(Contract, End),
  lease_ms: Int,
  job_id: Int,
) -> Result(Outcome, pog.QueryError) {
  end_one(database, queue, [ending], lease_ms, Only(job_id))
}

/// Takes the next due answer of `queue` that `endings` can end, except the
/// jobs in `already`, and runs one try. A take that fails returns the storage
/// error and changes nothing.
pub fn end_next(
  database: Database,
  queue: String,
  endings: List(#(Contract, End)),
  lease_ms: Int,
  already: List(Int),
) -> Result(Outcome, pog.QueryError) {
  case endings {
    [] -> Ok(NothingDue)
    _ -> end_one(database, queue, endings, lease_ms, AllBut(already))
  }
}

fn end_one(
  database: Database,
  queue: String,
  endings: List(#(Contract, End)),
  lease_ms: Int,
  candidates: Candidates,
) -> Result(Outcome, pog.QueryError) {
  use taken <- result.map(take(database, queue, endings, lease_ms, candidates))
  case taken {
    None -> NothingDue
    Some(taken) -> {
      let assert Ok(end) = due.for_contract(endings, taken.contract)
      let outcome = run_try(database, taken, end)
      observe(database, taken, outcome)
      outcome
    }
  }
}

/// The first try is the one that finds no due time: an answer is due because
/// it is stored.
fn take(
  database: Database,
  queue: String,
  endings: List(#(Contract, End)),
  lease_ms: Int,
  candidates: Candidates,
) -> Result(Option(Taken), pog.QueryError) {
  let #(chosen, ids) = case candidates {
    AllBut(already:) -> #("NOT (id = ANY($4::bigint[]))", already)
    Only(job_id:) -> #("id = ANY($4::bigint[])", [job_id])
  }
  let tries = "CASE WHEN job.settle_at IS NULL THEN 0 ELSE job.settle_tries END"
  pog.query(
    "UPDATE grind_jobs AS job SET settle_attempt_id = job.attempt_id, settle_tries = "
    <> tries
    <> " + 1, settle_at = "
    <> due.postponed_sql(tries, "$3")
    <> " FROM (SELECT id FROM grind_jobs AS job WHERE queue = $1 AND "
    <> is_due
    <> " AND failure_cause = ANY($5::text[]) AND "
    <> due.fits_sql("$2")
    <> " AND "
    <> chosen
    <> " ORDER BY settle_at NULLS FIRST, id FOR NO KEY UPDATE SKIP LOCKED LIMIT 1) AS candidate WHERE job.id = candidate.id RETURNING job.id, job.queue, job.attempt_id, job.attempt_epoch, job.attempt_count, job.settle_tries, job.correlation, "
    <> due.contract_columns,
  )
  |> pog.parameter(pog.text(queue))
  |> pog.parameter(due.contracts(list.map(endings, fn(entry) { entry.0 })))
  |> pog.parameter(pog.int(lease_ms))
  |> pog.parameter(pog.array(pog.int, ids))
  |> pog.parameter(pog.array(pog.text, answer.known_causes()))
  |> pog.returning({
    use job_id <- decode.field(0, decode.int)
    use queue <- decode.field(1, decode.string)
    use attempt_id <- decode.field(2, decode.int)
    use epoch <- decode.field(3, decode.int)
    use attempt <- decode.field(4, decode.int)
    use ending_try <- decode.field(5, decode.int)
    use correlation <- decode.field(6, decode.optional(decode.string))
    use contract <- decode.then(due.contract_decoder(7))
    decode.success(Taken(
      job_id:,
      queue:,
      contract:,
      attempt: telemetry.AttemptRef(attempt_id:, epoch:, attempt:),
      ending_try:,
      correlation: events.correlation(job_id, correlation),
    ))
  })
  |> store.execute_safely(on: postgres.connection(database))
  |> result.map(fn(returned) {
    case returned.rows {
      [taken] -> Some(taken)
      _ -> None
    }
  })
}

const is_due =
  "state = 'executing' AND attempt_owner IS NULL AND COALESCE(settle_at, '-infinity') <= statement_timestamp()"

/// Runs the try in a process that ends with the caller, and
/// ends a try that outlives the storage deadline.
fn run_try(database: Database, taken: Taken, end: End) -> Outcome {
  case
    application_write.run_bounded(
      within: postgres.statement_deadline_ms(database) + 1000,
      transaction: try_once(database, taken, end, _),
    )
  {
    Ok(outcome) -> outcome
    Error(application_write.Cut(committing: True, ..)) ->
      CommitUnknown(taken.job_id)
    Error(application_write.Cut(died: True, ..)) ->
      TryFailed(taken.job_id, FunctionCrashed("its process died"))
    Error(application_write.Cut(died: False, ..)) ->
      TryFailed(taken.job_id, FunctionTimedOut)
  }
}

fn try_once(
  database: Database,
  taken: Taken,
  end: End,
  committing: process.Subject(Nil),
) -> Outcome {
  let job_id = taken.job_id
  let committed = {
    use transaction <- store.transaction_safely(postgres.connection(database))
    // `None` rolls back a try whose job is no longer the one it took.
    let failed = fn(error) { Some(StorageFailed(string.inspect(error))) }
    use open <- result.try(
      application_write.open(transaction) |> result.map_error(failed),
    )
    use #(encoded_input, stored) <- result.try(lock(transaction, taken))
    use Nil <- result.try(
      application_write.call(
        open,
        postgres.installation(database),
        postgres.statement_deadline_ms(database),
        end(
          _,
          Facts(
            job_id:,
            encoded_input:,
            attempt: taken.attempt.attempt,
            answer: stored,
            correlation: taken.correlation,
          ),
        ),
      )
      |> result.map_error(fn(error) { Some(call_failure(error)) }),
    )
    use finished <- result.try(
      answer.finish(transaction, job_id, stored)
      |> result.map_error(fn(error) {
        Some(StorageFailed(string.inspect(error)))
      }),
    )
    case finished {
      False -> Error(None)
      True -> {
        // From here COMMIT may be sent: a try ended after this point has an
        // unknown outcome, not a failed one.
        process.send(committing, Nil)
        Ok(stored)
      }
    }
  }
  case committed {
    Ok(answer) -> Ended(job_id, answer)
    Error(pog.TransactionRolledBack(Some(failure))) ->
      TryFailed(job_id, failure)
    Error(pog.TransactionRolledBack(None)) -> Superseded(job_id)
    Error(pog.TransactionQueryError(error)) ->
      case refused_at_commit(error) {
        True -> TryFailed(job_id, FunctionFailed(string.inspect(error)))
        False -> CommitUnknown(job_id)
      }
  }
}

/// Whether PostgreSQL answered `COMMIT` with a refusal, as for a deferred
/// constraint on the function's rows. A session that was ended (classes 08 and
/// 57) may have committed first.
fn refused_at_commit(error: pog.QueryError) -> Bool {
  case error {
    pog.ConstraintViolated(..) -> True
    pog.PostgresqlError(code:, ..) ->
      !string.starts_with(code, "08") && !string.starts_with(code, "57")
    _ -> False
  }
}

fn call_failure(error: application_write.CallError(Failure)) -> Failure {
  case error {
    application_write.Returned(failure) -> failure
    application_write.Aborted ->
      FunctionFailed("a failed statement aborted the ending transaction")
    application_write.Ended -> TransactionEnded
    application_write.StorageFailed(reason) -> StorageFailed(reason)
  }
}

/// Locks the job while the taken attempt's answer waits. It waits for a row that
/// another holds, within the storage deadline: that can be a take that read the
/// queue just before this job's own take and leaves the job alone, and a try
/// that gave up would postpone the job by a lease for nothing.
fn lock(
  transaction: pog.Connection,
  taken: Taken,
) -> Result(#(String, Stored), Option(Failure)) {
  use returned <- result.try(
    pog.query(
      "SELECT input::text, "
      <> answer.columns
      <> " FROM grind_jobs WHERE id = $1 AND attempt_id = $2 AND "
      <> answer.is_waiting
      <> " FOR NO KEY UPDATE",
    )
    |> pog.parameter(pog.int(taken.job_id))
    |> pog.parameter(pog.int(taken.attempt.attempt_id))
    |> pog.returning({
      use input <- decode.field(0, decode.string)
      use stored <- decode.then(answer.decoder(1))
      decode.success(#(input, stored))
    })
    |> store.execute_safely(on: transaction)
    |> result.map_error(fn(error) { Some(StorageFailed(string.inspect(error))) }),
  )
  case returned.rows {
    [#(input, Ok(stored))] -> Ok(#(input, stored))
    [#(_, Error(reason))] -> Error(Some(Undecodable(reason)))
    _ -> Error(None)
  }
}

/// `[grind, job, ended]` for a try that ended the job, once its commit is
/// known, and `[grind, diagnostic, ending_failed]` for one that did not. The
/// function's own reason is left out, as free text of the application.
fn observe(database: Database, taken: Taken, outcome: Outcome) -> Nil {
  let ref =
    telemetry.JobRef(
      job_id: taken.job_id,
      queue: taken.queue,
      worker_id: taken.contract.worker_id,
      worker_version: taken.contract.worker_version,
      correlation: taken.correlation,
    )
  let failed = fn(failure) {
    let _ =
      forwarder.emit(
        postgres.forwarder(database),
        telemetry.ending_failed(),
        events.job_measurements(),
        telemetry.EndingFailedMetadata(
          ref:,
          attempt: taken.attempt,
          ending_try: taken.ending_try,
          failure:,
        ),
      )
    Nil
  }
  case outcome {
    NothingDue | Superseded(_) -> Nil
    CommitUnknown(_) -> failed(telemetry.EndingCommitUnknown)
    TryFailed(_, failure) ->
      failed(case failure {
        FunctionFailed(_) -> telemetry.EndingFunctionFailed
        FunctionCrashed(_) -> telemetry.EndingFunctionCrashed
        FunctionTimedOut -> telemetry.EndingFunctionTimedOut
        TransactionEnded -> telemetry.EndingTransactionEnded
        Undecodable(_) -> telemetry.EndingUndecodable
        StorageFailed(_) -> telemetry.EndingStorageFailed
      })
    Ended(answer: stored, ..) -> {
      let _ =
        forwarder.emit(
          postgres.forwarder(database),
          telemetry.ended(),
          events.job_measurements(),
          telemetry.JobEndedMetadata(
            ref:,
            attempt: taken.attempt,
            final_state: convert.state(answer.final_state(stored)),
            cause: ended_cause(answer.cause(stored)),
            ending_try: taken.ending_try,
          ),
        )
      Nil
    }
  }
}

fn ended_cause(cause: answer.StoredCause) -> telemetry.JobEndedCause {
  case cause {
    answer.StoredBudgetExhausted -> telemetry.JobBudgetExhausted
    answer.StoredRetryDeclined -> telemetry.JobRetryDeclined
    answer.StoredSettled | answer.StoredSettledCancelling ->
      telemetry.JobSettledAsFailed
    answer.StoredSnoozeLimitReached -> telemetry.JobSnoozeLimitReached
    answer.StoredOutputRefused
    | answer.StoredErrorRefused
    | answer.StoredInputUnreadable -> telemetry.JobResultRefused
    answer.StoredDiscarded -> telemetry.JobDiscarded
    answer.StoredCancelled | answer.StoredCancelledByCaller ->
      telemetry.JobCancelled
  }
}

/// Reports `[grind, diagnostic, unrunnable_jobs]` when answers of `queue` are
/// due that no entry of `endings` can end. A failed read reports nothing; the
/// next one is a minute away.
pub fn report_unended(
  database: Database,
  queue: String,
  endings: List(#(Contract, End)),
) -> Nil {
  let found =
    pog.query(
      "SELECT count(*) OVER (), job.id, job.correlation, "
      <> due.contract_columns
      <> " FROM (SELECT * FROM grind_jobs AS job WHERE queue = $1 AND "
      <> is_due
      <> " AND NOT (failure_cause = ANY($3::text[]) AND "
      <> due.fits_sql("$2")
      <> ") ORDER BY id LIMIT 1000) AS job ORDER BY job.id LIMIT 1",
    )
    |> pog.parameter(pog.text(queue))
    |> pog.parameter(due.contracts(list.map(endings, fn(entry) { entry.0 })))
    |> pog.parameter(pog.array(pog.text, answer.known_causes()))
    |> pog.returning({
      use count <- decode.field(0, decode.int)
      use job_id <- decode.field(1, decode.int)
      use correlation <- decode.field(2, decode.optional(decode.string))
      use contract <- decode.then(due.contract_decoder(3))
      decode.success(#(
        count,
        job_id,
        events.correlation(job_id, correlation),
        contract,
      ))
    })
    |> store.execute_safely(on: postgres.connection(database))
  case found {
    Ok(pog.Returned(rows: [#(count, job_id, correlation, contract)], ..)) -> {
      let _ =
        forwarder.emit(
          postgres.forwarder(database),
          telemetry.unrunnable_jobs(),
          telemetry.UnrunnableJobsMeasurements(count:),
          telemetry.UnrunnableJobsMetadata(
            work: telemetry.Unended,
            example: telemetry.JobRef(
              job_id:,
              queue:,
              worker_id: contract.worker_id,
              worker_version: contract.worker_version,
              correlation:,
            ),
            input_version: contract.input_version,
            output_version: contract.output_version,
            error_version: contract.error_version,
          ),
        )
      Nil
    }
    _ -> Nil
  }
}
