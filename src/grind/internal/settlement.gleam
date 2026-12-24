//// Declared settlement of abandoned jobs: one take and one try at a time
//// (docs/design/design.typ, "Declared settlement of abandoned jobs";
//// ADR-0021).
////
//// `settle_next` takes the next due job of a worker version the registry
//// declares a settlement for, in a committed statement that moves the job's
//// due time and counts the try, then runs the try in a process that ends
//// with the caller. The try locks the job, checks that it is still due, hands it to the declared function under the application's
//// `search_path`, and applies the decision through the operator resolution
//// protocol in the same Grind-owned transaction. Every failure commits
//// nothing of the try; the take already made the job due later.

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import grind/internal/application_write
import grind/internal/diagnostics
import grind/internal/due.{type Contract}
import grind/internal/events
import grind/internal/job.{type State}
import grind/internal/postgres.{type Database}
import grind/internal/postgres/resolution
import grind/internal/postgres/resolution_queries.{type ResolutionCommand}
import grind/internal/settlement/declared
import grind/internal/store
import grind/internal/unrunnable
import grind/internal/worker
import grind/telemetry
import pog
import sinal/forwarder

/// What one call of `settle_next` did.
pub type Outcome {
  /// No job of a declared worker version is due in the queue.
  NothingDue
  /// The job's decision committed with the function's writes; the job is
  /// now in this state.
  Settled(job_id: Int, state: State)
  /// The function kept the job uncertain for an operator; its writes
  /// committed and the mark ended.
  Declined(job_id: Int)
  /// The try committed nothing; the job is due again at the time its take
  /// set.
  TryFailed(job_id: Int, failure: TryFailure)
  /// The job was no longer due when the try locked it: another settler or an
  /// operator decided it first. Nothing was written.
  Superseded(job_id: Int)
  /// The try's COMMIT was sent and its reply was lost or cut; the next take
  /// finds the job decided or still due.
  CommitUnknown(job_id: Int)
}

/// The job an outcome is about, or `None` for `NothingDue`.
pub fn outcome_job_id(outcome: Outcome) -> Option(Int) {
  case outcome {
    NothingDue -> None
    Settled(job_id:, ..)
    | Declined(job_id:)
    | TryFailed(job_id:, ..)
    | Superseded(job_id:)
    | CommitUnknown(job_id:) -> Some(job_id)
  }
}

/// Why a try committed nothing.
pub type TryFailure {
  FunctionFailed(reason: String)
  FunctionCrashed(reason: String)
  /// The try outlived the storage deadline and was ended.
  FunctionTimedOut
  /// The function ended or replaced the transaction it was given.
  TransactionEnded
  /// The resolution protocol refused the decision, or the reason of a
  /// `LeaveUncertain` cannot be stored.
  Refused(reason: String)
  /// The stored input does not decode under the deployed codec.
  Undecodable(reason: String)
  StorageFailed(reason: String)
}

/// The take: one due job, its due time moved by one lease doubling per try
/// up to the larger of one hour and one lease, its try counted.
type Taken {
  Taken(
    job_id: Int,
    queue: String,
    contract: Contract,
    attempt_id: Int,
    settlement_try: Int,
    correlation: Option(String),
  )
}

/// Takes and tries the next due job of `queue` that `settling` can settle,
/// never one in `already`: a round that runs one try per job passes the jobs
/// it already tried, which a short lease may have made due again. A take that
/// fails returns the storage error and changes nothing.
pub fn settle_next(
  database: Database,
  queue: String,
  settling: List(#(Contract, declared.Settle)),
  has_ending: fn(Contract) -> Bool,
  lease_ms: Int,
  already: List(Int),
) -> Result(Outcome, pog.QueryError) {
  case settling {
    [] -> Ok(NothingDue)
    _ -> {
      let started_us = diagnostics.monotonic_us()
      use tried <- result.map(
        application_write.take_and_try(
          postgres.connection(database),
          within: postgres.statement_deadline_ms(database),
          take: take(queue, settling, lease_ms, already),
          choose: fn(taken: Taken) {
            let assert Ok(settle) = due.for_contract(settling, taken.contract)
            let has_ending = has_ending(taken.contract)
            fn(session, cutoff, committing) {
              try_once(
                database,
                session,
                cutoff,
                taken,
                settle,
                has_ending,
                committing,
              )
            }
          },
        ),
      )
      case tried {
        None -> NothingDue
        Some(#(taken, tried)) -> {
          let outcome = outcome(taken.job_id, tried)
          let duration_us = diagnostics.monotonic_us() - started_us
          observe(database, taken, outcome, duration_us)
          outcome
        }
      }
    }
  }
}

/// Marks the jobs of `queue` that a node of the previous release held
/// uncertain by lease expiry without a mark: uncertain, no acknowledgement
/// receipt for the retained attempt, and no mark for it. It also marks the
/// jobs held that way before schema 14, which adds the mark without a
/// backfill. Returns how many it marked.
pub fn recognise_unmarked(
  database: Database,
  queue: String,
  settling: List(#(Contract, declared.Settle)),
) -> Result(Int, pog.QueryError) {
  case settling {
    [] -> Ok(0)
    _ ->
      pog.query(
        "UPDATE grind_jobs AS job SET settle_attempt_id = job.attempt_id, settle_at = clock_timestamp(), settle_tries = 0 WHERE job.queue = $1 AND job.state = 'uncertain' AND job.attempt_id IS NOT NULL AND job.settle_attempt_id IS DISTINCT FROM job.attempt_id AND "
        <> due.fits_sql("$2")
        <> " AND NOT EXISTS (SELECT 1 FROM grind_job_acknowledgements AS receipt WHERE receipt.job_id = job.id AND receipt.attempt_id = job.attempt_id AND receipt.attempt_epoch = job.attempt_epoch) RETURNING job.id",
      )
      |> pog.parameter(pog.text(queue))
      |> pog.parameter(contracts(settling))
      |> pog.returning(decode.field(0, decode.int, decode.success))
      |> store.execute_safely(on: postgres.connection(database))
      |> result.map(fn(returned) { list.length(returned.rows) })
  }
}

/// Reports the jobs of `queue` that are due and whose worker and version are in
/// `settling`, but under other codec versions. A job of a worker that declares
/// no settlement here waits for an operator, and is not reported.
pub fn report_unsettled(
  database: Database,
  queue: String,
  settling: List(#(Contract, declared.Settle)),
) -> Nil {
  case settling {
    [] -> Nil
    _ ->
      unrunnable.report(
        database,
        queue,
        telemetry.Unsettled,
        is_due <> " AND " <> due.other_codecs_sql("$2"),
        [contracts(settling)],
      )
  }
}

const is_due =
  "state = 'uncertain' AND settle_at IS NOT NULL AND settle_attempt_id = attempt_id AND settle_at <= statement_timestamp()"

fn contracts(settling: List(#(Contract, declared.Settle))) -> pog.Value {
  due.contracts(list.map(settling, fn(entry) { entry.0 }))
}

/// Takes the earliest due job of a declared worker version. A job is due
/// when its due time is at or before the statement's start: a stable time
/// that `grind_jobs_settle_due_idx` can bound, unlike `clock_timestamp()`,
/// so a poll reads only due jobs instead of every uncertain one.
fn take(
  queue: String,
  settling: List(#(Contract, declared.Settle)),
  lease_ms: Int,
  already: List(Int),
) -> pog.Query(Taken) {
  pog.query(take_sql())
  |> pog.parameter(pog.text(queue))
  |> pog.parameter(contracts(settling))
  |> pog.parameter(pog.int(lease_ms))
  |> pog.parameter(pog.array(pog.int, already))
  |> pog.returning({
    use job_id <- decode.field(0, decode.int)
    use queue <- decode.field(1, decode.string)
    use attempt_id <- decode.field(2, decode.int)
    use settlement_try <- decode.field(3, decode.int)
    use correlation <- decode.field(4, decode.optional(decode.string))
    use contract <- decode.then(due.contract_decoder(5))
    decode.success(Taken(
      job_id:,
      queue:,
      contract:,
      attempt_id:,
      settlement_try:,
      correlation:,
    ))
  })
}

/// Takes the next due job. Its parameters are the queue, the contracts, the
/// lease in milliseconds and the jobs to leave out.
pub fn take_sql() -> String {
  "UPDATE grind_jobs AS job SET settle_at = "
  <> due.postponed_sql("job.settle_tries", "$3")
  <> ", settle_tries = job.settle_tries + 1 FROM (SELECT id FROM grind_jobs AS job WHERE queue = $1 AND "
  <> is_due
  <> " AND "
  <> due.unestimated_sql(due.fits_sql("$2"))
  <> " AND NOT (id = ANY($4::bigint[])) ORDER BY settle_at, id FOR NO KEY UPDATE SKIP LOCKED LIMIT 1) AS candidate WHERE job.id = candidate.id RETURNING job.id, job.queue, job.settle_attempt_id, job.settle_tries, job.correlation, "
  <> due.contract_columns
}

/// `[grind, diagnostic, settlement]` for a try that applied no decision; an
/// applied decision was reported as `[grind, job, resolved]`.
fn observe(
  database: Database,
  taken: Taken,
  outcome: Outcome,
  duration_us: Int,
) -> Nil {
  let reported = case outcome {
    NothingDue | Settled(..) -> None
    Declined(_) -> Some(telemetry.SettlementDeclined)
    Superseded(_) -> Some(telemetry.SettlementSuperseded)
    CommitUnknown(_) -> Some(telemetry.SettlementCommitUnknown)
    TryFailed(_, failure) ->
      Some(telemetry.SettlementFailed(failure_kind(failure)))
  }
  case reported {
    None -> Nil
    Some(outcome) -> {
      let _ =
        forwarder.emit(
          postgres.forwarder(database),
          telemetry.settlement(),
          telemetry.SettlementMeasurements(
            count: 1,
            settlement_try: taken.settlement_try,
            duration_us:,
          ),
          telemetry.SettlementMetadata(
            ref: telemetry.JobRef(
              job_id: taken.job_id,
              queue: taken.queue,
              worker_id: taken.contract.worker_id,
              worker_version: taken.contract.worker_version,
              correlation: events.correlation(taken.job_id, taken.correlation),
            ),
            attempt_id: taken.attempt_id,
            outcome:,
          ),
        )
      Nil
    }
  }
}

fn failure_kind(failure: TryFailure) -> telemetry.SettlementFailure {
  case failure {
    FunctionFailed(_) -> telemetry.SettlementFunctionFailed
    FunctionCrashed(_) -> telemetry.SettlementFunctionCrashed
    FunctionTimedOut -> telemetry.SettlementFunctionTimedOut
    TransactionEnded -> telemetry.SettlementTransactionEnded
    Refused(_) -> telemetry.SettlementDecisionRefused
    Undecodable(_) -> telemetry.SettlementInputUndecodable
    StorageFailed(_) -> telemetry.SettlementStorageFailed
  }
}

type Locked {
  Locked(
    queue: String,
    input_version: String,
    encoded_input: String,
    attempt: Int,
    cause: worker.AbandonmentCause,
    replays: Int,
    authorized_replays: Int,
    try_number: Int,
    cancellation_requested: Bool,
    held_at_us: Int,
    description: String,
    correlation: Option(String),
  )
}

type Commit {
  CommitResolved(State, ResolutionCommand)
  CommitDeclined
}

/// What a try's transaction gave.
type Attempted {
  Committed(Commit)
  Refusal(Abort)
  /// The session failed. What was sent before decides whether it may have
  /// committed.
  Broken(pog.QueryError)
}

/// Why a try's transaction rolled back.
type Abort {
  /// The try failed; the job is due again later.
  Failed(TryFailure)
  /// The job was no longer due under the taken mark.
  NotDue
  /// The decision can never commit; the mark ends as declined, with this
  /// reason, in a separate write.
  Declines(reason: String)
}

fn try_once(
  database: Database,
  session: pog.Connection,
  cutoff: application_write.Cutoff,
  taken: Taken,
  settle: declared.Settle,
  has_ending: Bool,
  committing: process.Subject(Nil),
) -> Attempted {
  let Taken(job_id:, attempt_id:, ..) = taken
  let installation = postgres.installation(database)
  let committed =
    store.transaction_safely(session, fn(transaction) {
      use open <- result.try(
        application_write.open(transaction, installation, cutoff)
        |> result.map_error(fn(error) { Failed(storage_failed(error)) }),
      )
      use locked <- result.try(lock(transaction, job_id, attempt_id))
      let request =
        declared.Request(
          installation:,
          job_id:,
          queue: locked.queue,
          input_version: locked.input_version,
          encoded_input: locked.encoded_input,
          attempt_id:,
          attempt: locked.attempt,
          cause: locked.cause,
          replays: locked.replays,
          authorized_replays: locked.authorized_replays,
          try_number: locked.try_number,
          cancellation_requested: locked.cancellation_requested,
          held_at_us: locked.held_at_us,
          description: locked.description,
          correlation: locked.correlation,
        )
      use decided <- result.try(
        application_write.call(open, settle(_, request))
        |> result.map_error(abort),
      )
      let commit = case decided {
        declared.Resolve(command) -> {
          use state <- result.try(
            resolution.apply_fresh_in(transaction, command, has_ending)
            |> result.map_error(fn(error) {
              Failed(Refused(string.inspect(error)))
            }),
          )
          use Nil <- result.map(end_mark(transaction, job_id, attempt_id, None))
          CommitResolved(state, command)
        }
        declared.Leave(reason) ->
          end_mark(transaction, job_id, attempt_id, Some(reason))
          |> result.replace(CommitDeclined)
      }
      // From here COMMIT may be sent: a try ended after this point has an
      // unknown outcome, not a failed one.
      case commit {
        Ok(_) -> process.send(committing, Nil)
        Error(_) -> Nil
      }
      commit
    })
  case attempted(committed) {
    Committed(CommitResolved(state, command)) as resolved -> {
      resolution.emit_resolved(
        postgres.forwarder(database),
        events.correlation(job_id, taken.correlation),
        command,
        state,
        telemetry.Replied,
      )
      resolved
    }
    Refusal(Declines(reason)) ->
      decline(database, session, cutoff, job_id, attempt_id, reason, committing)
    other -> other
  }
}

fn attempted(
  committed: Result(Commit, pog.TransactionError(Abort)),
) -> Attempted {
  case committed {
    Ok(commit) -> Committed(commit)
    Error(pog.TransactionRolledBack(abort)) -> Refusal(abort)
    Error(pog.TransactionQueryError(error)) -> Broken(error)
  }
}

fn outcome(job_id: Int, tried: application_write.Tried(Attempted)) -> Outcome {
  let application_write.Tried(result:, committing:) = tried
  case result {
    Ok(Committed(CommitResolved(state, _))) -> Settled(job_id, state)
    Ok(Committed(CommitDeclined)) -> Declined(job_id)
    Ok(Refusal(Failed(failure))) -> TryFailed(job_id, failure)
    Ok(Refusal(NotDue)) | Ok(Refusal(Declines(_))) -> Superseded(job_id)
    Ok(Broken(_)) | Error(_) if committing -> CommitUnknown(job_id)
    Ok(Broken(error)) -> TryFailed(job_id, storage_failed(error))
    Error(application_write.Died) ->
      TryFailed(job_id, FunctionCrashed("its process died"))
    Error(application_write.PastDeadline) -> TryFailed(job_id, FunctionTimedOut)
  }
}

/// A decision that cannot commit ends the try with its own reason, even when
/// a failed statement of the function aborted the transaction.
fn abort(error: application_write.CallError(declared.Failure)) -> Abort {
  case error {
    application_write.Returned(failure) ->
      case failure {
        declared.FunctionFailed(reason) -> Failed(FunctionFailed(reason))
        declared.FunctionCrashed(reason) -> Failed(FunctionCrashed(reason))
        declared.Undecodable(reason) -> Failed(Undecodable(reason))
        declared.Refused(reason) -> Failed(Refused(reason))
        declared.RefusedForGood(reason) -> Declines(reason)
      }
    application_write.Aborted ->
      Failed(FunctionFailed(
        "a failed statement aborted the settlement transaction",
      ))
    application_write.Ended -> Failed(TransactionEnded)
    application_write.StorageFailed(reason) -> Failed(StorageFailed(reason))
  }
}

/// Ends the mark of a decision that can never commit, as declined, without
/// the function's writes, which rolled back with the try.
fn decline(
  database: Database,
  session: pog.Connection,
  cutoff: application_write.Cutoff,
  job_id: Int,
  attempt_id: Int,
  reason: String,
  committing: process.Subject(Nil),
) -> Attempted {
  attempted({
    use transaction <- store.transaction_safely(session)
    use _ <- result.try(
      application_write.open(
        transaction,
        postgres.installation(database),
        cutoff,
      )
      |> result.map_error(fn(error) { Failed(storage_failed(error)) }),
    )
    use Nil <- result.map(end_mark(
      transaction,
      job_id,
      attempt_id,
      Some(reason),
    ))
    // From here COMMIT may be sent, as for a try's own commit.
    process.send(committing, Nil)
    CommitDeclined
  })
}

/// Locks the job and reads it, only while it is still due under the mark the
/// take counted. It waits for a row that another holds, within the storage
/// deadline, as an ending does. An attempt Grind acknowledged as
/// abandoned, at its timeout or after its handler crashed, has an
/// acknowledgement receipt and the job's `failure_cause` names which; one
/// whose lease expired has no receipt. A timeout held before the cause was
/// stored has a receipt and no cause.
fn lock(
  transaction: pog.Connection,
  job_id: Int,
  attempt_id: Int,
) -> Result(Locked, Abort) {
  pog.query(
    "SELECT job.queue, job.input_version, job.input::text, job.attempt_count, CASE WHEN NOT EXISTS (SELECT 1 FROM grind_job_acknowledgements AS receipt WHERE receipt.job_id = job.id AND receipt.attempt_id = job.attempt_id AND receipt.attempt_epoch = job.attempt_epoch) THEN 'lease_expired' WHEN job.failure_cause = 'handler_crashed' THEN 'handler_crashed' ELSE 'timed_out' END, job.replay_count, (SELECT count(*) FROM grind_job_resolutions AS resolution WHERE resolution.job_id = job.id AND resolution.decision = 'authorize_replay')::bigint, job.settle_tries, job.cancel_requested_at IS NOT NULL, (extract(epoch FROM COALESCE(job.uncertain_at, clock_timestamp())) * 1000000)::bigint, COALESCE(job.failure_description, ''), job.correlation FROM grind_jobs AS job WHERE job.id = $1 AND job.state = 'uncertain' AND job.settle_at IS NOT NULL AND job.settle_attempt_id = job.attempt_id AND job.attempt_id = $2 FOR NO KEY UPDATE OF job",
  )
  |> pog.parameter(pog.int(job_id))
  |> pog.parameter(pog.int(attempt_id))
  |> pog.returning({
    use queue <- decode.field(0, decode.string)
    use input_version <- decode.field(1, decode.string)
    use encoded_input <- decode.field(2, decode.string)
    use attempt <- decode.field(3, decode.int)
    use cause <- decode.field(4, decode.string)
    use replays <- decode.field(5, decode.int)
    use authorized_replays <- decode.field(6, decode.int)
    use try_number <- decode.field(7, decode.int)
    use cancellation_requested <- decode.field(8, decode.bool)
    use held_at_us <- decode.field(9, decode.int)
    use description <- decode.field(10, decode.string)
    use correlation <- decode.field(11, decode.optional(decode.string))
    decode.success(Locked(
      queue:,
      input_version:,
      encoded_input:,
      attempt:,
      cause: case cause {
        "lease_expired" -> worker.LeaseExpired
        "handler_crashed" -> worker.HandlerCrashed
        _ -> worker.TimedOut
      },
      replays:,
      authorized_replays:,
      try_number:,
      cancellation_requested:,
      held_at_us:,
      description:,
      correlation:,
    ))
  })
  |> store.execute_safely(on: transaction)
  |> result.map_error(fn(error) { Failed(storage_failed(error)) })
  |> result.try(fn(returned) {
    case returned.rows {
      [locked] -> Ok(locked)
      _ -> Error(NotDue)
    }
  })
}

/// Ends the mark of the settled attempt: it keeps the attempt and loses
/// its due time. A declined settlement appends its reason to the job's
/// description and requires the job to be uncertain under the same mark.
fn end_mark(
  transaction: pog.Connection,
  job_id: Int,
  attempt_id: Int,
  declined: Option(String),
) -> Result(Nil, Abort) {
  let query = case declined {
    None ->
      pog.query(
        "UPDATE grind_jobs SET settle_at = NULL WHERE id = $1 AND settle_attempt_id = $2 RETURNING id",
      )
      |> pog.parameter(pog.int(job_id))
      |> pog.parameter(pog.int(attempt_id))
    Some(reason) ->
      pog.query(
        "UPDATE grind_jobs SET settle_at = NULL, failure_description = CASE WHEN failure_description IS NULL THEN $3 ELSE failure_description || '; ' || $3 END WHERE id = $1 AND state = 'uncertain' AND attempt_id = $2 AND settle_attempt_id = $2 AND settle_at IS NOT NULL RETURNING id",
      )
      |> pog.parameter(pog.int(job_id))
      |> pog.parameter(pog.int(attempt_id))
      |> pog.parameter(pog.text(reason))
  }
  query
  |> pog.returning(decode.field(0, decode.int, decode.success))
  |> store.execute_safely(on: transaction)
  |> result.map_error(fn(error) { Failed(storage_failed(error)) })
  |> result.try(fn(returned) {
    case returned.rows {
      [_] -> Ok(Nil)
      _ -> Error(NotDue)
    }
  })
}

fn storage_failed(error: pog.QueryError) -> TryFailure {
  StorageFailed(string.inspect(error))
}
