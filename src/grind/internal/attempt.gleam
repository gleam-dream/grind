//// The claim/renew/acknowledge protocol driving one attempt's lifecycle
//// against `grind_jobs`: `claim_one` claims a due row, `execute_claim` runs
//// its typed handler, `renew_many_observed` extends leases while they run, and
//// `acknowledge` commits the proposed outcome through the same attempt
//// fence `claim_one` established. The acknowledgement transaction and
//// receipt matching live in `grind/internal/attempt/acknowledgement`.

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/time/timestamp
import grind/internal/application_write
import grind/internal/attempt/acknowledgement.{type Claim, AckProposal, Claim} as attempt_acknowledgement
import grind/internal/convert
import grind/internal/diagnostics
import grind/internal/ending
import grind/internal/events
import grind/internal/job.{type State}
import grind/internal/lease
import grind/internal/postgres.{type Database}
import grind/internal/registry.{type Registry}
import grind/internal/sql
import grind/internal/store
import grind/internal/worker
import grind/telemetry
import pog
import sinal/correlation
import sinal/forwarder.{type Forwarder}

/// A claimed row bound to its registered typed execution closure and the
/// worker policies its attempt process enforces.
pub opaque type ClaimedJob {
  ClaimedJob(
    claim: Claim,
    queue: String,
    run: fn(worker.Context) -> worker.Execution,
    timeout_ms: Option(Int),
    abandonment: worker.Abandonment,
    ending: Option(ending.Write),
    connection: pog.Connection,
  )
}

/// One row of a batch claim: runnable here, holding a codec contract that no
/// longer matches its registered worker (it must be parked), or unable to run
/// for another reason.
pub type ClaimedRow {
  Runnable(ClaimedJob)
  Mismatched(Mismatch)
  Unrunnable(postgres.QueueRunError)
}

/// A claimed row whose stored codec version differs from the registered one.
/// Nothing is written for it until `park` runs.
pub opaque type Mismatch {
  Mismatch(claim: Claim, kind: String, expected: String, actual: String)
}

/// Atomically claims one due row without running its handler in the caller.
/// The attempt process owns acknowledgement; its consumer's independent
/// renewer extends the live lease after this boundary.
pub fn claim_one(
  database: Database,
  queue: String,
  workers: Registry,
  attempt_owner: String,
  lease_duration_ms: Int,
) -> Result(Option(ClaimedJob), postgres.QueueRunError) {
  case
    claim_batch(database, queue, workers, attempt_owner, lease_duration_ms, 1)
  {
    Error(error) -> Error(error)
    Ok([]) -> Ok(None)
    Ok([Runnable(claimed)]) -> Ok(Some(claimed))
    Ok([Mismatched(mismatch)]) ->
      case park(database, queue, attempt_owner, [mismatch]) {
        Ok(Nil) -> Error(mismatch_error(mismatch))
        Error(error) -> Error(error)
      }
    Ok([Unrunnable(error)]) -> Error(error)
    Ok([_, _, ..]) -> Error(postgres.QueueStorageInvariantViolated)
  }
}

/// Atomically claims up to `limit` due rows in one statement, after one
/// quarantine scan, without running a handler in the caller. The rows come
/// back in selection order (earliest `available_at`, then job ID), each with
/// its own attempt fence and a lease that starts at the claim.
///
/// The outer error means no claim was returned to the caller, not that none
/// committed: a lost reply after the claim statement committed leaves its
/// rows executing until lease-expiry recovery. A `Mismatched` row is not
/// written here: the caller starts the batch's runnable rows first and then
/// passes each mismatch to `park`, so no parking write ever runs between a
/// runnable row's claim and its start. The other rows of the batch stay
/// claimed whatever happens to one row.
pub fn claim_batch(
  database: Database,
  queue: String,
  workers: Registry,
  attempt_owner: String,
  lease_duration_ms: Int,
  limit: Int,
) -> Result(List(ClaimedRow), postgres.QueueRunError) {
  let fwd = postgres.forwarder(database)
  let reference = diagnostics.queue_ref(queue, attempt_owner)
  let measured =
    lease.quarantine_expired_in_queue_measured(
      postgres.connection(database),
      fwd,
      queue,
    )
  case
    diagnostics.checkout(
      fwd,
      reference,
      telemetry.QuarantineScan,
      telemetry.MainPool,
      measured,
    )
  {
    Error(error) -> {
      diagnostics.claim_failed(
        fwd,
        reference,
        telemetry.QuarantineScan,
        error,
        measured.call_duration_us,
      )
      Error(postgres.QueueClaimFailed(error))
    }
    Ok(Nil) ->
      claim_registered_jobs(
        database,
        queue,
        workers,
        attempt_owner,
        registry.identities(workers),
        lease_duration_ms,
        limit,
      )
  }
}

/// Executes only the typed closure captured when a matching job was claimed.
pub fn execute_claim(
  claimed: ClaimedJob,
  context: worker.Context,
) -> worker.Execution {
  let ClaimedJob(run:, ..) = claimed
  run(context)
}

/// The claim once its handler closure has gone to the handler process: the
/// same fence, policies, ending function and connection, without the rest of
/// the worker. The attempt actor keeps this, so a running job's handler lives
/// only in its own process.
/// Executing it again is a programming error and panics.
pub fn handed_off(claimed: ClaimedJob) -> ClaimedJob {
  ClaimedJob(..claimed, run: already_handed_off)
}

fn already_handed_off(_context: worker.Context) -> worker.Execution {
  panic as "grind: this claim's handler already went to its handler process"
}

/// The worker's handler timeout, `None` when it has none.
pub fn claim_timeout_ms(claimed: ClaimedJob) -> Option(Int) {
  claimed.timeout_ms
}

/// The worker's abandonment policy.
pub fn claim_abandonment(claimed: ClaimedJob) -> worker.Abandonment {
  claimed.abandonment
}

/// The handler context for this claim. `cancellation` must select on a
/// subject owned by the process that runs the handler.
pub fn claim_context(
  claimed: ClaimedJob,
  cancellation: process.Selector(Nil),
  deadline: Option(timestamp.Timestamp),
) -> worker.Context {
  let Claim(
    id:,
    current_attempt:,
    max_attempts:,
    snooze_count:,
    correlation:,
    ..,
  ) = claimed.claim
  worker.Context(
    job_id: id,
    attempt: current_attempt,
    max_attempts:,
    snooze_count:,
    queue: claimed.queue,
    correlation: stored_correlation(id, correlation),
    cancellation:,
    deadline:,
    connection: claimed.connection,
  )
}

/// Runs the claim's handler in the calling process with a context whose
/// cancellation never fires and that has no deadline. The consumer runs
/// handlers through its attempt process instead; tests drive claims with
/// this.
pub fn execute_claim_inline(claimed: ClaimedJob) -> worker.Execution {
  execute_claim(claimed, claim_context(claimed, process.new_selector(), None))
}

/// The correlation stored with a job, or one derived from its id for a row
/// admitted before correlations were stored.
pub fn stored_correlation(
  job_id: Int,
  stored: Option(String),
) -> correlation.Correlation {
  events.correlation(job_id, stored)
}

/// What lease renewal needs from a claim: its fence and its diagnostic
/// identity. It holds no handler closure or input, so tracking a lease
/// neither copies nor retains the worker, whatever the worker captures.
pub opaque type LeaseFence {
  LeaseFence(
    id: Int,
    attempt_id: Int,
    epoch: Int,
    context: telemetry.AttemptContext,
  )
}

/// The claim's lease fence, for the renewer.
pub fn lease_fence(claimed: ClaimedJob, owner: String) -> LeaseFence {
  let ClaimedJob(claim:, queue:, ..) = claimed
  let Claim(id:, attempt_id:, epoch:, ..) = claim
  LeaseFence(
    id:,
    attempt_id:,
    epoch:,
    context: diagnostic_context_from_claim(claim, queue, owner),
  )
}

/// The fence's job id, attempt id and epoch.
pub fn fence_identity(fence: LeaseFence) -> #(Int, Int, Int) {
  #(fence.id, fence.attempt_id, fence.epoch)
}

/// The fence's diagnostic context.
pub fn fence_context(fence: LeaseFence) -> telemetry.AttemptContext {
  fence.context
}

/// Returns stable fencing fields for the queue actor's private active entry.
pub fn claim_identity(claimed: ClaimedJob) -> #(Int, Int, Int) {
  let ClaimedJob(claim: claim, ..) = claimed
  let Claim(id:, attempt_id:, epoch:, ..) = claim
  #(id, attempt_id, epoch)
}

pub fn diagnostic_context(
  claimed: ClaimedJob,
  queue: String,
  owner: String,
) -> telemetry.AttemptContext {
  let ClaimedJob(claim:, ..) = claimed
  diagnostic_context_from_claim(claim, queue, owner)
}

fn diagnostic_context_from_claim(
  claim: Claim,
  queue: String,
  owner: String,
) -> telemetry.AttemptContext {
  let Claim(
    id:,
    attempt_id:,
    epoch:,
    current_attempt:,
    worker_id:,
    worker_version:,
    ..,
  ) = claim
  telemetry.AttemptContext(
    ref: telemetry.JobRef(
      job_id: id,
      queue:,
      worker_id:,
      worker_version:,
      correlation: events.correlation(id, claim.correlation),
    ),
    attempt: telemetry.AttemptRef(attempt_id:, epoch:, attempt: current_attempt),
    consumer: diagnostics.consumer_ref(owner),
  )
}

fn claim_previous_state(claim: Claim) -> String {
  let Claim(previous_state:, ..) = claim
  previous_state
}

/// A skipped row is still live but locked, typically by its own ACK.
/// Skipping it preserves progress for the rest of the renewal batch.
pub type BatchRenewal {
  BatchRenewed
  BatchLocked
  BatchLeaseLost
}

pub type ObservedRenewal {
  ObservedRenewal(
    attempt_id: Int,
    epoch: Int,
    status: BatchRenewal,
    remaining_lease_ms: Option(Int),
    /// A caller's cancellation of this attempt has committed.
    cancel_requested: Bool,
  )
}

/// Renews one consumer's leases in one bounded checkout on its reserved
/// connection. The candidate lock never waits for an acknowledgement's row.
/// Both candidate selection and update retain the live database-time fence.
pub fn renew_many_observed(
  connection: pog.Connection,
  queue: String,
  owner: String,
  fences: List(LeaseFence),
  lease_duration_ms: Int,
) -> store.Measured(Result(List(ObservedRenewal), pog.QueryError)) {
  let identities = list.map(fences, fence_identity)
  let live = lease.live_lease_predicate("clock_timestamp()")
  let query =
    pog.query(
      "WITH fences AS (SELECT * FROM unnest($1::bigint[], $2::bigint[], $3::bigint[]) AS f(id, attempt_id, epoch)), locked AS MATERIALIZED (SELECT j.id FROM grind_jobs j JOIN fences f ON j.id = f.id AND j.attempt_id = f.attempt_id AND j.attempt_epoch = f.epoch WHERE j.queue = $4 AND j.attempt_owner = $5 AND j.state = 'executing' AND "
      <> live
      <> " FOR NO KEY UPDATE OF j SKIP LOCKED), renewed AS (UPDATE grind_jobs j SET lease_expires_at = clock_timestamp() + ($6::double precision * interval '1 millisecond') FROM locked l WHERE j.id = l.id AND "
      <> live
      <> " RETURNING j.id, j.lease_expires_at AS new_lease_expires_at) SELECT f.attempt_id, f.epoch, CASE WHEN r.id IS NOT NULL THEN 1 WHEN j.state = 'executing' AND j.queue = $4 AND j.attempt_owner = $5 AND j.attempt_id = f.attempt_id AND j.attempt_epoch = f.epoch AND j."
      <> live
      <> " THEN 2 ELSE 0 END, CASE WHEN r.id IS NOT NULL THEN floor(extract(epoch FROM (r.new_lease_expires_at - clock_timestamp())) * 1000)::bigint WHEN j.queue = $4 AND j.attempt_owner = $5 AND j.attempt_id = f.attempt_id AND j.attempt_epoch = f.epoch THEN floor(extract(epoch FROM (j.lease_expires_at - clock_timestamp())) * 1000)::bigint ELSE NULL::bigint END, coalesce(j.cancel_requested_at IS NOT NULL AND j.attempt_id = f.attempt_id AND j.attempt_epoch = f.epoch, false) FROM fences f LEFT JOIN renewed r ON r.id = f.id LEFT JOIN grind_jobs j ON j.id = f.id",
    )
    |> pog.parameter(pog.array(pog.int, list.map(identities, fn(x) { x.0 })))
    |> pog.parameter(pog.array(pog.int, list.map(identities, fn(x) { x.1 })))
    |> pog.parameter(pog.array(pog.int, list.map(identities, fn(x) { x.2 })))
    |> pog.parameter(pog.text(queue))
    |> pog.parameter(pog.text(owner))
    |> pog.parameter(pog.int(lease_duration_ms))
    |> pog.returning({
      use attempt_id <- decode.field(0, decode.int)
      use epoch <- decode.field(1, decode.int)
      use status <- decode.field(2, decode.int)
      let status = case status {
        1 -> BatchRenewed
        2 -> BatchLocked
        _ -> BatchLeaseLost
      }
      use remaining_lease_ms <- decode.field(3, decode.optional(decode.int))
      use cancel_requested <- decode.field(4, decode.bool)
      decode.success(ObservedRenewal(
        attempt_id:,
        epoch:,
        status:,
        remaining_lease_ms:,
        cancel_requested:,
      ))
    })
  let measured = store.execute_measured(query, on: connection)
  let value = case measured.value {
    Error(error) -> Error(error)
    Ok(returned) -> Ok(returned.rows)
  }
  store.Measured(
    value:,
    call_duration_us: measured.call_duration_us,
    checkout: measured.checkout,
  )
}

/// Releases a claim only when its exact attempt still owns the executing row.
/// This is used when the temporary worker child failed to start before
/// receiving `StartAttempt`, so it refunds the uninvoked attempt.
pub fn release_unstarted(
  database: Database,
  queue: String,
  attempt_owner: String,
  claimed: ClaimedJob,
) -> Result(Bool, postgres.QueueRunError) {
  let connection = postgres.connection(database)
  let forwarder = postgres.forwarder(database)
  let ClaimedJob(claim: claim, ..) = claimed
  let Claim(id:, attempt_id:, epoch:, worker_id:, worker_version:, ..) = claim
  case
    store.call_safely(connection, fn(connection) {
      sql.release_unstarted_claim(
        connection,
        id,
        queue,
        attempt_id,
        epoch,
        attempt_owner,
        claim_previous_state(claim),
      )
    })
  {
    Error(error) -> Error(postgres.QueueClaimReleaseFailed(error))
    Ok(returned) ->
      case returned.rows {
        [_] -> {
          case job.state_of_stored(claim_previous_state(claim)) {
            Error(Nil) -> Nil
            Ok(restored_state) ->
              emit_released(
                forwarder,
                events.correlation(claim.id, claim.correlation),
                queue,
                id,
                worker_id,
                worker_version,
                attempt_id,
                epoch,
                claim.current_attempt,
                restored_state,
              )
          }
          Ok(True)
        }
        [] -> Ok(False)
        _ -> Error(postgres.QueueClaimReleaseRejected)
      }
  }
}

/// Builds and forwards `[grind, job, released]` for a claim refunded before
/// its worker ever ran. Called only after the release's own fenced
/// `UPDATE ... RETURNING` already returned that row. `epoch` is the
/// *released* attempt's own epoch (the value this claim was made under) —
/// the row's own `attempt_epoch` column is incremented again by the next
/// claim, so it no longer matches this event's `epoch` by the time a handler
/// might read it back.
fn emit_released(
  fwd: Forwarder,
  correlation: correlation.Correlation,
  queue: String,
  job_id: Int,
  worker_id: String,
  worker_version: String,
  attempt_id: Int,
  epoch: Int,
  attempt: Int,
  restored_state: State,
) -> Nil {
  let _ =
    forwarder.emit(
      fwd,
      telemetry.released(),
      events.job_measurements(),
      telemetry.ReleasedMetadata(
        ref: telemetry.JobRef(
          job_id:,
          queue:,
          worker_id:,
          worker_version:,
          correlation:,
        ),
        attempt: telemetry.AttemptRef(attempt_id:, epoch:, attempt:),
        restored_state: convert.state(restored_state),
      ),
    )
  Nil
}

/// Commits the proposed worker outcome through the same attempt fence.
///
/// A PostgreSQL data exception (SQLSTATE class 22) rolled the transaction
/// back and is a property of the proposed values, so the same proposal can
/// never commit. It is replaced once by `worker.refused_by_storage`, whose
/// text is Grind-authored, and that replacement is acknowledged under the
/// same command. Nothing committed for the refused proposal, so no receipt
/// can conflict with the replacement.
pub fn acknowledge(
  database: Database,
  queue: String,
  attempt_owner: String,
  claimed: ClaimedJob,
  execution: worker.Execution,
) -> Result(Bool, postgres.QueueRunError) {
  let result =
    acknowledge_once(database, queue, attempt_owner, claimed, execution)
  case result {
    Error(postgres.QueueAckFailed(error)) ->
      case postgres.data_exception_code(error) {
        Some(sqlstate) ->
          acknowledge_once(
            database,
            queue,
            attempt_owner,
            claimed,
            worker.refused_by_storage(execution, sqlstate),
          )
        None -> result
      }
    _ -> result
  }
}

fn acknowledge_once(
  database: Database,
  queue: String,
  attempt_owner: String,
  claimed: ClaimedJob,
  execution: worker.Execution,
) -> Result(Bool, postgres.QueueRunError) {
  let Claim(output_version:, error_version:, ..) = claimed.claim
  case execution {
    worker.ExecutedSuccess(actual_version, _) ->
      case actual_version == output_version {
        True ->
          run_acknowledgement(
            database,
            queue,
            attempt_owner,
            claimed,
            execution,
            output_version,
          )
        False ->
          Error(postgres.QueueAckProposalCodecMismatch(
            worker.OutputCodec,
            output_version,
            actual_version,
          ))
      }
    worker.ExecutedBusinessFailure(actual_version, _, _, _) ->
      case actual_version == error_version {
        True ->
          run_acknowledgement(
            database,
            queue,
            attempt_owner,
            claimed,
            execution,
            output_version,
          )
        False ->
          Error(postgres.QueueAckProposalCodecMismatch(
            worker.ErrorCodec,
            option_version(error_version),
            option_version(actual_version),
          ))
      }
    worker.ExecutedRetryable(actual_version, _, _, _) ->
      case actual_version == error_version {
        True ->
          run_acknowledgement(
            database,
            queue,
            attempt_owner,
            claimed,
            execution,
            output_version,
          )
        False ->
          Error(postgres.QueueAckProposalCodecMismatch(
            worker.ErrorCodec,
            option_version(error_version),
            option_version(actual_version),
          ))
      }
    worker.ExecutedInvalidInput(_) | worker.ExecutedUnencodable(_, _) ->
      run_acknowledgement(
        database,
        queue,
        attempt_owner,
        claimed,
        execution,
        output_version,
      )
    worker.ExecutedSnoozed(_, _)
    | worker.ExecutedSnoozeLimitReached(_, _)
    | worker.ExecutedDiscarded(_)
    | worker.ExecutedCancelled(_)
    | worker.ExecutedUncertain(_)
    | worker.ExecutedAbandoned(_, _) ->
      run_acknowledgement(
        database,
        queue,
        attempt_owner,
        claimed,
        execution,
        output_version,
      )
  }
}

fn claim_registered_jobs(
  database: Database,
  queue: String,
  workers: Registry,
  attempt_owner: String,
  identities: List(#(String, String)),
  lease_duration_ms: Int,
  limit: Int,
) -> Result(List(ClaimedRow), postgres.QueueRunError) {
  let connection = postgres.connection(database)
  let forwarder = postgres.forwarder(database)
  let eligibility =
    list.index_map(identities, fn(_, index) {
      let id_parameter = 5 + index * 2
      let version_parameter = id_parameter + 1
      "(worker_id = $"
      <> int.to_string(id_parameter)
      <> " AND worker_version = $"
      <> int.to_string(version_parameter)
      <> ")"
    })
    |> string.join(" OR ")
  // `statement_timestamp()` (stable for this statement's whole duration,
  // unlike the per-row-volatile `clock_timestamp()`) so the planner can
  // treat this as a real index condition against `grind_jobs_claim_idx`
  // instead of a post-scan filter — measured 0.92ms -> 0.009ms against a
  // large `grind_jobs`. Never used for a lease/fencing comparison (those
  // stay on `clock_timestamp()`, see `lease.live_lease_predicate`'s own doc
  // comment): this is a plain "is this job due yet" eligibility check, not
  // a fence against another process's concurrent claim.
  let eligible_state =
    "state IN ('queued', 'scheduled', 'retryable') AND available_at <= statement_timestamp()"
  // `FOR NO KEY UPDATE`, not `FOR UPDATE`: this candidate lock's own
  // `UPDATE` never touches `id` (the only column any unique index on
  // `grind_jobs` covers), so the weaker mode is exactly as safe and does
  // not conflict with `unique_admission/query.candidate_sql`'s own `FOR KEY
  // SHARE` on a `KeepExisting` uniqueness candidate — a plain `FOR UPDATE`
  // here would otherwise make a claim spuriously contend
  // (`AdmissionContended`) with an unrelated admission reading the exact
  // same row for a reason that was never actually incompatible with this
  // claim's own write. See the "Admission and uniqueness" design section
  // for the full contention picture across claim, cancel, and quarantine.
  // The candidate lock skips rows another claim holds, so concurrent batches
  // take disjoint rows. `UPDATE ... RETURNING` has no row order of its own:
  // the outer `SELECT` restores the selection order, which is the order the
  // coordinator starts the attempts in.
  let sql =
    "WITH candidate AS (SELECT id, state AS previous_state FROM grind_jobs WHERE queue = $1 AND "
    <> eligible_state
    <> " AND cancel_requested_at IS NULL AND ("
    <> eligibility
    <> ") ORDER BY available_at, id FOR NO KEY UPDATE SKIP LOCKED LIMIT $4), claimed AS (UPDATE grind_jobs AS job SET state = 'executing', attempt_id = nextval('grind_attempts_id_seq'), attempt_epoch = job.attempt_epoch + 1, attempt_owner = $2, lease_expires_at = clock_timestamp() + ($3::double precision * interval '1 millisecond'), attempt_count = job.attempt_count + 1, delivery_count = job.delivery_count + 1 FROM candidate WHERE job.id = candidate.id RETURNING job.id, job.attempt_id, job.attempt_epoch, job.input_version, job.input::text, job.worker_id, job.worker_version, job.output_version, job.error_version, job.attempt_count, job.max_attempts, job.snooze_count, job.delivery_count, candidate.previous_state, job.correlation, job.available_at) SELECT id, attempt_id, attempt_epoch, input_version, input, worker_id, worker_version, output_version, error_version, attempt_count, max_attempts, snooze_count, delivery_count, previous_state, correlation FROM claimed ORDER BY available_at, id"
  let parameters =
    list.append(
      [
        pog.text(queue),
        pog.text(attempt_owner),
        pog.int(lease_duration_ms),
        pog.int(limit),
      ],
      list.flat_map(identities, fn(identity) {
        let #(worker_id, worker_version) = identity
        [pog.text(worker_id), pog.text(worker_version)]
      }),
    )
  let query =
    list.fold(parameters, pog.query(sql), fn(query, parameter) {
      pog.parameter(query, parameter)
    })
    |> pog.returning({
      use id <- decode.field(0, decode.int)
      use attempt_id <- decode.field(1, decode.int)
      use epoch <- decode.field(2, decode.int)
      use input_version <- decode.field(3, decode.string)
      use encoded_input <- decode.field(4, decode.string)
      use worker_id <- decode.field(5, decode.string)
      use worker_version <- decode.field(6, decode.string)
      use output_version <- decode.field(7, decode.string)
      use error_version <- decode.field(8, decode.optional(decode.string))
      use current_attempt <- decode.field(9, decode.int)
      use max_attempts <- decode.field(10, decode.int)
      use snooze_count <- decode.field(11, decode.int)
      use delivery_count <- decode.field(12, decode.int)
      use previous_state <- decode.field(13, decode.string)
      use correlation <- decode.field(14, decode.optional(decode.string))
      decode.success(Claim(
        id:,
        attempt_id:,
        epoch:,
        input_version:,
        encoded_input:,
        worker_id:,
        worker_version:,
        output_version:,
        error_version:,
        current_attempt:,
        max_attempts:,
        snooze_count:,
        delivery_count:,
        previous_state:,
        correlation:,
      ))
    })
  let reference = diagnostics.queue_ref(queue, attempt_owner)
  let measured = store.execute_measured(query, on: connection)
  case
    diagnostics.checkout(
      forwarder,
      reference,
      telemetry.ClaimCandidate,
      telemetry.MainPool,
      measured,
    )
  {
    Error(error) -> {
      diagnostics.claim_failed(
        forwarder,
        reference,
        telemetry.ClaimCandidate,
        error,
        measured.call_duration_us,
      )
      Error(postgres.QueueClaimFailed(error))
    }
    Ok(returned) ->
      Ok(
        list.map(returned.rows, fn(claim) {
          claimed_job(database, queue, workers, claim)
        }),
      )
  }
}

/// Binds one claimed row to its registered worker, or reports a row whose
/// stored codec contract differs from the registered one, without writing.
fn claimed_job(
  database: Database,
  queue: String,
  workers: Registry,
  claim: Claim,
) -> ClaimedRow {
  let forwarder = postgres.forwarder(database)
  let Claim(
    id: claimed_id,
    attempt_id:,
    epoch:,
    input_version:,
    encoded_input:,
    worker_id:,
    worker_version:,
    output_version:,
    error_version:,
    current_attempt:,
    previous_state:,
    ..,
  ) = claim
  case job.state_of_stored(previous_state) {
    Error(Nil) -> Nil
    Ok(previous_state) ->
      emit_claimed(
        forwarder,
        events.correlation(claim.id, claim.correlation),
        queue,
        claimed_id,
        worker_id,
        worker_version,
        attempt_id,
        epoch,
        current_attempt,
        previous_state,
      )
  }
  case registry.select(workers, queue, worker_id, worker_version) {
    Error(_) -> Unrunnable(postgres.QueueStorageInvariantViolated)
    Ok(registry.Selected(
      input_version: registered_input,
      output_version: registered_output,
      error_version: registered_error,
      run:,
      timeout_ms:,
      abandonment:,
      ending:,
      ..,
    )) ->
      case
        codec_contract_mismatch(
          input_version,
          registered_input,
          output_version,
          registered_output,
          error_version,
          registered_error,
        )
      {
        Some(#(kind, expected, actual)) ->
          Mismatched(Mismatch(claim:, kind:, expected:, actual:))
        None -> {
          let max_payload_bytes = postgres.max_payload_bytes(database)
          Runnable(ClaimedJob(
            claim:,
            queue:,
            run: fn(context) {
              run(input_version, encoded_input, context, max_payload_bytes)
            },
            timeout_ms:,
            abandonment:,
            ending:,
            connection: postgres.connection(database),
          ))
        }
      }
  }
}

/// Parks mismatched claimed rows as `contract_mismatch` in one statement,
/// each under its claim token (attempt id, epoch and owner) and with no
/// lease condition: the row never ran, so parking is right however late it
/// comes. A row whose token no longer holds was already taken by lease-expiry
/// recovery and is left to it.
pub fn park(
  database: Database,
  queue: String,
  attempt_owner: String,
  mismatches: List(Mismatch),
) -> Result(Nil, postgres.QueueRunError) {
  case mismatches {
    [] -> Ok(Nil)
    _ -> mark_contract_mismatches(database, queue, attempt_owner, mismatches)
  }
}

/// Why a mismatched row could not run.
fn mismatch_error(mismatch: Mismatch) -> postgres.QueueRunError {
  let Mismatch(kind:, expected:, actual:, ..) = mismatch
  case codec_kind_of_stored(kind) {
    Ok(kind) -> postgres.QueueCodecMismatch(kind:, expected:, actual:)
    Error(Nil) -> postgres.QueueStorageInvariantViolated
  }
}

/// Builds and forwards `[grind, job, claimed]` for one freshly claimed row.
/// Called only after the claim's own fenced `UPDATE ... RETURNING` already
/// returned that row — an autocommitted statement, so a returned row is
/// already the proof of commit. Never blocks the caller: see
/// `grind/telemetry`'s module documentation for the forwarder's delivery
/// semantics.
fn emit_claimed(
  fwd: Forwarder,
  correlation: correlation.Correlation,
  queue: String,
  job_id: Int,
  worker_id: String,
  worker_version: String,
  attempt_id: Int,
  epoch: Int,
  attempt: Int,
  previous_state: State,
) -> Nil {
  let _ =
    forwarder.emit(
      fwd,
      telemetry.claimed(),
      events.job_measurements(),
      telemetry.ClaimedMetadata(
        ref: telemetry.JobRef(
          job_id:,
          queue:,
          worker_id:,
          worker_version:,
          correlation:,
        ),
        attempt: telemetry.AttemptRef(attempt_id:, epoch:, attempt:),
        previous_state: convert.state(previous_state),
      ),
    )
  Nil
}

fn codec_contract_mismatch(
  stored_input: String,
  registered_input: String,
  stored_output: String,
  registered_output: String,
  stored_error: Option(String),
  registered_error: Option(String),
) -> Option(#(String, String, String)) {
  case stored_input == registered_input {
    False -> Some(#("input", stored_input, registered_input))
    True ->
      case stored_output == registered_output {
        False -> Some(#("output", stored_output, registered_output))
        True ->
          case stored_error == registered_error {
            False ->
              Some(#(
                "error",
                option_version(stored_error),
                option_version(registered_error),
              ))
            True -> None
          }
      }
  }
}

fn option_version(version: Option(String)) -> String {
  case version {
    Some(version) -> version
    None -> "none"
  }
}

fn mark_contract_mismatches(
  database: Database,
  queue: String,
  attempt_owner: String,
  mismatches: List(Mismatch),
) -> Result(Nil, postgres.QueueRunError) {
  let connection = postgres.connection(database)
  let forwarder = postgres.forwarder(database)
  let claims = list.map(mismatches, fn(mismatch) { mismatch.claim })
  let query =
    pog.query(
      "UPDATE grind_jobs AS job SET state = 'contract_mismatch', failure_description = parked.description, attempt_id = NULL, attempt_owner = NULL, lease_expires_at = NULL, attempt_count = GREATEST(job.attempt_count - 1, 0), finished_at = clock_timestamp() FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $4::text[]) AS parked(id, attempt_id, epoch, description) WHERE job.id = parked.id AND job.queue = $5 AND job.state = 'executing' AND job.attempt_id = parked.attempt_id AND job.attempt_epoch = parked.epoch AND job.attempt_owner = $6 RETURNING job.id",
    )
    |> pog.parameter(pog.array(
      pog.int,
      list.map(claims, fn(claim) { claim.id }),
    ))
    |> pog.parameter(pog.array(
      pog.int,
      list.map(claims, fn(claim) { claim.attempt_id }),
    ))
    |> pog.parameter(pog.array(
      pog.int,
      list.map(claims, fn(claim) { claim.epoch }),
    ))
    |> pog.parameter(pog.array(
      pog.text,
      list.map(mismatches, fn(mismatch) {
        "stored "
        <> mismatch.kind
        <> " codec version "
        <> mismatch.expected
        <> " does not match registered version "
        <> mismatch.actual
      }),
    ))
    |> pog.parameter(pog.text(queue))
    |> pog.parameter(pog.text(attempt_owner))
    |> pog.returning(decode.at([0], decode.int))
  case store.execute_safely(query, on: connection) {
    Error(error) -> {
      list.each(mismatches, fn(mismatch) {
        emit_parking_failed(
          forwarder,
          queue,
          attempt_owner,
          mismatch,
          diagnostics.failure_kind(error),
        )
      })
      Error(postgres.QueueAckFailed(error))
    }
    Ok(returned) -> {
      list.each(mismatches, fn(mismatch) {
        let Mismatch(claim:, kind:, expected:, actual:) = mismatch
        case
          list.contains(returned.rows, claim.id),
          codec_kind_of_stored(kind)
        {
          True, Ok(kind) ->
            emit_contract_mismatch(
              forwarder,
              events.correlation(claim.id, claim.correlation),
              queue,
              claim.id,
              claim.worker_id,
              claim.worker_version,
              claim.attempt_id,
              claim.epoch,
              claim.current_attempt,
              kind,
              expected,
              actual,
            )
          _, _ -> Nil
        }
      })
      Ok(Nil)
    }
  }
}

/// Builds and forwards `[grind, job, contract_mismatch_recorded]` for a claim released
/// because a registered worker's codec contract no longer matches what was
/// persisted at admission. Called only after this release's own fenced
/// `UPDATE ... RETURNING` already returned that row.
fn emit_contract_mismatch(
  fwd: Forwarder,
  correlation: correlation.Correlation,
  queue: String,
  job_id: Int,
  worker_id: String,
  worker_version: String,
  attempt_id: Int,
  epoch: Int,
  attempt: Int,
  kind: worker.CodecKind,
  expected_version: String,
  actual_version: String,
) -> Nil {
  let _ =
    forwarder.emit(
      fwd,
      telemetry.contract_mismatch_recorded(),
      events.job_measurements(),
      telemetry.ContractMismatchMetadata(
        ref: telemetry.JobRef(
          job_id:,
          queue:,
          worker_id:,
          worker_version:,
          correlation:,
        ),
        attempt: telemetry.AttemptRef(attempt_id:, epoch:, attempt:),
        kind: convert.codec_kind(kind),
        expected_version:,
        actual_version:,
      ),
    )
  Nil
}

/// Forwards `[grind, diagnostic, parking_failed]` for one row of a parking
/// write that returned an error.
fn emit_parking_failed(
  fwd: Forwarder,
  queue: String,
  attempt_owner: String,
  mismatch: Mismatch,
  failure: telemetry.FailureKind,
) -> Nil {
  let Mismatch(claim:, kind:, expected:, actual:) = mismatch
  case codec_kind_of_stored(kind) {
    Error(Nil) -> Nil
    Ok(kind) -> {
      let _ =
        forwarder.emit(
          fwd,
          telemetry.parking_failed(),
          events.job_measurements(),
          telemetry.ParkingFailedMetadata(
            context: telemetry.AttemptContext(
              ref: telemetry.JobRef(
                job_id: claim.id,
                queue:,
                worker_id: claim.worker_id,
                worker_version: claim.worker_version,
                correlation: events.correlation(claim.id, claim.correlation),
              ),
              attempt: telemetry.AttemptRef(
                attempt_id: claim.attempt_id,
                epoch: claim.epoch,
                attempt: claim.current_attempt,
              ),
              consumer: diagnostics.consumer_ref(attempt_owner),
            ),
            kind: convert.codec_kind(kind),
            expected_version: expected,
            actual_version: actual,
            failure:,
          ),
        )
      Nil
    }
  }
}

fn codec_kind_of_stored(kind: String) -> Result(worker.CodecKind, Nil) {
  case kind {
    "input" -> Ok(worker.InputCodec)
    "output" -> Ok(worker.OutputCodec)
    "error" -> Ok(worker.ErrorCodec)
    _ -> Error(Nil)
  }
}

fn run_acknowledgement(
  database: Database,
  queue: String,
  attempt_owner: String,
  claimed: ClaimedJob,
  execution: worker.Execution,
  expected_output_version: String,
) -> Result(Bool, postgres.QueueRunError) {
  let claim = claimed.claim
  let connection = postgres.connection(database)
  let forwarder = postgres.forwarder(database)
  let Claim(
    id:,
    attempt_id:,
    epoch:,
    worker_id:,
    worker_version:,
    current_attempt:,
    ..,
  ) = claim
  let proposal = case execution {
    worker.ExecutedSuccess(version, encoded) ->
      AckProposal(
        proposed_state: "succeeded",
        failure_cause: None,
        requested_delay_ms: None,
        output_version: Some(version),
        output: Some(encoded),
        error_version: None,
        error: None,
        failure_description: None,
      )
    worker.ExecutedBusinessFailure(version, encoded, description, cause) ->
      AckProposal(
        proposed_state: "business_failed",
        failure_cause: Some(worker.business_failure_cause_to_string(cause)),
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: version,
        error: encoded,
        failure_description: Some(description),
      )
    worker.ExecutedRetryable(version, encoded, description, delay_ms) ->
      AckProposal(
        proposed_state: "retryable",
        failure_cause: None,
        requested_delay_ms: Some(delay_ms),
        output_version: None,
        output: None,
        error_version: version,
        error: encoded,
        failure_description: Some(description),
      )
    worker.ExecutedInvalidInput(description) ->
      AckProposal(
        proposed_state: "runtime_failed",
        failure_cause: None,
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(description),
      )
    worker.ExecutedUnencodable(codec, reason) ->
      AckProposal(
        proposed_state: "runtime_failed",
        failure_cause: None,
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(worker.unencodable_description(codec, reason)),
      )
    worker.ExecutedSnoozeLimitReached(limit:, reason:) ->
      AckProposal(
        proposed_state: "business_failed",
        failure_cause: Some(worker.business_failure_cause_to_string(
          worker.SnoozeLimitReached,
        )),
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: claim.error_version,
        error: None,
        failure_description: Some(worker.snooze_limit_description(limit, reason)),
      )
    worker.ExecutedSnoozed(delay_ms, reason) ->
      AckProposal(
        proposed_state: "snoozed",
        failure_cause: None,
        requested_delay_ms: Some(delay_ms),
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(reason),
      )
    worker.ExecutedDiscarded(reason) ->
      AckProposal(
        proposed_state: "discarded",
        failure_cause: None,
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(reason),
      )
    worker.ExecutedCancelled(reason) ->
      AckProposal(
        proposed_state: "cancelled",
        failure_cause: None,
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(reason),
      )
    worker.ExecutedUncertain(reason) ->
      AckProposal(
        proposed_state: "uncertain",
        failure_cause: None,
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(reason),
      )
    worker.ExecutedAbandoned(stopped, reason) ->
      AckProposal(
        proposed_state: case stopped {
          worker.StoppedAtTimeout -> "abandoned"
          worker.StoppedByCrash -> "crashed"
        },
        failure_cause: None,
        requested_delay_ms: None,
        output_version: None,
        output: None,
        error_version: None,
        error: None,
        failure_description: Some(reason),
      )
  }
  let command_id =
    attempt_acknowledgement.acknowledgement_command_id(id, attempt_id, epoch)
  let started_at = diagnostics.monotonic_us()
  let reference = diagnostics.queue_ref(queue, attempt_owner)
  let acknowledge_in = fn(transaction, end) {
    attempt_acknowledgement.acknowledge_transaction(
      transaction,
      queue,
      attempt_owner,
      claim,
      command_id,
      proposal,
      execution,
      expected_output_version,
      end,
    )
  }
  let observe = fn(measured) {
    diagnostics.checkout(
      forwarder,
      reference,
      telemetry.Acknowledge,
      telemetry.MainPool,
      measured,
    )
  }
  let transaction_result = case ending_for(claimed, execution) {
    None ->
      store.transaction_measured(connection, acknowledge_in(_, None))
      |> observe
    Some(write) -> {
      let end = end_with(database, claim, execution, proposal, write)
      let acknowledged =
        application_write.run_linked(
          within: postgres.statement_deadline_ms(database) + 1000,
          transaction: fn(committing) {
            use transaction <- store.transaction_measured(connection)
            use Nil <- result.try(
              ending.pin_isolation(transaction)
              |> result.map_error(postgres.QueueAckFailed),
            )
            use commit <- result.map(acknowledge_in(transaction, Some(end)))
            // From here COMMIT may be sent: an acknowledgement ended after
            // this point has an unknown outcome, not a failed one.
            process.send(committing, Nil)
            commit
          },
        )
      case acknowledged {
        Ok(measured) -> observe(measured)
        Error(application_write.Cut(committing: True, ..)) ->
          Error(pog.TransactionQueryError(pog.QueryTimeout))
        Error(application_write.Cut(committing: False, died:)) ->
          Error(
            pog.TransactionRolledBack(
              postgres.QueueEndingFailed(case died {
                True -> ending.FunctionCrashed("its process died")
                False -> ending.FunctionTimedOut
              }),
            ),
          )
      }
    }
  }
  let resolved =
    attempt_acknowledgement.resolve_ack_transaction_result(
      connection,
      queue,
      attempt_owner,
      claim,
      command_id,
      proposal,
      execution,
      transaction_result,
      forwarder,
      reference,
    )
  let acknowledged = case resolved {
    Error(error) -> Error(error)
    Ok(commit) -> {
      case job.state_of_stored(commit.committed_state) {
        Error(Nil) -> Nil
        Ok(committed_state) -> {
          let confirmation = case commit.via_receipt_match {
            True -> telemetry.Reconciled
            False -> telemetry.Replied
          }
          emit_acknowledged(
            forwarder,
            events.correlation(claim.id, claim.correlation),
            queue,
            id,
            worker_id,
            worker_version,
            attempt_id,
            epoch,
            current_attempt,
            proposed_of_execution(execution),
            committed_state,
            observation_failure_cause(commit.failure_cause),
            commit.available_at_unix_ms,
            confirmation,
            command_id,
          )
        }
      }
      Ok(True)
    }
  }
  case resolved {
    Error(postgres.QueueEndingFailed(failure)) ->
      emit_ending_failed(forwarder, claim, queue, attempt_owner, failure)
    _ -> Nil
  }
  let outcome = case resolved {
    Ok(commit) ->
      case commit.via_receipt_match {
        True -> telemetry.AckReconciled
        False -> telemetry.AckReplied
      }
    Error(postgres.QueueAckUnknown(..)) -> telemetry.AckUnknown
    Error(postgres.QueueAckStale(..)) -> telemetry.AckFenceRejected
    Error(postgres.QueueAckCommandConflict) -> telemetry.AckCommandConflict
    Error(_) ->
      case transaction_result {
        Error(pog.TransactionRolledBack(_)) -> telemetry.AckRolledBack
        _ -> telemetry.AckFailed
      }
  }
  let _ =
    forwarder.emit(
      forwarder,
      telemetry.acknowledgement(),
      telemetry.AcknowledgementMeasurements(
        count: 1,
        duration_us: diagnostics.monotonic_us() - started_at,
      ),
      telemetry.AcknowledgementMetadata(
        context: diagnostic_context_from_claim(claim, queue, attempt_owner),
        command_id:,
        outcome:,
      ),
    )
  acknowledged
}

/// The worker's ending function, when acknowledging `execution` can end the
/// job without success. A retry and a snooze can: a pending cancellation
/// turns them into a cancelled job. Input that did not decode cannot be
/// handed to the function.
fn ending_for(
  claimed: ClaimedJob,
  execution: worker.Execution,
) -> Option(ending.Write) {
  case execution {
    worker.ExecutedBusinessFailure(_, _, _, _)
    | worker.ExecutedRetryable(_, _, _, _)
    | worker.ExecutedSnoozed(_, _)
    | worker.ExecutedSnoozeLimitReached(_, _)
    | worker.ExecutedDiscarded(_)
    | worker.ExecutedCancelled(_)
    | worker.ExecutedUnencodable(_, _) -> claimed.ending
    worker.ExecutedSuccess(_, _)
    | worker.ExecutedUncertain(_)
    | worker.ExecutedAbandoned(_, _)
    | worker.ExecutedInvalidInput(_) -> None
  }
}

/// Runs `write` when the job's row says that the job ended.
fn end_with(
  database: Database,
  claim: Claim,
  execution: worker.Execution,
  proposal: attempt_acknowledgement.AckProposal,
  write: ending.Write,
) -> attempt_acknowledgement.End {
  fn(transaction, committed_state, description) {
    case ended_cause(committed_state, execution) {
      None -> Ok(Nil)
      Some(cause) ->
        ending.run(
          transaction,
          postgres.installation(database),
          postgres.statement_deadline_ms(database),
          write,
          ending.Request(
            job_id: claim.id,
            input_version: claim.input_version,
            encoded_input: claim.encoded_input,
            attempt: claim.current_attempt,
            cause:,
            error_version: claim.error_version,
            encoded_error: case committed_state {
              "business_failed" -> proposal.error
              _ -> None
            },
            reason: ending_reason(execution, proposal),
            snooze_limit: case cause, execution {
              worker.EndedSnoozeLimitReached,
                worker.ExecutedSnoozeLimitReached(limit:, ..)
              -> Some(limit)
              _, _ -> None
            },
            description: option.unwrap(description, ""),
            correlation: events.correlation(claim.id, claim.correlation),
          ),
        )
    }
  }
}

/// Why the job ended, or `None` when it did not: a retry or a snooze that no
/// pending cancellation overrode.
fn ended_cause(
  committed_state: String,
  execution: worker.Execution,
) -> Option(worker.EndedCause) {
  case committed_state, execution {
    "business_failed",
      worker.ExecutedBusinessFailure(cause: worker.BudgetExhausted, ..)
    -> Some(worker.EndedBudgetExhausted)
    "business_failed",
      worker.ExecutedBusinessFailure(cause: worker.RetryDeclined, ..)
    -> Some(worker.EndedRetryDeclined)
    "business_failed", _ -> Some(worker.EndedSnoozeLimitReached)
    "runtime_failed", _ -> Some(worker.EndedResultRefused)
    "discarded", _ -> Some(worker.EndedDiscarded)
    "cancelled", _ -> Some(worker.EndedCancelled)
    _, _ -> None
  }
}

/// The attempt's own text, without the words Grind stores around it.
fn ending_reason(
  execution: worker.Execution,
  proposal: attempt_acknowledgement.AckProposal,
) -> String {
  case execution {
    worker.ExecutedSnoozeLimitReached(reason:, ..)
    | worker.ExecutedUnencodable(reason:, ..) -> reason
    _ -> option.unwrap(proposal.failure_description, "")
  }
}

/// Forwards `[grind, diagnostic, ending_failed]`. The function's own reason
/// is left out, as free text of the application.
fn emit_ending_failed(
  fwd: Forwarder,
  claim: Claim,
  queue: String,
  attempt_owner: String,
  failure: ending.Failure,
) -> Nil {
  let _ =
    forwarder.emit(
      fwd,
      telemetry.ending_failed(),
      events.job_measurements(),
      telemetry.EndingFailedMetadata(
        context: diagnostic_context_from_claim(claim, queue, attempt_owner),
        failure: case failure {
          ending.FunctionFailed(_) -> telemetry.EndingFunctionFailed
          ending.FunctionCrashed(_) -> telemetry.EndingFunctionCrashed
          ending.FunctionTimedOut -> telemetry.EndingFunctionTimedOut
          ending.TransactionEnded -> telemetry.EndingTransactionEnded
          ending.StorageFailed(_) -> telemetry.EndingStorageFailed
        },
      ),
    )
  Nil
}

/// Builds and forwards `[grind, job, acknowledged]` from a proven-committed
/// `AckCommit`. Called only from `run_acknowledgement`, strictly after
/// `transaction_safely` (and, on a lost reply, `reconcile_unknown_ack`) has
/// already returned — never from inside a transaction callback. The
/// forwarder hand-off result is ignored: an observation is a diagnostic
/// side channel, never a policy decision, and its own failure or drop must
/// never affect a job's committed outcome.
fn emit_acknowledged(
  fwd: Forwarder,
  correlation: correlation.Correlation,
  queue: String,
  job_id: Int,
  worker_id: String,
  worker_version: String,
  attempt_id: Int,
  epoch: Int,
  attempt: Int,
  proposed: telemetry.Proposed,
  committed_state: State,
  failure_cause: Option(worker.BusinessFailureCause),
  available_at_unix_ms: Option(Int),
  confirmation: telemetry.Confirmation,
  command_id: String,
) -> Nil {
  let _ =
    forwarder.emit(
      fwd,
      telemetry.acknowledged(),
      events.job_measurements(),
      telemetry.AcknowledgedMetadata(
        ref: telemetry.JobRef(
          job_id:,
          queue:,
          worker_id:,
          worker_version:,
          correlation:,
        ),
        attempt: telemetry.AttemptRef(attempt_id:, epoch:, attempt:),
        proposed:,
        committed_state: convert.state(committed_state),
        failure_cause: option.map(failure_cause, convert.terminal_cause),
        available_at_unix_ms:,
        confirmation:,
        command_id:,
      ),
    )
  Nil
}

fn proposed_of_execution(execution: worker.Execution) -> telemetry.Proposed {
  case execution {
    worker.ExecutedSuccess(_, _) -> telemetry.ProposedSuccess
    worker.ExecutedBusinessFailure(_, _, _, _) ->
      telemetry.ProposedBusinessFailure
    worker.ExecutedRetryable(_, _, _, _) -> telemetry.ProposedRetryable
    worker.ExecutedInvalidInput(_) -> telemetry.ProposedRuntimeFailed
    worker.ExecutedUnencodable(_, _) -> telemetry.ProposedRuntimeFailed
    worker.ExecutedSnoozed(_, _) -> telemetry.ProposedSnoozed
    worker.ExecutedSnoozeLimitReached(_, _) -> telemetry.ProposedBusinessFailure
    worker.ExecutedDiscarded(_) -> telemetry.ProposedDiscarded
    worker.ExecutedCancelled(_) -> telemetry.ProposedCancelled
    worker.ExecutedUncertain(_) | worker.ExecutedAbandoned(_, _) ->
      telemetry.ProposedUncertain
  }
}

fn observation_failure_cause(
  raw: Option(String),
) -> Option(worker.BusinessFailureCause) {
  case raw {
    Some(raw) ->
      option.from_result(worker.business_failure_cause_from_string(raw))
    None -> None
  }
}
