//// The durable acknowledgement transaction and receipt protocol for a claimed attempt.
//// The claim and worker execution remain in `grind/internal/attempt`.

import gleam/dynamic/decode
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import grind/internal/answer
import grind/internal/diagnostics
import grind/internal/job
import grind/internal/lease
import grind/internal/postgres
import grind/internal/store
import grind/internal/worker
import grind/telemetry
import pog
import sinal/forwarder.{type Forwarder}

pub type Claim {
  Claim(
    id: Int,
    attempt_id: Int,
    epoch: Int,
    input_version: String,
    encoded_input: String,
    worker_id: String,
    worker_version: String,
    output_version: String,
    error_version: Option(String),
    current_attempt: Int,
    max_attempts: Int,
    snooze_count: Int,
    delivery_count: Int,
    previous_state: String,
    correlation: Option(String),
  )
}

/// The job's `failure_cause` while an attempt Grind acknowledged as
/// abandoned holds it `uncertain`; a declared settlement reads the cause
/// from it. A lease-expiry hold has no acknowledgement receipt instead.
const abandoned_at_timeout = "timed_out"

const abandoned_by_crash = "handler_crashed"

/// What the acknowledgement of a proposal writes.
pub type Outcome {
  /// The job goes on, succeeds, or is held `uncertain`, as `proposed_state`
  /// says.
  GoesOn
  /// The attempt answered, and the job is about to end without success.
  Answers(answer.Answer)
  /// The worker cannot decode the input.
  InputUnreadable(reason: String)
}

pub type AckProposal {
  AckProposal(
    outcome: Outcome,
    proposed_state: String,
    failure_cause: Option(String),
    requested_delay_ms: Option(Int),
    output_version: Option(String),
    output: Option(String),
    error_version: Option(String),
    error: Option(String),
    failure_description: Option(String),
  )
}

/// The proven-committed disposition of one acknowledgement command, carried
/// from wherever it was proven (a fresh write, or a durable receipt read
/// back matching this exact command) up to `acknowledge`, which is the only
/// place that emits `[grind, job, acknowledged]` — never from inside a
/// transaction callback. `via_receipt_match: True` means this call's own
/// transaction did not write anything new; the exact same command was
/// already durably applied, so the observation's `confirmation` is
/// `Reconciled` rather than `Replied`. `available_at_unix_ms` is only ever
/// known for a fresh write (read from that write's own `RETURNING`); a
/// receipt match cannot recover it, since `grind_job_acknowledgements` does
/// not retain `available_at`.
pub type AckCommit {
  AckCommit(
    committed_state: String,
    failure_cause: Option(String),
    available_at_unix_ms: Option(Int),
    via_receipt_match: Bool,
  )
}

pub fn resolve_ack_transaction_result(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  command_id: String,
  proposal: AckProposal,
  execution: worker.Execution,
  transaction_result: Result(
    AckCommit,
    pog.TransactionError(postgres.QueueRunError),
  ),
  forwarder: Forwarder,
  reference: telemetry.QueueRef,
) -> Result(AckCommit, postgres.QueueRunError) {
  case transaction_result {
    Ok(commit) -> Ok(commit)
    Error(pog.TransactionRolledBack(error)) -> Error(error)
    Error(pog.TransactionQueryError(_)) ->
      reconcile_unknown_ack(
        connection,
        queue,
        attempt_owner,
        claim,
        command_id,
        proposal,
        execution,
        forwarder,
        reference,
      )
  }
}

fn reconcile_unknown_ack(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  command_id: String,
  proposal: AckProposal,
  execution: worker.Execution,
  forwarder: Forwarder,
  reference: telemetry.QueueRef,
) -> Result(AckCommit, postgres.QueueRunError) {
  case
    matching_acknowledgement_observed(
      connection,
      queue,
      attempt_owner,
      claim,
      command_id,
      proposal,
      Some(#(forwarder, reference)),
    )
  {
    Ok(Some(commit)) -> Ok(commit)
    // A receipt of another proposal is an answer, not an unknown outcome.
    Error(postgres.QueueAckCommandConflict) ->
      Error(postgres.QueueAckCommandConflict)
    Ok(None) | Error(_) ->
      Error(postgres.QueueAckUnknown(command_id, execution))
  }
}

/// What the fenced write left on the job's row. The receipt keeps
/// `final_state` and `failure_cause`; while the answer `waits` for its
/// worker's ending, the job itself is still `executing`.
type Written {
  Written(
    final_state: String,
    failure_cause: Option(String),
    available_at_unix_ms: Option(Int),
    waits: Bool,
  )
}

/// Commits `proposal` under the attempt's fence with its receipt. An answer of
/// a worker that `has_ending` stays stored until that ending ran; every other
/// one ends the job here.
pub fn acknowledge_transaction(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  command_id: String,
  proposal: AckProposal,
  execution: worker.Execution,
  expected_output_version: String,
  has_ending: Bool,
) -> Result(AckCommit, postgres.QueueRunError) {
  case
    matching_acknowledgement(
      connection,
      queue,
      attempt_owner,
      claim,
      command_id,
      proposal,
    )
  {
    Error(error) -> Error(error)
    Ok(Some(commit)) -> Ok(commit)
    Ok(None) -> {
      let written = case proposal.outcome {
        GoesOn ->
          go_on(
            connection,
            queue,
            attempt_owner,
            claim,
            proposal,
            expected_output_version,
          )
        Answers(answer) ->
          answer.attempt_answered(
            connection,
            fence(queue, attempt_owner, claim),
            answer,
          )
          |> result.map_error(answer_error)
          |> result.try(end_unless_waiting(connection, claim.id, has_ending, _))
        InputUnreadable(reason) ->
          answer.input_unreadable(
            connection,
            fence(queue, attempt_owner, claim),
            reason,
          )
          |> result.map_error(answer_error)
          |> result.map(option.map(_, written_answer(_, waits: False)))
      }
      let written = case written, proposal.proposed_state {
        // The write leaves a job with a pending cancellation alone, and that
        // cancellation is the answer (docs/design/design.typ, "Cancellation").
        Ok(None), "retryable" | Ok(None), "snoozed" ->
          answer.attempt_cancelled(
            connection,
            fence(queue, attempt_owner, claim),
          )
          |> result.map_error(answer_error)
          |> result.try(end_unless_waiting(connection, claim.id, has_ending, _))
        _, _ -> written
      }
      case written {
        Error(error) -> Error(error)
        Ok(Some(written)) ->
          insert_acknowledgement(
            connection,
            queue,
            attempt_owner,
            claim,
            command_id,
            proposal,
            written,
          )
        Ok(None) ->
          // A duplicate ACK can wait behind the first writer's row lock.
          // Re-read its receipt after the UPDATE observes the committed
          // state instead of misreporting that exact retry as stale.
          case
            matching_acknowledgement(
              connection,
              queue,
              attempt_owner,
              claim,
              command_id,
              proposal,
            )
          {
            Ok(Some(commit)) -> Ok(commit)
            Ok(None) ->
              current_ack_rejection(
                connection,
                queue,
                attempt_owner,
                claim,
                execution,
              )
            Error(error) -> Error(error)
          }
      }
    }
  }
}

fn fence(queue: String, attempt_owner: String, claim: Claim) -> answer.Fence {
  answer.Fence(
    job_id: claim.id,
    queue:,
    attempt_id: claim.attempt_id,
    epoch: claim.epoch,
    owner: attempt_owner,
    error_version: claim.error_version,
  )
}

fn answer_error(error: answer.Error) -> postgres.QueueRunError {
  case error {
    answer.QueryFailed(error) -> postgres.QueueAckFailed(error)
    answer.Unreadable(_) -> postgres.QueueStorageInvariantViolated
  }
}

fn written_answer(stored: answer.Stored, waits waits: Bool) -> Written {
  Written(
    final_state: job.state_to_stored(answer.final_state(stored)),
    failure_cause: answer.final_cause(stored)
      |> option.map(worker.business_failure_cause_to_string),
    available_at_unix_ms: None,
    waits:,
  )
}

/// Leaves a stored answer to the worker's ending when it has one, and ends the
/// job with it otherwise.
fn end_unless_waiting(
  connection: pog.Connection,
  job_id: Int,
  has_ending: Bool,
  stored: Option(answer.Stored),
) -> Result(Option(Written), postgres.QueueRunError) {
  case stored, has_ending {
    None, _ -> Ok(None)
    Some(stored), True -> Ok(Some(written_answer(stored, waits: True)))
    Some(stored), False ->
      answer.finish(connection, job_id, stored)
      |> result.replace(Some(written_answer(stored, waits: False)))
      |> result.map_error(answer_error)
  }
}

/// Writes an outcome that does not end the job without success. `None` means
/// that the attempt's fence did not hold, or that a retry or a snooze found a
/// cancellation pending.
fn go_on(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  proposal: AckProposal,
  expected_output_version: String,
) -> Result(Option(Written), postgres.QueueRunError) {
  let Claim(id:, attempt_id:, epoch:, error_version:, ..) = claim
  let AckProposal(
    proposed_state:,
    requested_delay_ms:,
    output:,
    error:,
    failure_description:,
    ..,
  ) = proposal
  // `output_version` and `error_version` hold the contract versions the job
  // was admitted under. The claim and `bind_handle` compare them with the
  // registered worker, so no acknowledgement writes them: a write stores or
  // clears only the `output` and `error` payloads.
  // A handler that returned its output ran to its end, so its success commits
  // and a pending cancellation lapses (ADR-0024).
  let #(sql, parameters) = case proposed_state {
    "succeeded" -> #(
      "UPDATE grind_jobs SET state = 'succeeded', output = $1::jsonb, error = NULL, failure_description = NULL, failure_cause = NULL, attempt_owner = NULL, lease_expires_at = NULL, cancel_requested_at = NULL, finished_at = clock_timestamp() WHERE id = $2 AND queue = $3 AND state = 'executing' AND attempt_id = $4 AND attempt_epoch = $5 AND attempt_owner = $6 AND output_version = $7 AND "
        <> lease.live_lease_predicate("clock_timestamp()")
        <> " RETURNING state, (extract(epoch FROM available_at) * 1000)::bigint",
      [
        pog.nullable(pog.text, output),
        pog.int(id),
        pog.text(queue),
        pog.int(attempt_id),
        pog.int(epoch),
        pog.text(attempt_owner),
        pog.text(expected_output_version),
      ],
    )
    "retryable" -> #(
      "UPDATE grind_jobs SET state = 'retryable', available_at = clock_timestamp() + ($1::double precision * interval '1 millisecond'), output = NULL, error = $2::jsonb, failure_description = $3, failure_cause = NULL, attempt_owner = NULL, lease_expires_at = NULL, finished_at = NULL WHERE id = $4 AND queue = $5 AND state = 'executing' AND attempt_id = $6 AND attempt_epoch = $7 AND attempt_owner = $8 AND error_version IS NOT DISTINCT FROM $9 AND attempt_count < max_attempts AND cancel_requested_at IS NULL AND "
        <> lease.live_lease_predicate("clock_timestamp()")
        <> " RETURNING state, (extract(epoch FROM available_at) * 1000)::bigint",
      [
        pog.nullable(pog.int, requested_delay_ms),
        pog.nullable(pog.text, error),
        pog.nullable(pog.text, failure_description),
        pog.int(id),
        pog.text(queue),
        pog.int(attempt_id),
        pog.int(epoch),
        pog.text(attempt_owner),
        pog.nullable(pog.text, error_version),
      ],
    )
    "snoozed" -> #(
      "UPDATE grind_jobs SET state = 'scheduled', available_at = clock_timestamp() + ($1::double precision * interval '1 millisecond'), snooze_count = snooze_count + 1, attempt_count = GREATEST(attempt_count - 1, 0), output = NULL, error = NULL, failure_description = $2, failure_cause = NULL, attempt_owner = NULL, lease_expires_at = NULL, finished_at = NULL WHERE id = $3 AND queue = $4 AND state = 'executing' AND attempt_id = $5 AND attempt_epoch = $6 AND attempt_owner = $7 AND cancel_requested_at IS NULL AND "
        <> lease.live_lease_predicate("clock_timestamp()")
        <> " RETURNING state, (extract(epoch FROM available_at) * 1000)::bigint",
      [
        pog.nullable(pog.int, requested_delay_ms),
        pog.nullable(pog.text, failure_description),
        pog.int(id),
        pog.text(queue),
        pog.int(attempt_id),
        pog.int(epoch),
        pog.text(attempt_owner),
      ],
    )
    "uncertain" -> #(
      "UPDATE grind_jobs SET state = 'uncertain', failure_description = $1, uncertain_at = clock_timestamp(), finished_at = NULL WHERE id = $2 AND queue = $3 AND state = 'executing' AND attempt_id = $4 AND attempt_epoch = $5 AND attempt_owner = $6 AND "
        <> lease.live_lease_predicate("clock_timestamp()")
        <> " RETURNING state, (extract(epoch FROM available_at) * 1000)::bigint",
      [
        pog.nullable(pog.text, failure_description),
        pog.int(id),
        pog.text(queue),
        pog.int(attempt_id),
        pog.int(epoch),
        pog.text(attempt_owner),
      ],
    )
    // Grind's own timeout stop, or a handler crash, under
    // `HoldUncertain`: committed exactly as an uncertain proposal, plus
    // the settlement mark naming this attempt and the job's
    // `failure_cause` naming how it was abandoned (docs/design/design.typ,
    // "Declared settlement of abandoned jobs").
    "abandoned" | "crashed" -> #(
      "UPDATE grind_jobs SET state = 'uncertain', failure_description = $1, failure_cause = $7, uncertain_at = clock_timestamp(), finished_at = NULL, settle_attempt_id = attempt_id, settle_at = clock_timestamp(), settle_tries = 0 WHERE id = $2 AND queue = $3 AND state = 'executing' AND attempt_id = $4 AND attempt_epoch = $5 AND attempt_owner = $6 AND "
        <> lease.live_lease_predicate("clock_timestamp()")
        <> " RETURNING state, (extract(epoch FROM available_at) * 1000)::bigint",
      [
        pog.nullable(pog.text, failure_description),
        pog.int(id),
        pog.text(queue),
        pog.int(attempt_id),
        pog.int(epoch),
        pog.text(attempt_owner),
        pog.text(case proposed_state {
          "crashed" -> abandoned_by_crash
          _ -> abandoned_at_timeout
        }),
      ],
    )
    _ -> #("SELECT '', 0 WHERE FALSE", [])
  }
  let query =
    list.fold(parameters, pog.query(sql), pog.parameter)
    |> pog.returning({
      use committed_state <- decode.field(0, decode.string)
      use available_at_ms <- decode.field(1, decode.int)
      decode.success(Written(
        final_state: committed_state,
        failure_cause: None,
        available_at_unix_ms: available_at_for_observation(
          committed_state,
          available_at_ms,
        ),
        waits: False,
      ))
    })
  case store.execute_safely(query, on: connection) {
    Error(error) -> Error(postgres.QueueAckFailed(error))
    Ok(pog.Returned(rows: [], ..)) -> Ok(None)
    Ok(pog.Returned(rows: [written], ..)) -> Ok(Some(written))
    Ok(_) -> Error(postgres.QueueStorageInvariantViolated)
  }
}

/// `available_at` says when the job runs again only after a retry or a snooze.
/// The column holds a value for every other outcome too, which means nothing
/// there.
fn available_at_for_observation(
  committed_state: String,
  available_at_ms: Int,
) -> Option(Int) {
  case committed_state {
    "retryable" | "scheduled" -> Some(available_at_ms)
    _ -> None
  }
}

fn current_ack_rejection(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  execution: worker.Execution,
) -> Result(AckCommit, postgres.QueueRunError) {
  let Claim(id:, attempt_id:, epoch:, ..) = claim
  let query =
    pog.query(
      "SELECT state, attempt_id, attempt_epoch, attempt_owner, "
      <> "COALESCE("
      <> lease.live_lease_predicate("clock_timestamp()")
      <> ", FALSE) FROM grind_jobs WHERE id = $1 AND queue = $2",
    )
    |> pog.parameter(pog.int(id))
    |> pog.parameter(pog.text(queue))
    |> pog.returning({
      use state <- decode.field(0, decode.string)
      use current_attempt <- decode.field(1, decode.optional(decode.int))
      use current_epoch <- decode.field(2, decode.optional(decode.int))
      use current_owner <- decode.field(3, decode.optional(decode.string))
      use lease_live <- decode.field(4, decode.bool)
      decode.success(#(
        state,
        current_attempt,
        current_epoch,
        current_owner,
        lease_live,
      ))
    })
  case store.execute_safely(query, on: connection) {
    Error(error) -> Error(postgres.QueueAckFailed(error))
    Ok(returned) ->
      case returned.rows {
        [] ->
          Error(postgres.QueueAckStale(execution, postgres.AckRecordMissing))
        [#(state, current_attempt, current_epoch, current_owner, lease_live)] ->
          case state {
            "executing" ->
              case
                current_attempt == Some(attempt_id)
                && current_epoch == Some(epoch)
                && current_owner == Some(attempt_owner)
              {
                False ->
                  Error(postgres.QueueAckStale(
                    execution,
                    postgres.AckOwnershipChanged(
                      attempt_id: current_attempt,
                      epoch: current_epoch,
                      owner: current_owner,
                    ),
                  ))
                True ->
                  case lease_live {
                    False ->
                      Error(postgres.QueueAckStale(
                        execution,
                        postgres.AckLeaseExpired(
                          attempt_id,
                          epoch,
                          attempt_owner,
                        ),
                      ))
                    True ->
                      Error(postgres.QueueAckStale(
                        execution,
                        postgres.AckRecordChanged,
                      ))
                  }
              }
            _ ->
              case job.state_of_stored(state) {
                Ok(decoded_state) ->
                  Error(postgres.QueueAckStale(
                    execution,
                    postgres.AckStateChanged(decoded_state),
                  ))
                Error(Nil) -> Error(postgres.QueueStorageInvariantViolated)
              }
          }
        _ -> Error(postgres.QueueStorageInvariantViolated)
      }
  }
}

/// The stable acknowledgement command ID for one attempt fence. Exposed only
/// so tests can construct the same ID an internal reconciliation path would,
/// without re-encoding this format themselves.
pub fn acknowledgement_command_id(
  job_id: Int,
  attempt_id: Int,
  epoch: Int,
) -> String {
  "grind-ack:"
  <> int.to_string(job_id)
  <> ":"
  <> int.to_string(attempt_id)
  <> ":"
  <> int.to_string(epoch)
}

/// The fixed-order envelope deliberately hashes PostgreSQL's JSONB rendering,
/// not a cross-runtime canonical JSON representation. Presence flags keep SQL
/// NULL distinct from JSON null. Large numeric textual variants may conflict.
fn acknowledgement_fingerprint_sql(first_parameter: Int) -> String {
  let proposed_state = sql_parameter(first_parameter, "text")
  let output_version = sql_parameter(first_parameter + 1, "text")
  let output = sql_parameter(first_parameter + 2, "text")
  let error_version = sql_parameter(first_parameter + 3, "text")
  let error = sql_parameter(first_parameter + 4, "text")
  let reason = sql_parameter(first_parameter + 5, "text")
  let delay = sql_parameter(first_parameter + 6, "bigint")
  let cause = sql_parameter(first_parameter + 7, "text")
  "sha256(convert_to(jsonb_build_array('grind-ack-proposal-v1', "
  <> proposed_state
  <> ", "
  <> output_version
  <> " IS NOT NULL, "
  <> output_version
  <> ", "
  <> output
  <> " IS NOT NULL, CASE WHEN "
  <> output
  <> " IS NULL THEN NULL::jsonb ELSE "
  <> output
  <> "::jsonb END, "
  <> error_version
  <> " IS NOT NULL, "
  <> error_version
  <> ", "
  <> error
  <> " IS NOT NULL, CASE WHEN "
  <> error
  <> " IS NULL THEN NULL::jsonb ELSE "
  <> error
  <> "::jsonb END, "
  <> reason
  <> " IS NOT NULL, "
  <> reason
  <> ", "
  <> delay
  <> " IS NOT NULL, "
  <> delay
  <> ", "
  <> cause
  <> " IS NOT NULL, "
  <> cause
  <> ")::text, 'UTF8'))"
}

fn sql_parameter(index: Int, cast: String) -> String {
  "$" <> int.to_string(index) <> "::" <> cast
}

/// The commit that the receipt of `command_id` proves, read from the receipt
/// rather than from this call's own proposal. `Ok(None)` means no receipt
/// yet, and a receipt of another proposal is `QueueAckCommandConflict`.
fn matching_acknowledgement(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  command_id: String,
  proposal: AckProposal,
) -> Result(Option(AckCommit), postgres.QueueRunError) {
  matching_acknowledgement_observed(
    connection,
    queue,
    attempt_owner,
    claim,
    command_id,
    proposal,
    None,
  )
}

fn matching_acknowledgement_observed(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  command_id: String,
  proposal: AckProposal,
  observer: Option(#(Forwarder, telemetry.QueueRef)),
) -> Result(Option(AckCommit), postgres.QueueRunError) {
  let Claim(id:, attempt_id:, epoch:, worker_id:, worker_version:, ..) = claim
  let AckProposal(
    proposed_state:,
    failure_cause:,
    requested_delay_ms:,
    output_version:,
    output:,
    error_version:,
    error:,
    failure_description:,
    ..,
  ) = proposal
  let query =
    pog.query(
      "SELECT receipt.command_id = $1 AND receipt.queue = $2 AND receipt.job_id = $3 AND receipt.worker_id = $4 AND receipt.worker_version = $5 AND receipt.attempt_id = $6 AND receipt.attempt_epoch = $7 AND receipt.attempt_owner = $8 AND receipt.proposal_sha256 = "
      <> acknowledgement_fingerprint_sql(9)
      <> ", "
      <> answer.receipt_state
      <> " FROM "
      <> answer.receipts
      <> " WHERE receipt.command_id = $1",
    )
    |> pog.parameter(pog.text(command_id))
    |> pog.parameter(pog.text(queue))
    |> pog.parameter(pog.int(id))
    |> pog.parameter(pog.text(worker_id))
    |> pog.parameter(pog.text(worker_version))
    |> pog.parameter(pog.int(attempt_id))
    |> pog.parameter(pog.int(epoch))
    |> pog.parameter(pog.text(attempt_owner))
    |> pog.parameter(pog.text(proposed_state))
    |> pog.parameter(pog.nullable(pog.text, output_version))
    |> pog.parameter(pog.nullable(pog.text, output))
    |> pog.parameter(pog.nullable(pog.text, error_version))
    |> pog.parameter(pog.nullable(pog.text, error))
    |> pog.parameter(pog.nullable(pog.text, failure_description))
    |> pog.parameter(pog.nullable(pog.int, requested_delay_ms))
    |> pog.parameter(pog.nullable(pog.text, failure_cause))
    |> pog.returning({
      use matches <- decode.field(0, decode.bool)
      use committed_state <- decode.field(1, decode.string)
      use committed_failure_cause <- decode.field(
        2,
        decode.optional(decode.string),
      )
      decode.success(#(matches, committed_state, committed_failure_cause))
    })
  let queried = case observer {
    None -> store.execute_safely(query, on: connection)
    Some(#(forwarder, reference)) ->
      diagnostics.checkout(
        forwarder,
        reference,
        telemetry.ReconcileAcknowledgement,
        telemetry.MainPool,
        store.execute_measured(query, on: connection),
      )
  }
  case queried {
    Error(error) -> Error(postgres.QueueAckFailed(error))
    Ok(returned) ->
      case returned.rows {
        [] -> Ok(None)
        [#(True, committed_state, failure_cause)] ->
          Ok(
            Some(AckCommit(
              committed_state:,
              failure_cause:,
              available_at_unix_ms: None,
              via_receipt_match: True,
            )),
          )
        [#(False, _, _)] -> Error(postgres.QueueAckCommandConflict)
        _ -> Error(postgres.QueueStorageInvariantViolated)
      }
  }
}

fn insert_acknowledgement(
  connection: pog.Connection,
  queue: String,
  attempt_owner: String,
  claim: Claim,
  command_id: String,
  proposal: AckProposal,
  written: Written,
) -> Result(AckCommit, postgres.QueueRunError) {
  let Claim(id:, attempt_id:, epoch:, worker_id:, worker_version:, ..) = claim
  let AckProposal(
    proposed_state:,
    failure_cause:,
    requested_delay_ms:,
    output_version:,
    output:,
    error_version:,
    error:,
    failure_description:,
    ..,
  ) = proposal
  let query =
    pog.query(
      "INSERT INTO grind_job_acknowledgements (command_id, queue, job_id, worker_id, worker_version, attempt_id, attempt_epoch, attempt_owner, committed_state, failure_cause, proposal_sha256) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $17, $18, "
      <> acknowledgement_fingerprint_sql(9)
      <> ") RETURNING command_id",
    )
    |> pog.parameter(pog.text(command_id))
    |> pog.parameter(pog.text(queue))
    |> pog.parameter(pog.int(id))
    |> pog.parameter(pog.text(worker_id))
    |> pog.parameter(pog.text(worker_version))
    |> pog.parameter(pog.int(attempt_id))
    |> pog.parameter(pog.int(epoch))
    |> pog.parameter(pog.text(attempt_owner))
    |> pog.parameter(pog.text(proposed_state))
    |> pog.parameter(pog.nullable(pog.text, output_version))
    |> pog.parameter(pog.nullable(pog.text, output))
    |> pog.parameter(pog.nullable(pog.text, error_version))
    |> pog.parameter(pog.nullable(pog.text, error))
    |> pog.parameter(pog.nullable(pog.text, failure_description))
    |> pog.parameter(pog.nullable(pog.int, requested_delay_ms))
    |> pog.parameter(pog.nullable(pog.text, failure_cause))
    |> pog.parameter(pog.text(written.final_state))
    |> pog.parameter(pog.nullable(pog.text, written.failure_cause))
    |> pog.returning({
      use inserted_command_id <- decode.field(0, decode.string)
      decode.success(inserted_command_id)
    })
  case store.execute_safely(query, on: connection) {
    Error(error) -> Error(postgres.QueueAckFailed(error))
    Ok(returned) ->
      case returned.rows {
        [_] -> {
          // The receipt keeps the state the job ends in. Until the ending
          // ran, the job is `executing`, and that is what is announced.
          let #(committed_state, failure_cause) = case written.waits {
            True -> #("executing", None)
            False -> #(written.final_state, written.failure_cause)
          }
          Ok(AckCommit(
            committed_state:,
            failure_cause:,
            available_at_unix_ms: written.available_at_unix_ms,
            via_receipt_match: False,
          ))
        }
        _ -> Error(postgres.QueueStorageInvariantViolated)
      }
  }
}
