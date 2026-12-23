//// Audited resolution of uncertain jobs. The receipt check, row lock,
//// fenced write, and commit result stay in one transaction protocol.

import gleam/dynamic/decode
import gleam/option.{type Option, None, Some}
import gleam/result
import grind/internal/answer
import grind/internal/convert
import grind/internal/events
import grind/internal/job.{type JobHandle, type State, Queued, Scheduled}
import grind/internal/postgres/resolution_queries.{
  type ResolutionCommand, ResolutionCommand,
} as postgres_resolution_queries
import grind/internal/postgres/resolution_transaction
import grind/internal/store
import grind/internal/worker
import grind/telemetry
import pog
import sinal/correlation.{type Correlation}
import sinal/forwarder.{type Forwarder}

pub type Decision(output, error) {
  ConfirmSuccess(output)
  ConfirmBusinessFailure(error)
  /// A business failure with no stored error, as a handler's `Failed` on a
  /// worker without an error codec commits. Only a declared settlement
  /// proposes it; operator resolution keeps requiring an error codec.
  ConfirmUnrecordedFailure
  AuthorizeReplay
}

pub type Request(output, error) {
  Request(
    resolution_id: String,
    resolved_by: String,
    details: String,
    decision: Decision(output, error),
  )
}

pub type ResolutionResult {
  ResolutionApplied(State)
  ResolutionAlreadyApplied(State)
}

pub type ResolutionError {
  ReconciliationQueryFailed(pog.QueryError)
  ReconciliationNotRequired
  ResolutionCommandConflict
  ResolutionRouteMismatch
  ResolutionWorkerContractMismatch
  ResolutionCodecMismatch
  ResolutionRequiresErrorCodec
  ResolutionInvalidValue(reason: String)
  ResolutionCancellationPending
  ResolutionAttemptMetadataMissing
  ResolutionWriteRejected
  ResolutionCommitUnknown(resolution_id: String)
  ResolutionNotInTransaction
  ResolutionIsolationUnsupported(String)
  ResolutionFromAnotherDatabase
}

pub fn resolve_uncertain(
  connection: pog.Connection,
  fwd: Forwarder,
  handle: JobHandle(input, output, error),
  request: Request(output, error),
) -> Result(ResolutionResult, ResolutionError) {
  use command <- result.try(prepare(handle, request))
  case
    store.transaction_safely(connection, fn(transaction) {
      reconcile_transaction(transaction, command, False)
    })
  {
    Ok(result) -> {
      let #(committed_state, confirmation) = case result {
        ResolutionApplied(state) -> #(state, telemetry.Replied)
        ResolutionAlreadyApplied(state) -> #(state, telemetry.Reconciled)
      }
      emit_resolved(
        fwd,
        events.read_correlation(connection, command.id),
        command,
        committed_state,
        confirmation,
      )
      Ok(result)
    }
    Error(pog.TransactionQueryError(_)) ->
      Error(ResolutionCommitUnknown(command.resolution_id))
    Error(pog.TransactionRolledBack(error)) -> Error(error)
  }
}

/// Builds and forwards `[grind, job, resolved]` for a committed resolution.
/// Call it only after the transaction returned, never from inside its
/// callback. `Replied` means this call's own commit, `Reconciled` a commit of
/// the same `resolution_id` that a receipt proves.
pub fn emit_resolved(
  fwd: Forwarder,
  correlation: Correlation,
  command: ResolutionCommand,
  committed_state: State,
  confirmation: telemetry.Confirmation,
) -> Nil {
  case resolution_decision_of_stored(command.decision) {
    Error(Nil) -> Nil
    Ok(decision) -> {
      let _ =
        forwarder.emit(
          fwd,
          telemetry.resolved(),
          events.job_measurements(),
          telemetry.ResolvedMetadata(
            ref: telemetry.JobRef(
              job_id: command.id,
              queue: command.queue,
              worker_id: command.worker_id,
              worker_version: command.worker_version,
              correlation:,
            ),
            decision:,
            committed_state: convert.state(committed_state),
            resolution_id: command.resolution_id,
            resolved_by: command.resolved_by,
            confirmation:,
          ),
        )
      Nil
    }
  }
}

fn resolution_decision_of_stored(
  decision: String,
) -> Result(telemetry.ResolutionDecision, Nil) {
  case decision {
    "confirm_success" -> Ok(telemetry.DecisionConfirmSuccess)
    "confirm_business_failure" -> Ok(telemetry.DecisionConfirmBusinessFailure)
    "authorize_replay" -> Ok(telemetry.DecisionAuthorizeReplay)
    _ -> Error(Nil)
  }
}

/// Applies `command` inside a transaction Grind owns and has already scoped
/// to its schema, for a declared settlement. Only a fresh application
/// counts: a receipt already applied under the same identity is
/// `ReconciliationNotRequired`, so the caller rolls its own writes back
/// rather than committing them a second time. A confirmed failure of a worker
/// that `has_ending` stays stored for the settler, and the job `Executing`.
pub fn apply_fresh_in(
  transaction: pog.Connection,
  command: ResolutionCommand,
  has_ending: Bool,
) -> Result(State, ResolutionError) {
  case reconcile_transaction(transaction, command, has_ending) {
    Ok(ResolutionApplied(state)) -> Ok(state)
    Ok(ResolutionAlreadyApplied(_)) -> Error(ReconciliationNotRequired)
    Error(error) -> Error(error)
  }
}

fn reconcile_transaction(
  connection: pog.Connection,
  command: ResolutionCommand,
  has_ending: Bool,
) -> Result(ResolutionResult, ResolutionError) {
  case resolution_receipt_outcome(connection, command) {
    Error(error) -> Error(error)
    Ok(Some(result)) -> Ok(result)
    Ok(None) -> apply_uncertain_resolution(connection, command, has_ending)
  }
}

/// Looks up an existing resolution receipt for `command`'s `resolution_id`
/// and, if one exists, checks it matches this exact command. `Ok(None)`
/// means no receipt exists yet — the caller decides what to do (apply a
/// fresh resolution, or — the second, post-lock call site in
/// `apply_uncertain_resolution` below — report that reconciliation is
/// genuinely not required). Shared by two call sites deliberately: this is
/// the exact "re-read the receipt instead of misreporting a concurrent
/// retry as stale" pattern the acknowledgement path already uses
/// (`acknowledge_transaction`'s re-read of `matching_acknowledgement` after
/// a 0-row fenced `UPDATE`), applied here to `resolve_uncertain`'s
/// analogous race of concurrent audited resolution.
fn resolution_receipt_outcome(
  connection: pog.Connection,
  command: ResolutionCommand,
) -> Result(Option(ResolutionResult), ResolutionError) {
  let ResolutionCommand(
    id:,
    queue:,
    worker_id:,
    worker_version:,
    resolution_id:,
    resolved_by:,
    details:,
    decision:,
    target_state:,
    output_version:,
    encoded_output:,
    error_version:,
    encoded_error:,
    ..,
  ) = command
  let #(payload_version, payload) = case decision {
    "confirm_success" -> #(Some(output_version), encoded_output)
    "confirm_business_failure" -> #(error_version, encoded_error)
    _ -> #(None, None)
  }
  case find_resolution(connection, resolution_id, payload) {
    Error(error) -> Error(error)
    Ok(None) -> Ok(None)
    Ok(Some(#(
      job_id,
      old_queue,
      stored_worker_id,
      stored_worker_version,
      old_decision,
      old_resolver,
      old_details,
      old_target_state,
      old_payload_version,
      payload_match,
    ))) ->
      case
        job_id == id
        && old_queue == queue
        && stored_worker_id == Some(worker_id)
        && stored_worker_version == Some(worker_version)
        && old_decision == decision
        && old_resolver == resolved_by
        && old_details == details
        && old_target_state == target_state
        && old_payload_version == payload_version
        && payload_match == "same"
      {
        False -> Error(ResolutionCommandConflict)
        True ->
          resolution_state(old_target_state)
          |> result.map(fn(state) { Some(ResolutionAlreadyApplied(state)) })
      }
  }
}

fn find_resolution(
  connection: pog.Connection,
  resolution_id: String,
  payload: Option(String),
) -> Result(
  Option(
    #(
      Int,
      String,
      Option(String),
      Option(String),
      String,
      String,
      String,
      String,
      Option(String),
      String,
    ),
  ),
  ResolutionError,
) {
  let query =
    postgres_resolution_queries.find_resolution_query(resolution_id, payload)
  case store.execute_safely(query, on: connection) {
    Error(error) -> Error(ReconciliationQueryFailed(error))
    Ok(returned) ->
      case returned.rows {
        [] -> Ok(None)
        [resolution] -> Ok(Some(resolution))
        _ -> Error(ResolutionCommandConflict)
      }
  }
}

fn resolution_state(state: String) -> Result(State, ResolutionError) {
  case state {
    "queued" -> Ok(Queued)
    "scheduled" -> Ok(Scheduled)
    "executing" -> Ok(job.Executing)
    "succeeded" -> Ok(job.Succeeded)
    "business_failed" -> Ok(job.BusinessFailed)
    "runtime_failed" -> Ok(job.RuntimeFailed)
    "contract_mismatch" -> Ok(job.ContractMismatch)
    "uncertain" -> Ok(job.Uncertain)
    "discarded" -> Ok(job.Discarded)
    "cancelled" -> Ok(job.Cancelled)
    _ -> Error(ReconciliationNotRequired)
  }
}

fn apply_uncertain_resolution(
  connection: pog.Connection,
  command: ResolutionCommand,
  has_ending: Bool,
) -> Result(ResolutionResult, ResolutionError) {
  let ResolutionCommand(
    id:,
    queue:,
    worker_id:,
    worker_version:,
    expected_output_version:,
    expected_error_version:,
    decision:,
    ..,
  ) = command
  // `FOR NO KEY UPDATE`, not `FOR UPDATE`: this row lock's own later
  // `UPDATE grind_jobs` (in `write_resolution`, below) never touches a key
  // column (`id`, `worker_id`, `worker_version`, `unique_key_contract`,
  // `unique_key_sha256` — the columns any unique index on `grind_jobs`
  // covers, all of which stay in that `UPDATE`'s `WHERE`, never its `SET`),
  // so the weaker mode is exactly as safe and does not conflict with
  // `unique_admission_query.candidate_sql`'s own `FOR KEY SHARE` on a
  // `KeepExisting` uniqueness candidate — a plain `FOR UPDATE` here would
  // otherwise make an audited resolution spuriously contend
  // (`AdmissionContended`) with an unrelated admission reading the exact
  // same row for a reason that was never actually incompatible with this
  // resolution's own write. See the "Admission and uniqueness" design section
  // for the full contention picture across claim, cancel, quarantine, and
  // resolution.
  let select = postgres_resolution_queries.lock_uncertain_query(id)
  use stored <- result.try(case store.execute_safely(select, on: connection) {
    Error(error) -> Error(ReconciliationQueryFailed(error))
    Ok(returned) ->
      case returned.rows {
        [stored] -> Ok(stored)
        _ -> Error(ReconciliationNotRequired)
      }
  })
  let #(
    stored_queue,
    stored_worker,
    stored_worker_version,
    stored_state,
    attempt_id,
    attempt_epoch,
    attempt_owner,
    lease_expires_at,
    stored_output_version,
    stored_error_version,
    cancel_requested,
  ) = stored
  let codec_matches = case decision {
    "authorize_replay" -> True
    "confirm_success" -> stored_output_version == expected_output_version
    "confirm_business_failure" ->
      stored_output_version == expected_output_version
      && stored_error_version == expected_error_version
    _ -> False
  }
  case stored_queue == queue {
    False -> Error(ResolutionRouteMismatch)
    True ->
      case
        stored_worker == worker_id && stored_worker_version == worker_version
      {
        False -> Error(ResolutionWorkerContractMismatch)
        True ->
          case stored_state == "uncertain" {
            // The row is no longer `uncertain` — either genuinely no
            // reconciliation is needed, or (the race this re-check exists
            // for) a concurrent call for this exact command won and already
            // committed while this call waited on the row lock just above.
            // Re-reading the receipt here, rather than assuming the former,
            // is the same "re-read instead of misreporting a concurrent
            // retry as stale" pattern `acknowledge_transaction` already
            // uses.
            False ->
              case resolution_receipt_outcome(connection, command) {
                Error(error) -> Error(error)
                Ok(Some(result)) -> Ok(result)
                Ok(None) -> Error(ReconciliationNotRequired)
              }
            True ->
              case codec_matches {
                False -> Error(ResolutionCodecMismatch)
                True ->
                  case decision == "authorize_replay" && cancel_requested {
                    True -> Error(ResolutionCancellationPending)
                    False ->
                      case attempt_id, attempt_owner, lease_expires_at {
                        Some(attempt_id), Some(attempt_owner), Some(_) ->
                          write_resolution(
                            connection,
                            command,
                            attempt_id,
                            attempt_epoch,
                            attempt_owner,
                            has_ending,
                          )
                        _, _, _ -> Error(ResolutionAttemptMetadataMissing)
                      }
                  }
              }
          }
      }
  }
}

fn write_resolution(
  connection: pog.Connection,
  command: ResolutionCommand,
  attempt_id: Int,
  attempt_epoch: Int,
  attempt_owner: String,
  has_ending: Bool,
) -> Result(ResolutionResult, ResolutionError) {
  let insert =
    postgres_resolution_queries.insert_resolution_query(
      command,
      attempt_id,
      attempt_epoch,
      attempt_owner,
    )
  use _ <- result.try(case store.execute_safely(insert, on: connection) {
    Error(error) -> Error(ReconciliationQueryFailed(error))
    Ok(returned) ->
      case returned.rows {
        [_] -> Ok(Nil)
        _ -> Error(ResolutionWriteRejected)
      }
  })
  case command.decision {
    "confirm_business_failure" -> {
      use stored <- result.try(
        answer.settled(
          connection,
          command.id,
          attempt_id,
          command.encoded_error,
          option.unwrap(command.failure_description, ""),
        )
        |> result.map_error(answer_error),
      )
      case stored, has_ending {
        None, _ -> Error(ResolutionWriteRejected)
        Some(_), True -> Ok(ResolutionApplied(job.Executing))
        Some(stored), False ->
          finish(connection, command.id, stored)
          |> result.map(ResolutionApplied)
      }
    }
    _ ->
      write_success_or_replay(
        connection,
        command,
        attempt_id,
        attempt_epoch,
        attempt_owner,
      )
  }
}

fn finish(
  connection: pog.Connection,
  job_id: Int,
  stored: answer.Stored,
) -> Result(State, ResolutionError) {
  case answer.finish(connection, job_id, stored) {
    Ok(True) -> Ok(answer.final_state(stored))
    Ok(False) -> Error(ResolutionWriteRejected)
    Error(error) -> Error(answer_error(error))
  }
}

fn answer_error(error: answer.Error) -> ResolutionError {
  ReconciliationQueryFailed(case error {
    answer.QueryFailed(error) -> error
    answer.Unreadable(reason) ->
      pog.UnexpectedResultType([
        decode.DecodeError(
          expected: "an answer that this version of Grind knows",
          found: reason,
          path: ["failure_cause"],
        ),
      ])
  })
}

fn write_success_or_replay(
  connection: pog.Connection,
  command: ResolutionCommand,
  attempt_id: Int,
  attempt_epoch: Int,
  attempt_owner: String,
) -> Result(ResolutionResult, ResolutionError) {
  let update =
    postgres_resolution_queries.update_resolution_query(
      command,
      attempt_id,
      attempt_epoch,
      attempt_owner,
    )
  use state <- result.try(case store.execute_safely(update, on: connection) {
    Error(error) -> Error(ReconciliationQueryFailed(error))
    Ok(returned) ->
      case returned.rows {
        [state] -> Ok(state)
        _ -> Error(ResolutionWriteRejected)
      }
  })
  case resolution_state(state) {
    Error(error) -> Error(error)
    Ok(state) -> Ok(ResolutionApplied(state))
  }
}

/// Validates and encodes a resolution request before any storage call. A
/// control character in the resolution id or resolver, a NUL in the
/// details, or a rejected or unstorable value returns
/// `ResolutionInvalidValue`, so a borrowed resolution leaves the caller's
/// transaction usable.
pub fn prepare(
  handle: JobHandle(input, output, error),
  request: Request(output, error),
) -> Result(ResolutionCommand, ResolutionError) {
  let Request(resolution_id:, resolved_by:, details:, decision:) = request
  use Nil <- result.try(
    {
      use Nil <- result.try(worker.identifier_text(
        "the resolution id",
        resolution_id,
      ))
      use Nil <- result.try(worker.identifier_text("the resolver", resolved_by))
      worker.storable_text("the resolution details", details)
    }
    |> result.map_error(ResolutionInvalidValue),
  )
  {
    let #(_, _, _, _, _, bound_output_version, _) =
      job.reconciliation_fields(handle)
    use
      #(
        decision,
        state,
        output_version,
        encoded_output,
        error_version,
        encoded_error,
        failure_description,
      )
    <- result.try(case decision {
      ConfirmSuccess(value) -> {
        use #(version, encoded) <- result.map(
          job.encode_reconciled_success(handle, value)
          |> result.try(storable)
          |> result.map_error(ResolutionInvalidValue),
        )
        #(
          "confirm_success",
          "succeeded",
          version,
          Some(encoded),
          None,
          None,
          None,
        )
      }
      ConfirmBusinessFailure(value) ->
        case
          job.encode_reconciled_error(handle, value)
          |> option.map(result.try(_, storable))
        {
          None -> Error(ResolutionRequiresErrorCodec)
          Some(Error(reason)) -> Error(ResolutionInvalidValue(reason))
          Some(Ok(#(version, encoded))) ->
            Ok(#(
              "confirm_business_failure",
              "business_failed",
              bound_output_version,
              None,
              Some(version),
              Some(encoded),
              Some(details),
            ))
        }
      ConfirmUnrecordedFailure ->
        Ok(#(
          "confirm_business_failure",
          "business_failed",
          bound_output_version,
          None,
          None,
          None,
          Some(details),
        ))
      AuthorizeReplay ->
        Ok(#(
          "authorize_replay",
          "queued",
          bound_output_version,
          None,
          None,
          None,
          None,
        ))
    })
    let #(
      id,
      _,
      queue,
      worker_id,
      worker_version,
      expected_output_version,
      expected_error_version,
    ) = job.reconciliation_fields(handle)
    let command =
      ResolutionCommand(
        id:,
        queue:,
        worker_id:,
        worker_version:,
        expected_output_version:,
        expected_error_version:,
        resolution_id:,
        resolved_by:,
        details:,
        decision:,
        target_state: state,
        output_version:,
        encoded_output:,
        error_version:,
        encoded_error:,
        failure_description:,
      )
    Ok(command)
  }
}

/// Uses the same command and fenced transition without owning commit or telemetry.
pub fn resolve_uncertain_in(
  tx: pog.Connection,
  installation: job.Installation,
  statement_deadline_ms: Int,
  handle: JobHandle(input, output, error),
  request: Request(output, error),
) -> Result(ResolutionResult, ResolutionError) {
  use command <- result.try(prepare(handle, request))
  use <- in_borrowed(tx, installation, statement_deadline_ms)
  reconcile_transaction(tx, command, False)
}

/// Ends a job with the answer it stores, without its worker's ending, inside a
/// transaction of the caller. The answer is not changed.
pub fn end_answered_in(
  tx: pog.Connection,
  installation: job.Installation,
  statement_deadline_ms: Int,
  job_id: Int,
) -> Result(State, ResolutionError) {
  use <- in_borrowed(tx, installation, statement_deadline_ms)
  use stored <- result.try(
    answer.lock(tx, job_id) |> result.map_error(answer_error),
  )
  case stored {
    None -> Error(ReconciliationNotRequired)
    Some(stored) -> finish(tx, job_id, stored)
  }
}

/// Runs statements of Grind's inside a transaction of the caller, and restores
/// its settings after a success.
fn in_borrowed(
  tx: pog.Connection,
  installation: job.Installation,
  statement_deadline_ms: Int,
  run: fn() -> Result(a, ResolutionError),
) -> Result(a, ResolutionError) {
  use settings <- result.try(
    resolution_transaction.enter(tx, installation, statement_deadline_ms)
    |> result.map_error(fn(error) {
      case error {
        resolution_transaction.NotInTransaction -> ResolutionNotInTransaction
        resolution_transaction.IsolationUnsupported(level) ->
          ResolutionIsolationUnsupported(level)
        resolution_transaction.WrongDatabase -> ResolutionFromAnotherDatabase
        resolution_transaction.QueryFailed(error) ->
          ReconciliationQueryFailed(error)
      }
    }),
  )
  let outcome = run()
  let restored = resolution_transaction.restore(tx, settings)
  case outcome, restored {
    Error(error), _ -> Error(error)
    Ok(_), Error(error) -> Error(ReconciliationQueryFailed(error))
    Ok(value), Ok(Nil) -> Ok(value)
  }
}

/// Refuses an encoded resolution value that `jsonb` cannot store, before
/// any write, so a borrowed resolution does not abort the caller's
/// transaction.
fn storable(encoded: #(String, String)) -> Result(#(String, String), String) {
  worker.jsonb_storable(encoded.1) |> result.replace(encoded)
}
