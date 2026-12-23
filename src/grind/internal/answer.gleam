//// How a job ends without success (docs/design/design.typ, "Answers and
//// endings"). Every way is an answer: one statement stores it, and one
//// statement, `finish`, ends the job with it. Between the two, a worker's
//// ending function can run.
////
//// A stored answer is a row in state `executing` without an owner. No other
//// row has that form, because a claim always writes an owner. The answer is
//// due for its ending because it is stored: `settle_at` only postpones the
//// next try. Its cause waits in `failure_cause`, its error in `error` and its
//// text in `failure_description`.

import gleam/dynamic/decode
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import grind/internal/job
import grind/internal/lease
import grind/internal/store
import grind/internal/worker
import pog

/// What a door asks to store. It has no final state: with a cancellation
/// pending, the statement may store another answer.
pub type Answer {
  /// `error` is encoded, and `None` when the worker has no error codec.
  Failed(why: FailedWhy, error: Option(String), description: String)
  SnoozeLimitReached(reason: String)
  Refused(result: worker.RefusedResult, reason: String)
  Discarded(reason: String)
  Cancelled(reason: String)
}

pub type FailedWhy {
  BudgetExhausted
  RetryDeclined
}

/// What a row holds. Only `read` makes one, from the row's columns.
pub opaque type Stored {
  Stored(
    cause: StoredCause,
    error: Option(String),
    text: Option(String),
    snoozes: Int,
  )
}

pub type StoredCause {
  StoredBudgetExhausted
  StoredRetryDeclined
  StoredSettled
  /// Settled as failed while a cancellation of the job was pending.
  StoredSettledCancelling
  StoredSnoozeLimitReached
  StoredOutputRefused
  StoredErrorRefused
  StoredInputUnreadable
  StoredDiscarded
  StoredCancelled
  StoredCancelledByCaller
}

/// Every cause and its text in `failure_cause`.
const causes = [
  #("budget_exhausted", StoredBudgetExhausted),
  #("retry_declined", StoredRetryDeclined),
  #("settled", StoredSettled),
  #("settled_cancelling", StoredSettledCancelling),
  #("snooze_limit_reached", StoredSnoozeLimitReached),
  #("output_refused", StoredOutputRefused),
  #("error_refused", StoredErrorRefused),
  #("input_unreadable", StoredInputUnreadable),
  #("discarded", StoredDiscarded),
  #("cancelled", StoredCancelled),
  #("cancelled_by_caller", StoredCancelledByCaller),
]

/// The stored text of every cause this Grind knows. A settler takes no other,
/// so an answer of a newer Grind waits for a node that can read it.
pub fn known_causes() -> List(String) {
  list.map(causes, fn(entry) { entry.0 })
}

/// Reads a stored answer. It fails for a cause this Grind does not know and
/// for columns that no answer has, so neither ever ends a job.
pub fn read(
  cause: Option(String),
  error: Option(String),
  text: Option(String),
  snoozes: Int,
) -> Result(Stored, String) {
  let raw = option.unwrap(cause, "")
  use cause <- result.try(
    list.key_find(causes, raw)
    |> result.replace_error("an unknown answer: " <> raw),
  )
  case cause, error, text {
    StoredBudgetExhausted, _, Some(_)
    | StoredRetryDeclined, _, Some(_)
    | StoredSettled, _, Some(_)
    | StoredSettledCancelling, _, Some(_)
    | StoredSnoozeLimitReached, None, Some(_)
    | StoredOutputRefused, None, Some(_)
    | StoredErrorRefused, None, Some(_)
    | StoredInputUnreadable, None, Some(_)
    | StoredDiscarded, None, Some(_)
    | StoredCancelled, None, Some(_)
    | StoredCancelledByCaller, None, Some(_)
    -> Ok(Stored(cause:, error:, text:, snoozes:))
    _, _, _ -> Error("columns that do not fit the answer " <> raw)
  }
}

pub fn cause(stored: Stored) -> StoredCause {
  stored.cause
}

/// The encoded error of a failure of a worker with an error codec.
pub fn error(stored: Stored) -> Option(String) {
  stored.error
}

/// What the handler or the settlement said, without words of Grind's.
pub fn text(stored: Stored) -> String {
  option.unwrap(stored.text, "")
}

/// How often the job snoozed.
pub fn snoozes(stored: Stored) -> Int {
  stored.snoozes
}

/// The state the job ends in. Nothing else says it.
pub fn final_state(stored: Stored) -> job.State {
  case stored.cause {
    StoredBudgetExhausted
    | StoredRetryDeclined
    | StoredSettled
    | StoredSettledCancelling
    | StoredSnoozeLimitReached -> job.BusinessFailed
    StoredOutputRefused | StoredErrorRefused | StoredInputUnreadable ->
      job.RuntimeFailed
    StoredDiscarded -> job.Discarded
    StoredCancelled | StoredCancelledByCaller -> job.Cancelled
  }
}

/// The `failure_cause` that the finished job and the attempt's receipt keep.
pub fn final_cause(stored: Stored) -> Option(worker.BusinessFailureCause) {
  case stored.cause {
    StoredBudgetExhausted -> Some(worker.BudgetExhausted)
    StoredRetryDeclined -> Some(worker.RetryDeclined)
    StoredSnoozeLimitReached -> Some(worker.SnoozeLimitReached)
    _ -> None
  }
}

/// The description of the finished job. Grind's own words are added here.
pub fn final_text(stored: Stored) -> String {
  let words = case stored.cause {
    StoredSnoozeLimitReached ->
      "snooze limit reached after "
      <> int.to_string(stored.snoozes)
      <> " snoozes: "
    StoredOutputRefused -> "output codec rejected the handler's output: "
    StoredErrorRefused -> "error codec rejected the handler's error: "
    _ -> ""
  }
  words <> text(stored)
}

// -- The doors --------------------------------------------------------------------

/// The claim that an attempt answers under.
pub type Fence {
  Fence(
    job_id: Int,
    queue: String,
    attempt_id: Int,
    epoch: Int,
    owner: String,
    error_version: Option(String),
  )
}

pub type Error {
  QueryFailed(pog.QueryError)
  /// The row holds something that `read` refuses.
  Unreadable(reason: String)
}

/// Stores the answer of an attempt that still holds its lease. `None` means
/// that it does not, and nothing was written.
pub fn attempt_answered(
  transaction: pog.Connection,
  fence: Fence,
  answer: Answer,
) -> Result(Option(Stored), Error) {
  let #(cause, error, text) = case answer {
    Failed(BudgetExhausted, error:, description:) -> #(
      "budget_exhausted",
      error,
      description,
    )
    Failed(RetryDeclined, error:, description:) -> #(
      "retry_declined",
      error,
      description,
    )
    SnoozeLimitReached(reason:) -> #("snooze_limit_reached", None, reason)
    Refused(worker.RefusedOutput, reason:) -> #("output_refused", None, reason)
    Refused(worker.RefusedError, reason:) -> #("error_refused", None, reason)
    Discarded(reason:) -> #("discarded", None, reason)
    Cancelled(reason:) -> #("cancelled", None, reason)
  }
  store_answer(
    transaction,
    fence.job_id,
    cause,
    error,
    text,
    attempt_fence()
      // The attempt count must agree with why the failure is the last one.
      <> " AND (cancel_requested_at IS NOT NULL OR $1 NOT IN ('budget_exhausted', 'retry_declined') OR ($1 = 'budget_exhausted') = (attempt_count >= max_attempts))",
    attempt_parameters(fence),
  )
}

/// Ends the job of an attempt whose retry or snooze finds a cancellation
/// pending: that is the answer then. `None` when it finds none.
pub fn attempt_cancelled(
  transaction: pog.Connection,
  fence: Fence,
) -> Result(Option(Stored), Error) {
  store_answer(
    transaction,
    fence.job_id,
    "cancelled_by_caller",
    None,
    cancelled_by_caller,
    attempt_fence() <> " AND cancel_requested_at IS NOT NULL",
    attempt_parameters(fence),
  )
}

/// Stores that the worker cannot decode the job's input, and ends the job: an
/// ending function needs the input, so none could ever run.
pub fn input_unreadable(
  transaction: pog.Connection,
  fence: Fence,
  reason: String,
) -> Result(Option(Stored), Error) {
  store_answer(
    transaction,
    fence.job_id,
    "input_unreadable",
    None,
    reason,
    attempt_fence(),
    attempt_parameters(fence),
  )
  |> result.try(finish_stored(transaction, fence.job_id, _))
}

/// Stores the failure that a settlement or an operator confirms for the
/// uncertain attempt `attempt_id`.
pub fn settled(
  transaction: pog.Connection,
  job_id: Int,
  attempt_id: Int,
  error: Option(String),
  description: String,
) -> Result(Option(Stored), Error) {
  store_answer(
    transaction,
    job_id,
    "settled",
    error,
    description,
    "state = 'uncertain' AND attempt_id = $5",
    [pog.int(attempt_id)],
  )
}

/// Cancels a job that waits to run, and ends it.
pub fn cancel_waiting(
  transaction: pog.Connection,
  job_id: Int,
) -> Result(Option(Stored), Error) {
  store_answer(
    transaction,
    job_id,
    "cancelled_by_caller",
    None,
    cancelled_by_caller,
    "state IN ('queued', 'scheduled', 'retryable')",
    [],
  )
  |> result.try(finish_stored(transaction, job_id, _))
}

const cancelled_by_caller = "cancelled by caller"

fn attempt_fence() -> String {
  "state = 'executing' AND queue = $5 AND attempt_id = $6 AND attempt_epoch = $7 AND attempt_owner = $8 AND error_version IS NOT DISTINCT FROM $9 AND "
  <> lease.live_lease_predicate("clock_timestamp()")
}

fn attempt_parameters(fence: Fence) -> List(pog.Value) {
  [
    pog.text(fence.queue),
    pog.int(fence.attempt_id),
    pog.int(fence.epoch),
    pog.text(fence.owner),
    pog.nullable(pog.text, fence.error_version),
  ]
}

/// The one statement that stores an answer. A pending cancellation decides
/// here, once for every door (ADR-0024): it replaces the answer of an attempt
/// that did not complete its work. A result that Grind refused stays, because
/// its handler ran to its end, and so does a failure that a settlement or an
/// operator confirmed, which only remembers the cancellation.
fn store_answer(
  transaction: pog.Connection,
  job_id: Int,
  cause: String,
  error: Option(String),
  text: String,
  fence: String,
  fence_parameters: List(pog.Value),
) -> Result(Option(Stored), Error) {
  let refused = "$1 IN ('output_refused', 'error_refused', 'input_unreadable')"
  let query =
    pog.query(
      "UPDATE grind_jobs SET state = 'executing', output = NULL, failure_cause = CASE WHEN cancel_requested_at IS NULL OR "
      <> refused
      <> " THEN $1 WHEN $1 = 'settled' THEN 'settled_cancelling' ELSE 'cancelled_by_caller' END, error = CASE WHEN cancel_requested_at IS NULL OR $1 = 'settled' THEN $2::jsonb END, failure_description = CASE WHEN cancel_requested_at IS NULL OR $1 = 'settled' OR "
      <> refused
      <> " THEN $3 ELSE '"
      <> cancelled_by_caller
      <> "' END, attempt_owner = NULL, lease_expires_at = NULL, cancel_requested_at = NULL, settle_at = NULL, uncertain_at = CASE WHEN state IN ('executing', 'uncertain') THEN uncertain_at END WHERE id = $4 AND "
      <> fence
      <> " RETURNING "
      <> columns,
    )
    |> pog.parameter(pog.text(cause))
    |> pog.parameter(pog.nullable(pog.text, error))
    |> pog.parameter(pog.text(text))
    |> pog.parameter(pog.int(job_id))
    |> list.fold(fence_parameters, _, pog.parameter)
    |> pog.returning(decoder(0))
  read_one(transaction, query)
}

/// The columns of a stored answer, for `decoder`.
pub const columns =
  "failure_cause, error::text, failure_description, snooze_count"

/// Decodes `columns`, the first of which is field `first`, through `read`.
pub fn decoder(first: Int) -> decode.Decoder(Result(Stored, String)) {
  use cause <- decode.field(first, decode.optional(decode.string))
  use error <- decode.field(first + 1, decode.optional(decode.string))
  use text <- decode.field(first + 2, decode.optional(decode.string))
  use snoozes <- decode.field(first + 3, decode.int)
  decode.success(read(cause, error, text, snoozes))
}

/// Whether the row of `grind_jobs` holds an answer that waits for its ending.
pub const is_waiting = "state = 'executing' AND attempt_owner IS NULL"

/// Locks the job and reads its stored answer, or `None` when it has none.
pub fn lock(
  transaction: pog.Connection,
  job_id: Int,
) -> Result(Option(Stored), Error) {
  read_one(
    transaction,
    pog.query(
      "SELECT "
      <> columns
      <> " FROM grind_jobs WHERE id = $1 AND "
      <> is_waiting
      <> " FOR NO KEY UPDATE",
    )
      |> pog.parameter(pog.int(job_id))
      |> pog.returning(decoder(0)),
  )
}

fn read_one(
  transaction: pog.Connection,
  query: pog.Query(Result(Stored, String)),
) -> Result(Option(Stored), Error) {
  use returned <- result.try(
    store.execute_safely(query, on: transaction)
    |> result.map_error(QueryFailed),
  )
  case returned.rows {
    [stored] -> stored |> result.map(Some) |> result.map_error(Unreadable)
    _ -> Ok(None)
  }
}

/// Ends the job with its stored answer. `False` means that the row no longer
/// holds that answer, and nothing was written: of two callers one ends the job.
pub fn finish(
  transaction: pog.Connection,
  job_id: Int,
  stored: Stored,
) -> Result(Bool, Error) {
  let assert Ok(#(cause, _)) =
    list.find(causes, fn(entry) { entry.1 == stored.cause })
  pog.query(
    "UPDATE grind_jobs SET state = $2, failure_cause = $3, failure_description = $4, cancel_requested_at = NULL, settle_at = NULL, finished_at = clock_timestamp() WHERE id = $1 AND "
    <> is_waiting
    <> " AND failure_cause = $5 RETURNING id",
  )
  |> pog.parameter(pog.int(job_id))
  |> pog.parameter(pog.text(job.state_to_stored(final_state(stored))))
  |> pog.parameter(pog.nullable(
    pog.text,
    final_cause(stored) |> option.map(worker.business_failure_cause_to_string),
  ))
  |> pog.parameter(pog.text(final_text(stored)))
  |> pog.parameter(pog.text(cause))
  |> pog.returning(decode.field(0, decode.int, decode.success))
  |> store.execute_safely(on: transaction)
  |> result.map(fn(returned) { returned.rows != [] })
  |> result.map_error(QueryFailed)
}

fn finish_stored(
  transaction: pog.Connection,
  job_id: Int,
  stored: Option(Stored),
) -> Result(Option(Stored), Error) {
  case stored {
    None -> Ok(None)
    Some(answer) ->
      finish(transaction, job_id, answer) |> result.replace(stored)
  }
}

// -- Reading a receipt ------------------------------------------------------------

/// The receipt of an acknowledgement with the job of the same attempt, joined
/// only while that attempt's own answer waits. The receipt already holds the
/// state the job will end in, which is not what the job is now. A receipt that
/// says `uncertain` stays so: a settlement's answer is not the attempt's.
pub const receipts =
  "grind_job_acknowledgements AS receipt LEFT JOIN grind_jobs AS waiting ON waiting.id = receipt.job_id AND waiting.state = 'executing' AND waiting.attempt_owner IS NULL AND waiting.attempt_id = receipt.attempt_id AND waiting.attempt_epoch = receipt.attempt_epoch AND receipt.committed_state <> 'uncertain'"

/// The state and the cause that a receipt of `receipts` proves now.
pub const receipt_state =
  "CASE WHEN waiting.id IS NULL THEN receipt.committed_state ELSE 'executing' END, CASE WHEN waiting.id IS NULL THEN receipt.failure_cause END"
