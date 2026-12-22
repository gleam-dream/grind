//// How one attempt ended its job without success, as a worker's ending
//// function receives it (see `grind/worker.with_ending`). Read it with the
//// functions here; `grind/testing.ended` builds one for a test.
////
//// ```gleam
//// worker.with_ending(importer, fn(transaction, job) {
////   case ended.state(job) {
////     ended.Cancelled -> withdraw(transaction, ended.input(job))
////     _ -> set_aside(transaction, ended.input(job), ended.description(job))
////   }
//// })
//// ```

import gleam/option.{type Option, None, Some}
import grind/internal/worker as definition
import sinal/correlation.{type Correlation}

/// A job that is ending without success and the attempt that ends it.
/// Opaque: read it with the functions below, and build one for a test with
/// `grind/testing.ended`.
pub opaque type Ended(input, error) {
  Ended(definition.Ended(input, error))
}

/// Wraps Grind's own record. Not part of the public API.
@internal
pub fn from_definition(
  ended: definition.Ended(input, error),
) -> Ended(input, error) {
  Ended(ended)
}

/// The state the job ends in, named as in `grind/job.State`.
pub type State {
  /// The last attempt failed, the retry policy declined another, or the job
  /// snoozed more often than its worker allows. `cause` says which.
  BusinessFailed
  /// Grind refused the handler's output or error: its codec rejected it, it
  /// exceeded the payload limit, or PostgreSQL cannot store it.
  RuntimeFailed
  /// The handler returned `Discarded`.
  Discarded
  /// The handler returned `Cancelled`, or it did not succeed while a
  /// cancellation of its job was pending.
  Cancelled
}

/// Why a job in `BusinessFailed` is not retried.
pub type Cause {
  /// The last attempt failed.
  BudgetExhausted
  /// The worker's retry policy declined to retry.
  RetryDeclined
  /// The job snoozed more often than its worker allows.
  SnoozeLimitReached
}

/// The job's id.
pub fn job_id(ended: Ended(input, error)) -> Int {
  let Ended(inner) = ended
  inner.job_id
}

/// The job's input, decoded with the worker's input codec.
pub fn input(ended: Ended(input, error)) -> input {
  let Ended(inner) = ended
  inner.input
}

/// The business attempt number of the attempt that ends the job, from 1.
pub fn attempt(ended: Ended(input, error)) -> Int {
  let Ended(inner) = ended
  inner.attempt
}

/// The state the job ends in if this transaction commits. It is read from
/// the job's row, so a pending cancellation already counts.
pub fn state(ended: Ended(input, error)) -> State {
  let Ended(inner) = ended
  case inner.state {
    definition.EndedBusinessFailed -> BusinessFailed
    definition.EndedRuntimeFailed -> RuntimeFailed
    definition.EndedDiscarded -> Discarded
    definition.EndedCancelled -> Cancelled
  }
}

/// Why the job is not retried. `Some` exactly when `state` is
/// `BusinessFailed`.
pub fn cause(ended: Ended(input, error)) -> Option(Cause) {
  let Ended(inner) = ended
  case inner.cause {
    None -> None
    Some(definition.BudgetExhausted) -> Some(BudgetExhausted)
    Some(definition.RetryDeclined) -> Some(RetryDeclined)
    Some(definition.SnoozeLimitReached) -> Some(SnoozeLimitReached)
  }
}

/// The error the job stores, decoded with the worker's error codec. `None`
/// when the worker has no error codec, and when the job ends without an
/// error of its handler: discarded, cancelled, at the snooze limit, or with
/// a result Grind refused.
pub fn error(ended: Ended(input, error)) -> Option(error) {
  let Ended(inner) = ended
  inner.error
}

/// What the attempt itself said: the handler's text for a discard, a
/// cancellation or its last snooze, as it wrote it; for a failure the
/// description Grind gives it (read `error` for the handler's own value);
/// and for a refused output or error why it was refused. A pending
/// cancellation that decides the state changes `description`, not this. A
/// text PostgreSQL cannot store is replaced here too.
pub fn reason(ended: Ended(input, error)) -> String {
  let Ended(inner) = ended
  inner.reason
}

/// How many snoozes the worker allows a job. `Some` exactly when `cause` is
/// `SnoozeLimitReached`; the handler then asked for one more.
pub fn snooze_limit(ended: Ended(input, error)) -> Option(Int) {
  let Ended(inner) = ended
  inner.snooze_limit
}

/// The description the job stores. It equals `reason` for a discard and for
/// the handler's own cancellation. At the snooze limit and for a refused
/// result Grind puts its own words before the reason, and a pending
/// cancellation stores "cancelled by caller" in its place. For logs and
/// notices; branch on `state` and `cause`, not on this text.
pub fn description(ended: Ended(input, error)) -> String {
  let Ended(inner) = ended
  inner.description
}

/// The job's correlation.
pub fn correlation(ended: Ended(input, error)) -> Correlation {
  let Ended(inner) = ended
  inner.correlation
}
