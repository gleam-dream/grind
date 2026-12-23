//// How a job ended without success, as its worker's ending function receives
//// it (see `grind/worker.with_ending`). Read it with the functions here;
//// `grind/testing.ended` builds one for a test.
////
//// ```gleam
//// worker.with_ending(importer, fn(transaction, job) {
////   case ended.cause(job) {
////     ended.Cancelled(_) -> withdraw(transaction, ended.input(job))
////     ended.Discarded(reason) | ended.ResultRefused(reason) ->
////       set_aside(transaction, ended.input(job), reason)
////     ended.SnoozeLimitReached(reason:, ..) ->
////       set_aside(transaction, ended.input(job), reason)
////     ended.BudgetExhausted(error)
////     | ended.RetryDeclined(error)
////     | ended.SettledAsFailed(error:, ..) ->
////       set_aside(transaction, ended.input(job), describe(error))
////   }
//// })
//// ```

import sinal/correlation.{type Correlation}

/// A job that is ending without success. Opaque: read it with the functions
/// below, and build one for a test with `grind/testing.ended`.
pub opaque type Ended(input, error) {
  Ended(
    job_id: Int,
    input: input,
    attempt: Int,
    cause: Cause(error),
    correlation: Correlation,
  )
}

/// Not part of the public API.
@internal
pub fn new(
  job_id job_id: Int,
  input input: input,
  attempt attempt: Int,
  cause cause: Cause(error),
  correlation correlation: Correlation,
) -> Ended(input, error) {
  Ended(job_id:, input:, attempt:, cause:, correlation:)
}

/// Why the job ends without success, with what is known about it. An error is
/// read back from storage with the worker's error codec.
pub type Cause(error) {
  /// The handler failed on the last attempt.
  BudgetExhausted(error)
  /// The handler failed and the worker's retry policy declined to retry.
  RetryDeclined(error)
  /// An attempt was lost, and the worker's settlement decided
  /// `ConfirmFailure`. `cancellation_requested` says whether a cancellation
  /// of the job was pending when it did.
  SettledAsFailed(error: error, cancellation_requested: Bool)
  /// The handler snoozed more often than its worker allows. The job was
  /// delivered again after `snoozes` earlier snoozes, and `reason` is what
  /// the handler said the last time.
  SnoozeLimitReached(snoozes: Int, reason: String)
  /// Grind refused the handler's output or error: its codec rejected it or
  /// cannot read it back, it exceeded the payload limit, or PostgreSQL cannot
  /// store it. `reason` says which.
  ResultRefused(reason: String)
  /// The handler returned `Discarded` with this reason.
  Discarded(reason: String)
  /// The job was cancelled.
  Cancelled(by: Canceller)
}

/// Who cancelled a job that ran.
pub type Canceller {
  /// The handler returned `Cancelled` with this reason.
  ByHandler(reason: String)
  /// A cancellation of the job was pending, and its handler did not succeed.
  ByCaller
}

/// The job's id.
pub fn job_id(ended: Ended(input, error)) -> Int {
  ended.job_id
}

/// The job's input, decoded with the worker's input codec.
pub fn input(ended: Ended(input, error)) -> input {
  ended.input
}

/// The business attempt number of the job's last attempt, from 1.
pub fn attempt(ended: Ended(input, error)) -> Int {
  ended.attempt
}

/// Why the job ends. It is fixed when the answer is stored: a cancellation
/// after that does not change it.
pub fn cause(ended: Ended(input, error)) -> Cause(error) {
  ended.cause
}

/// The job's correlation. Pass it on to a job that the function submits.
pub fn correlation(ended: Ended(input, error)) -> Correlation {
  ended.correlation
}
