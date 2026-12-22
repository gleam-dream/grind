//// Test support: run a worker's handler without a database, and drain a
//// queue on demand instead of waiting for consumers to poll.
////
//// ```gleam
//// import grind/testing
//// import grind/worker
////
//// pub fn mailer_sends_test() {
////   let assert Ok(worker.Succeeded("msg:a@b.c")) =
////     testing.perform(mailer(), Email("a@b.c", "hi"))
//// }
//// ```
////
//// `perform` round-trips the input, output and error through the worker's
//// codecs, as a consumer does, so a codec defect shows up in the test. It
//// also refuses an encoded value carrying a NUL character, which
//// PostgreSQL `jsonb` cannot store: a NUL input fails with `InputRejected`
//// as `grind.submit` would, and a NUL output or error fails with
//// `OutputRejected` or `ErrorRejected` where a consumer would end the job
//// as a runtime failure. The payload size limit belongs to the runtime
//// configuration and is not applied here.
//// `drain` claims and runs a queue's due jobs in the test's own node, with
//// a bound on how long it may take; configure the runtime
//// `without_consumers` so nothing else claims them.

import gleam/erlang/process
import gleam/int
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/time/duration.{type Duration}
import gleam/time/timestamp.{type Timestamp}
import grind.{type Grind}
import grind/abandoned.{type Abandoned}
import grind/ended.{type Ended}
import grind/internal/consumer
import grind/internal/runtime
import grind/internal/worker as definition
import grind/worker.{type Context, type Response, type Worker}
import pog
import sinal/correlation.{type Correlation}

/// Why `perform` could not run the handler, or could not encode its
/// result.
pub type Error {
  /// The input codec rejected the input, or its encoding carries a NUL.
  InputRejected(reason: String)
  /// The encoded input did not decode with the input codec.
  InputUndecodable(reason: String)
  /// The output codec rejected the handler's output, its encoding carries
  /// a NUL, or it did not decode.
  OutputRejected(reason: String)
  /// The error codec rejected the handler's error, its encoding carries a
  /// NUL, or it did not decode.
  ErrorRejected(reason: String)
}

/// A context for the given job and attempt, of 20, with no snoozes, queue
/// `"default"`, a cancellation that never fires, and a connection to no
/// pool: set one with `with_connection` for a handler that queries.
pub fn context(job_id job_id: Int, attempt attempt: Int) -> Context {
  definition.synthetic_context(
    job_id:,
    attempt:,
    max_attempts: 20,
    snooze_count: 0,
    queue: "default",
  )
}

pub fn with_max_attempts(context: Context, max_attempts: Int) -> Context {
  definition.Context(..context, max_attempts:)
}

pub fn with_snooze_count(context: Context, snooze_count: Int) -> Context {
  definition.Context(..context, snooze_count:)
}

pub fn with_queue(context: Context, queue: String) -> Context {
  definition.Context(..context, queue:)
}

/// The connection `worker.connection` returns, such as
/// `grind.connection(jobs)` or a test's own pool.
pub fn with_connection(
  context: Context,
  connection: pog.Connection,
) -> Context {
  definition.Context(..context, connection:)
}

/// A context whose cancellation has already fired, for the process that
/// calls this (where `perform` runs the handler).
pub fn cancelled(context: Context) -> Context {
  let subject = process.new_subject()
  process.send(subject, Nil)
  definition.Context(
    ..context,
    cancellation: process.new_selector() |> process.select(subject),
  )
}

/// Runs the worker's handler once, in the calling process, with
/// `context(job_id: 1, attempt: 1)`.
pub fn perform(
  worker: Worker(input, output, error),
  input: input,
) -> Result(Response(output, error), Error) {
  perform_with(worker, context(job_id: 1, attempt: 1), input)
}

/// Runs the worker's handler once, in the calling process, with `context`.
/// The input is encoded and decoded first, and the output or error after.
pub fn perform_with(
  worker: Worker(input, output, error),
  context: Context,
  input: input,
) -> Result(Response(output, error), Error) {
  use encoded <- result.try(
    definition.encode_input(worker, input)
    |> result.try(fn(encoded) {
      definition.jsonb_storable(encoded) |> result.replace(encoded)
    })
    |> result.map_error(InputRejected),
  )
  use input <- result.try(
    definition.decode_codec(worker.input, worker.input.version, encoded)
    |> result.map_error(fn(error) { InputUndecodable(string.inspect(error)) }),
  )
  case definition.respond(worker, context, input) {
    definition.WorkerSucceeded(output) ->
      round_trip(worker.output, output)
      |> result.map(worker.Succeeded)
      |> result.map_error(OutputRejected)
    definition.WorkerFailed(error) ->
      case worker.error {
        None -> Ok(worker.Failed(error))
        option.Some(codec) ->
          round_trip(codec, error)
          |> result.map(worker.Failed)
          |> result.map_error(ErrorRejected)
      }
    definition.WorkerSnoozed(delay, reason) ->
      Ok(worker.Snoozed(
        after: duration.milliseconds(definition.retry_delay_milliseconds(delay)),
        reason:,
      ))
    definition.WorkerDiscarded(reason) -> Ok(worker.Discarded(reason))
    definition.WorkerCancelled(reason) -> Ok(worker.Cancelled(reason))
    definition.WorkerUncertain(evidence) -> Ok(worker.Uncertain(evidence))
  }
}

fn round_trip(
  codec: definition.Codec(value),
  value: value,
) -> Result(value, String) {
  use #(version, encoded) <- result.try(definition.encode_value(codec, value))
  use Nil <- result.try(definition.jsonb_storable(encoded))
  definition.decode_codec(codec, version, encoded)
  |> result.map_error(string.inspect)
}

/// Why `drain` stopped early.
pub type DrainError {
  /// No registered worker uses this queue.
  UnknownQueue(queue: String)
  /// `within` elapsed after `processed` jobs. A job still running then
  /// keeps its claim until its lease expires.
  DrainTimedOut(processed: Int)
  /// Claiming or acknowledging failed after `processed` jobs.
  DrainFailed(processed: Int, reason: String)
  /// No runtime is running under this name on this node.
  DrainNotRunning
}

type DrainMessage {
  Processed
  Done(Result(Nil, String))
}

/// Claims and runs up to `limit` due jobs from `queue`, one at a time, and
/// returns how many ran. Stops early when no job is due. Fails with
/// `DrainTimedOut` when `within` elapses first. The jobs run in a process
/// the drain starts, which receives the queue's workers; the calling
/// process receives none.
pub fn drain(
  grind: Grind,
  queue queue: String,
  limit limit: Int,
  within within: Duration,
) -> Result(Int, DrainError) {
  use known <- result.try(
    runtime.has_queue(grind, queue) |> result.replace_error(DrainNotRunning),
  )
  use Nil <- result.try(case known {
    True -> Ok(Nil)
    False -> Error(UnknownQueue(queue))
  })
  let reply = process.new_subject()
  // The runner, not the caller, fetches the queue's workers: it runs them.
  let runner =
    process.spawn_unlinked(fn() {
      let outcome = case runtime.queue(grind, queue) {
        Ok(runtime.QueueLookup(database:, plan: Some(plan))) ->
          case consumer.start(database, plan.workers, plan.manual) {
            Error(error) -> Error(string.inspect(error))
            Ok(started) -> {
              let outcome = drain_loop(started, reply, limit)
              let _ = consumer.stop(started)
              outcome
            }
          }
        // The runtime stopped or restarted after the check above.
        Ok(runtime.QueueLookup(plan: None, ..)) | Error(Nil) ->
          Error("grind: the runtime stopped before the drain started")
      }
      process.send(reply, Done(outcome))
    })
  let deadline = duration.to_milliseconds(within)
  await_drain(runner, reply, monotonic_ms() + deadline, 0)
}

fn drain_loop(
  started: consumer.Consumer,
  reply: process.Subject(DrainMessage),
  remaining: Int,
) -> Result(Nil, String) {
  case remaining <= 0 {
    True -> Ok(Nil)
    False ->
      case consumer.process_one(started) {
        Ok(True) -> {
          process.send(reply, Processed)
          drain_loop(started, reply, remaining - 1)
        }
        Ok(False) -> Ok(Nil)
        Error(error) -> Error(string.inspect(error))
      }
  }
}

fn await_drain(
  runner: process.Pid,
  reply: process.Subject(DrainMessage),
  deadline_ms: Int,
  processed: Int,
) -> Result(Int, DrainError) {
  let remaining = deadline_ms - monotonic_ms()
  case remaining > 0 {
    False -> {
      process.kill(runner)
      Error(DrainTimedOut(processed))
    }
    True ->
      case process.receive(reply, within: remaining) {
        Ok(Processed) -> await_drain(runner, reply, deadline_ms, processed + 1)
        Ok(Done(Ok(Nil))) -> Ok(processed)
        Ok(Done(Error(reason))) -> Error(DrainFailed(processed, reason))
        Error(Nil) -> {
          process.kill(runner)
          Error(DrainTimedOut(processed))
        }
      }
  }
}

@external(erlang, "grind_queue_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

/// An abandoned job for testing a worker's settlement function directly:
/// call the function with it and a transaction. Its attempt is 1, its cause
/// `LeaseExpired`, it used no replays, none were authorized, this is try 1,
/// no cancellation is pending, it was held at the Unix epoch, and its
/// description and correlation are the ones Grind would write. Change them
/// with the `with_*` functions below.
pub fn abandoned(
  job_id job_id: Int,
  input input: input,
  attempt_id attempt_id: Int,
) -> Abandoned(input) {
  abandoned.from_definition(definition.Abandoned(
    job_id:,
    input:,
    attempt_id:,
    attempt: 1,
    cause: definition.LeaseExpired,
    replays: 0,
    authorized_replays: 0,
    try_number: 1,
    cancellation_requested: False,
    held_at: timestamp.from_unix_seconds(0),
    description: "expired attempt requires outcome reconciliation",
    correlation: correlation.from_key("grind-job-" <> int.to_string(job_id)),
  ))
}

fn with_abandoned(
  held: Abandoned(input),
  change: fn(definition.Abandoned(input)) -> definition.Abandoned(input),
) -> Abandoned(input) {
  held |> abandoned.to_definition |> change |> abandoned.from_definition
}

/// Sets the abandoned attempt's business attempt number.
pub fn with_attempt(held: Abandoned(input), attempt: Int) -> Abandoned(input) {
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, attempt:) })
}

/// Sets why the attempt was abandoned.
pub fn with_cause(
  held: Abandoned(input),
  cause: abandoned.Cause,
) -> Abandoned(input) {
  let cause = case cause {
    abandoned.LeaseExpired -> definition.LeaseExpired
    abandoned.TimedOut -> definition.TimedOut
    abandoned.HandlerCrashed -> definition.HandlerCrashed
  }
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, cause:) })
}

/// Sets how many lease-expiry replays the job used.
pub fn with_replays(held: Abandoned(input), replays: Int) -> Abandoned(input) {
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, replays:) })
}

/// Sets how many replays were authorized after earlier abandonments.
pub fn with_authorized_replays(
  held: Abandoned(input),
  authorized_replays: Int,
) -> Abandoned(input) {
  with_abandoned(held, fn(inner) {
    definition.Abandoned(..inner, authorized_replays:)
  })
}

/// Sets which settlement try this is, from 1.
pub fn with_try_number(
  held: Abandoned(input),
  try_number: Int,
) -> Abandoned(input) {
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, try_number:) })
}

/// Sets whether a cancellation of the job is pending.
pub fn with_cancellation_requested(
  held: Abandoned(input),
  cancellation_requested: Bool,
) -> Abandoned(input) {
  with_abandoned(held, fn(inner) {
    definition.Abandoned(..inner, cancellation_requested:)
  })
}

/// Sets when the job was held uncertain.
pub fn with_held_at(
  held: Abandoned(input),
  held_at: Timestamp,
) -> Abandoned(input) {
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, held_at:) })
}

/// Sets the job's description.
pub fn with_description(
  held: Abandoned(input),
  description: String,
) -> Abandoned(input) {
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, description:) })
}

/// Sets the job's correlation.
pub fn with_correlation(
  held: Abandoned(input),
  correlation: Correlation,
) -> Abandoned(input) {
  with_abandoned(held, fn(inner) { definition.Abandoned(..inner, correlation:) })
}

/// An ending for testing a function given to `worker.with_ending` directly:
/// call the function with it and a transaction. Its correlation is the one
/// Grind derives from the job id. Grind sets a `cause` exactly for
/// `BusinessFailed`, a `snooze_limit` exactly for the cause
/// `SnoozeLimitReached`, and an `error` only for a failure of a worker with
/// an error codec.
pub fn ended(
  job_id job_id: Int,
  input input: input,
  attempt attempt: Int,
  state state: ended.State,
  cause cause: Option(ended.Cause),
  error error: Option(error),
  reason reason: String,
  snooze_limit snooze_limit: Option(Int),
  description description: String,
) -> Ended(input, error) {
  ended.from_definition(definition.Ended(
    job_id:,
    input:,
    attempt:,
    state: case state {
      ended.BusinessFailed -> definition.EndedBusinessFailed
      ended.RuntimeFailed -> definition.EndedRuntimeFailed
      ended.Discarded -> definition.EndedDiscarded
      ended.Cancelled -> definition.EndedCancelled
    },
    cause: option.map(cause, fn(cause) {
      case cause {
        ended.BudgetExhausted -> definition.BudgetExhausted
        ended.RetryDeclined -> definition.RetryDeclined
        ended.SnoozeLimitReached -> definition.SnoozeLimitReached
      }
    }),
    error:,
    reason:,
    snooze_limit:,
    description:,
    correlation: correlation.from_key("grind-job-" <> int.to_string(job_id)),
  ))
}
