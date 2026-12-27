//// Defines typed workers: what a job's input, output and error are, how
//// they persist as JSON, which queue runs them, and how failures, snoozes,
//// timeouts and abandoned attempts are handled.
////
//// ```gleam
//// import gleam/dynamic/decode
//// import gleam/json
//// import grind/worker
////
//// pub fn mailer() -> worker.Worker(Email, String, Nil) {
////   worker.new(
////     "mailer.send",
////     input: worker.codec(worker.infallible(encode_email), email_decoder()),
////     output: worker.codec(worker.infallible(json.string), decode.string),
////     perform: fn(email) { Ok("msg:" <> email.to) },
////   )
////   |> worker.with_queue("mailers")
//// }
//// ```
////
//// A worker is a definition written in source code, so its constructors
//// and setters are total: an empty id, version or queue, or an
//// out-of-range limit, is a programming error and panics with the
//// worker's id. The worker id and version, and each codec version, are
//// stored with every job, so a consumer takes a job only with the exact
//// definition it was submitted under. Any other job waits for a node that has
//// it. Versions default to `"1"`; change one with `with_version` or
//// `with_codec_version` when a stored shape changes, and let the old jobs
//// finish before you remove the old one.
////
//// Each job carries a closure over the whole worker definition: the handler,
//// the codecs, the retry policy and the settlement, with everything they
//// capture. Grind copies it three times per job: into the attempt
//// supervisor, the attempt actor and the handler process. Only the handler
//// keeps it while the job runs, except for a `with_ending` function, which
//// the attempt actor keeps as well. A copy
//// loses internal sharing, so each costs the closure's flat size. Capture
//// small references, such as an id or a process name, and keep static data
//// in module constants, which Gleam inlines and the runtime does not copy.
//// Calls such as `grind.submit`, `grind.state` and `testing.drain` copy no
//// worker into the calling process; `admin.settle_due` copies the
//// settlements of its queue's workers, each a closure over its definition.
//// Bound the worker value in a test with
//// `erts_debug:flat_size(Worker) * erlang:system_info(wordsize)`. The README
//// section "What each job copies" has an example; for codecs built with
//// json_blueprint, see its
//// [codec guide](https://github.com/gleam-dream/json_blueprint/blob/main/docs/CODEC-PRACTICE.md).
////
//// A handler built with `new` returns `Result(output, error)`. One built
//// with `responding` receives the job's `Context` (job id, attempt, snooze
//// count, correlation, cancellation, deadline and the runtime's database
//// connection) and returns a `Response`
//// that may also snooze, discard, cancel or report an uncertain effect.
////
//// A handler runs in its own process. Grind kills that process, without a
//// message it could act on, when the handler exceeds its timeout, when its
//// attempt loses its lease, when the queue's shutdown grace expires and when
//// the queue's process crashes. Trapping exits does not prevent this, so
//// cleanup that must happen has to finish within the grace or live in
//// another process. Processes the handler starts without a link are the
//// application's to stop, and so are linked ones that trap exits. One gap
//// remains: if the attempt process that owns a handler is itself killed, a
//// handler that traps exits keeps running, and its job may start again
//// beside it once the lease expires.
////
//// | Policy             | Default                                   | Setter                      |
//// | ------------------ | ----------------------------------------- | --------------------------- |
//// | queue              | `"default"`                               | `with_queue`                |
//// | version            | `"1"`                                     | `with_version`              |
//// | attempts           | 20                                        | `with_max_attempts`         |
//// | retry delay        | 15 s doubling to 1 day, plus 0–10% jitter | `with_retry_policy`         |
//// | handler timeout    | 15 minutes                                | `with_timeout(Infinity)`    |
//// | snoozes per job    | 100, then `SnoozeLimitReached`            | `with_max_snoozes`          |
//// | abandoned attempts | `HoldUncertain`                           | `with_abandonment`          |
//// | abandoned, held    | waits for an operator                     | `with_settlement`           |
//// | ends unsuccessful  | nothing is written beside it              | `with_ending`               |

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/json
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/time/duration.{type Duration}
import gleam/time/timestamp.{type Timestamp}
import grind/abandoned
import grind/ended
import grind/internal/worker as definition
import pog
import sinal/correlation.{type Correlation}

/// A typed worker definition. Build it with `new` or `responding`.
pub type Worker(input, output, error) =
  definition.Worker(input, output, error)

/// A versioned JSON boundary for one value type. Build it with `codec` or
/// `json_codec`.
pub type Codec(value) =
  definition.Codec(value)

/// What a running handler knows about its job. Read it with `job_id`,
/// `attempt`, `max_attempts`, `snooze_count`, `queue`, `correlation`,
/// `cancellation`, `deadline` and `connection`. `grind/testing.context`
/// builds one for a test.
pub type Context =
  definition.Context

/// What a `responding` handler proposes. Grind commits it through the
/// attempt's fenced acknowledgement; the job's committed outcome is read
/// back with `grind.outcome` or `grind.await`.
pub type Response(output, error) {
  /// The job succeeded with this output.
  Succeeded(output)
  /// The job failed with this error. Grind retries it while attempts and
  /// the retry policy allow, then ends it `Failed`.
  Failed(error)
  /// Run the job again after `after`, without using an attempt. The 101st
  /// snooze (by default) ends the job with cause `SnoozeLimitReached`.
  Snoozed(after: Duration, reason: String)
  /// End the job as discarded, without retrying.
  Discarded(reason: String)
  /// End the job as cancelled.
  Cancelled(reason: String)
  /// The handler cannot tell whether its effect happened. The job is held
  /// `uncertain` until an operator resolves it with `grind/admin`.
  Uncertain(evidence: String)
}

/// A retry policy's decision for one failed attempt.
pub type RetryDecision {
  RetryAfter(Duration)
  DoNotRetry
}

/// How long a handler may run before Grind stops it.
pub type Timeout {
  After(Duration)
  /// No limit: the attempt's lease is renewed for as long as it runs.
  Infinity
}

/// What happens to an attempt whose node died, whose handler crashed or
/// exceeded its timeout, or whose lease otherwise expired before an
/// acknowledgement.
pub type Abandonment {
  /// Hold the job `uncertain` until an operator resolves it. The default:
  /// a handler that may have acted is never run twice without a decision.
  HoldUncertain
  /// Requeue the job after its lease expires, at most `max_replays` times,
  /// then hold it `uncertain`. Choose it for handlers that are idempotent
  /// by construction. A replay redelivers the same business attempt: it
  /// does not count against `with_max_attempts`, and `attempt` reads the
  /// same number again. `[grind, job, quarantined]` reports it with
  /// `replayed: True`.
  ReplayAfterLeaseExpiry(max_replays: Int)
}

/// What a worker's settlement decides about an abandoned job.
pub type Settlement(output, error) {
  /// The abandoned attempt succeeded with this output.
  ConfirmSuccess(output)
  /// The abandoned attempt failed with this error. The error is stored when
  /// the worker has an error codec; without one the job ends as a failure
  /// with no stored error, as the handler's own `Failed` does.
  ConfirmFailure(error)
  /// Run the job again.
  AuthorizeReplay
  /// Keep the job `uncertain` for an operator; `reason` joins its
  /// description. The job is not handed over again unless a later attempt
  /// is abandoned.
  LeaveUncertain(reason: String)
}

/// A codec with version `"1"`. `encode` may reject a value with a reason:
/// `grind.submit` then returns `InvalidInput` and writes nothing, and a
/// rejected output or error ends the job as a runtime failure. Wrap an
/// encoder that cannot fail with `infallible`.
///
/// ```gleam
/// worker.codec(worker.infallible(json.string), decode.string)
/// ```
pub fn codec(
  encode: fn(value) -> Result(json.Json, String),
  decoder: decode.Decoder(value),
) -> Codec(value) {
  definition.Codec(
    version: "1",
    encode:,
    decode: definition.decode_with(decoder),
  )
}

/// Like `codec`, for a library that reads JSON text itself, such as
/// json_blueprint. `decode` receives JSON text and answers with the value or a
/// reason. Grind shows that reason to operators, so keep private data out of
/// it.
///
/// ```gleam
/// worker.json_codec(
///   encode: fn(order) {
///     blueprint.to_json(order_codec(), order)
///     |> result.map_error(blueprint.describe_encode_error)
///   },
///   decode: fn(text) {
///     blueprint.decode_json_with_limits(order_codec(), text, value.unlimited())
///     |> result.map_error(blueprint.describe_decode_error)
///   },
/// )
/// ```
///
/// `decode` must accept two forms of the same document. One is the text of what
/// `encode` returned: `grind/testing` reads it, and so does the check of an
/// error before it is stored. The other is the text that PostgreSQL returns. It
/// stores the document as `jsonb`, so the members of an object can be in
/// another order, and spaces are added. That text can therefore be longer than the payload limit
/// that Grind checks before it stores a value. Give a reader with its own size
/// limit room for that, or no limit, as above.
pub fn json_codec(
  encode encode: fn(value) -> Result(json.Json, String),
  decode decode: fn(String) -> Result(value, String),
) -> Codec(value) {
  definition.Codec(version: "1", encode:, decode:)
}

/// Adapts an encoder that cannot fail, such as `json.string`.
pub fn infallible(
  encode: fn(value) -> json.Json,
) -> fn(value) -> Result(json.Json, String) {
  definition.infallible(encode)
}

/// Sets the codec's stored version. Change it when the encoded shape
/// changes, so jobs stored under the old shape are not decoded with the new
/// decoder. Panics on an empty version.
///
/// **Let the old jobs finish before you remove the old version.** A job that no
/// node can run stays queued, keeps its unique key, and a caller that waits for
/// its result keeps waiting. `telemetry.unrunnable_jobs` reports such jobs. To
/// run old and new jobs side by side, register the old codecs with the old
/// worker version, and give the worker with the new codecs a new version
/// (`with_version`). To give a waiting job up, cancel it with the handle of its
/// submission: `grind.cancel` does not compare codec versions. Without the
/// handle, see `telemetry.unrunnable_jobs`.
///
/// **A unique job that waits blocks the next one.** When the key does not change
/// with the codec, `grind.submit` answers `Existing` with the waiting job, and
/// nothing runs until the period of the policy ends: never, with
/// `unique.while_retained`. A job that you submit again and again with such a
/// policy stops without an error. The key of `unique.full_input` contains the
/// version of the input codec only, and that of `unique.selected` none of the
/// worker's three. Cancel the job with the handle in `Existing`, then submit
/// again. Under the states `unique.AllRetained` a cancelled job keeps its key too.
pub fn with_codec_version(
  codec: Codec(value),
  version: String,
) -> Codec(value) {
  case version {
    "" -> panic as "grind/worker: a codec version must not be empty"
    _ -> definition.Codec(..codec, version:)
  }
}

/// A worker whose handler returns `Result(output, error)`. An `Error` is
/// retried with the default backoff until the attempts run out. Panics on an
/// empty id.
pub fn new(
  id: String,
  input input: Codec(input),
  output output: Codec(output),
  perform perform: fn(input) -> Result(output, error),
) -> Worker(input, output, error) {
  check_id(id)
  definition.new(id, "1", input, output, None, fn(_context, input) {
    definition.from_result(perform(input))
  })
}

/// A worker whose handler receives the job's `Context` and returns a
/// `Response`. Panics on an empty id.
pub fn responding(
  id: String,
  input input: Codec(input),
  output output: Codec(output),
  handle handle: fn(Context, input) -> Response(output, error),
) -> Worker(input, output, error) {
  check_id(id)
  definition.new(id, "1", input, output, None, fn(context, input) {
    to_definition(handle(context, input))
  })
}

fn check_id(id: String) -> Nil {
  case id {
    "" -> panic as "grind/worker: a worker id must not be empty"
    _ -> Nil
  }
}

fn to_definition(
  response: Response(output, error),
) -> definition.WorkerResponse(output, error) {
  case response {
    Succeeded(output) -> definition.WorkerSucceeded(output)
    Failed(error) -> definition.WorkerFailed(error)
    Snoozed(after:, reason:) ->
      definition.WorkerSnoozed(
        definition.clamped_retry_delay(duration.to_milliseconds(after)),
        reason,
      )
    Discarded(reason:) -> definition.WorkerDiscarded(reason)
    Cancelled(reason:) -> definition.WorkerCancelled(reason)
    Uncertain(evidence:) -> definition.WorkerUncertain(evidence)
  }
}

/// Converts a `perform`-style result to a `Response`.
pub fn from_result(result: Result(output, error)) -> Response(output, error) {
  case result {
    Ok(output) -> Succeeded(output)
    Error(error) -> Failed(error)
  }
}

/// The queue this worker's jobs are submitted to and claimed from. The
/// default is `"default"`. `grind.with_worker` derives the queues a node
/// runs from its workers. Panics on an empty queue.
pub fn with_queue(
  worker: Worker(input, output, error),
  queue: String,
) -> Worker(input, output, error) {
  case queue {
    "" ->
      panic as { "grind/worker: worker " <> worker.id <> " has an empty queue" }
    _ -> definition.Worker(..worker, queue:)
  }
}

/// The worker's stored version, `"1"` by default. A consumer runs only jobs
/// submitted under the exact id and version it registers. Panics on an
/// empty version.
pub fn with_version(
  worker: Worker(input, output, error),
  version: String,
) -> Worker(input, output, error) {
  case version {
    "" ->
      panic as {
        "grind/worker: worker " <> worker.id <> " has an empty version"
      }
    _ -> definition.Worker(..worker, version:)
  }
}

/// Stores the handler's typed error, so `grind.outcome` returns
/// `Failed(Business(error), ..)`. Without it, a failure is stored as its
/// description only (`BusinessUnrecorded`).
pub fn with_error_codec(
  worker: Worker(input, output, error),
  codec: Codec(error),
) -> Worker(input, output, error) {
  definition.Worker(..worker, error: Some(codec))
}

/// The number of business attempts, 20 by default. A snooze or a replayed
/// lease does not use one. Panics below 1.
pub fn with_max_attempts(
  worker: Worker(input, output, error),
  max_attempts: Int,
) -> Worker(input, output, error) {
  case definition.with_max_attempts(worker, max_attempts) {
    Ok(worker) -> worker
    Error(_) ->
      panic as {
        "grind/worker: worker "
        <> worker.id
        <> " needs at least one attempt, got "
        <> int.to_string(max_attempts)
      }
  }
}

/// Chooses whether and when a failed attempt is retried. The callback gets
/// the typed error and the attempt that just failed (from 1). It is not
/// consulted after the last attempt. The default retries after
/// `default_backoff(attempt)` plus up to 10% jitter.
pub fn with_retry_policy(
  worker: Worker(input, output, error),
  policy: fn(error, Int) -> RetryDecision,
) -> Worker(input, output, error) {
  definition.with_retry_policy(
    worker,
    definition.retry_policy(fn(failure, context) {
      let definition.BusinessFailure(error) = failure
      case policy(error, context.current_attempt) {
        RetryAfter(delay) ->
          definition.RetryAfter(
            definition.clamped_retry_delay(duration.to_milliseconds(delay)),
          )
        DoNotRetry -> definition.DoNotRetry
      }
    }),
  )
}

/// The default delay before retrying after `attempt` failed, before jitter:
/// 15 seconds after the first attempt, doubling, capped at one day.
pub fn default_backoff(attempt: Int) -> Duration {
  duration.milliseconds(definition.default_retry_delay_milliseconds(attempt))
}

/// How long the handler may run, 15 minutes by default. When it expires the
/// handler is stopped and `with_abandonment` decides what happens next.
/// `Infinity` lifts the limit. Panics on a duration that is not positive.
pub fn with_timeout(
  worker: Worker(input, output, error),
  timeout: Timeout,
) -> Worker(input, output, error) {
  case timeout {
    Infinity -> definition.Worker(..worker, timeout_ms: None)
    After(limit) -> {
      let ms = duration.to_milliseconds(limit)
      case ms > 0 {
        True -> definition.Worker(..worker, timeout_ms: Some(ms))
        False ->
          panic as {
            "grind/worker: worker " <> worker.id <> " needs a positive timeout"
          }
      }
    }
  }
}

/// How many times one job may snooze, 100 by default. The next snooze ends
/// the job as failed with cause `SnoozeLimitReached`. Panics below 0.
pub fn with_max_snoozes(
  worker: Worker(input, output, error),
  max_snoozes: Int,
) -> Worker(input, output, error) {
  case max_snoozes >= 0 {
    True -> definition.Worker(..worker, max_snoozes:)
    False ->
      panic as {
        "grind/worker: worker " <> worker.id <> " has a negative snooze limit"
      }
  }
}

/// What happens to an abandoned attempt; `HoldUncertain` by default. Panics
/// on `ReplayAfterLeaseExpiry` with fewer than 1 replay.
///
/// A handler that crashes abandons its attempt, like a node that dies: a
/// panic, a failed `let assert` or any other exit of the handler's process is
/// not a failed attempt and is not retried under the retry policy, because
/// the handler may already have had its effect. It follows this policy as a
/// timeout does: under `HoldUncertain` the job is held `Uncertain` at once,
/// with the cause `abandoned.HandlerCrashed` for its settlement; under
/// `ReplayAfterLeaseExpiry` it is left to lease-expiry recovery, which
/// replays it while replays remain and no cancellation is pending. Return
/// `Error` from the handler for a failure that is safe to retry.
///
/// A job held `Uncertain` after a crash carries a description of it, which
/// `admin.list` and `abandoned.description` read: the kind of failure, its
/// module, function and line, and its message, at most 500 characters and
/// 2000 bytes. The message is Gleam's own text, or the text the developer
/// wrote with `panic as`, `let assert ... as`, `assert ... as` or `todo as`,
/// stored as written: keep job data out of those messages. It never holds a
/// value the failure carried, such as the value a `let assert` did not
/// match.
pub fn with_abandonment(
  worker: Worker(input, output, error),
  abandonment: Abandonment,
) -> Worker(input, output, error) {
  case abandonment {
    HoldUncertain ->
      definition.Worker(..worker, abandonment: definition.HoldUncertain)
    ReplayAfterLeaseExpiry(max_replays:) ->
      case max_replays >= 1 {
        True ->
          definition.Worker(
            ..worker,
            abandonment: definition.ReplayAfterLeaseExpiry(max_replays:),
          )
        False ->
          panic as {
            "grind/worker: worker " <> worker.id <> " needs at least one replay"
          }
      }
  }
}

/// Declares how a job that an abandoned attempt left `uncertain` is
/// settled, so that it reaches the application as a decision instead of
/// waiting for an operator.
///
/// `settle` runs inside a transaction and is for database writes only.
/// What it writes on `transaction` commits together with its decision, or
/// not at all. An effect that must happen only after the commit (a
/// notification, an outside call, a message) is a follow-up job: submit it
/// on `transaction` with `grind.submit_in`. It commits with the decision,
/// survives a lost commit reply and a dead node, and runs afterwards with a
/// job's usual at-least-once delivery, so its handler must be safe to
/// repeat. Workers exist before the runtime, so `settle` reaches it through
/// `grind.named` with the name you start the runtime under.
///
/// An attempt is abandoned when its lease expires without an
/// acknowledgement and `with_abandonment` allows no further replay, or when
/// its handler exceeds its timeout or crashes under `HoldUncertain`. A
/// handler's own `Uncertain` response is not handed over: it already asked
/// for an operator.
///
/// The queue's consumer calls `settle` with an open transaction on the
/// runtime's pool and the abandoned job (`grind/abandoned`). It runs under
/// the application's `search_path` (on a runtime built from a database URL,
/// Grind's own schema, so qualify your tables) and `READ COMMITTED`, with the
/// job's row locked, within the storage deadline:
///
/// - Make only short database writes on `transaction`. Do not commit, roll
///   back or change its session, `transaction_timeout` included.
/// - `settle` may run more than once for one abandonment, even after it
///   returned a decision: a try that fails after it returns and before the
///   commit keeps none of its writes, follow-up jobs included, and is tried
///   again. For a slow outside read, submit a checker job, return
///   `LeaveUncertain`, and resolve the job from the checker with
///   `admin.resolve_uncertain`.
/// - Return `Error(reason)` to try again later. The next try waits a lease
///   of the queue, doubling up to the larger of one hour and one lease;
///   `abandoned.try_number` says which try this is. A crash, a lost
///   connection or a decision Grind refuses (a value the output or error
///   codec rejects) is tried again the same way, unless the commit had
///   already succeeded: a lost commit reply leaves the outcome unknown, and
///   a later take retries only if the job is still due.
/// - `ConfirmFailure` on a worker without an error codec ends the job as a
///   failure with no stored error, as the handler's own `Failed` does.
///   When the worker has an ending (`with_ending`), the failure is stored and
///   the job ends with the ending's rows in a later commit.
///   `AuthorizeReplay` while a cancellation is pending declines the job for
///   an operator and rolls back what `settle` wrote, follow-up jobs
///   included, so check `abandoned.cancellation_requested` first. Bound
///   replays with `abandoned.authorized_replays`.
/// - A follow-up does not cover a job someone resolves by hand with
///   `admin.resolve_uncertain`; an application's own tool resolves with
///   `admin.resolve_uncertain_in` and submits the follow-up with
///   `grind.submit_in` in the same transaction.
/// - The decision is recorded as a resolution with the id
///   `grind-settlement:<job id>:<attempt id>`; do not use that prefix for
///   your own resolution ids.
/// - A node settles a job only when it registers the same worker, version and
///   codec versions. A consumer that polls on its own does so once per poll
///   interval. Where consumers are polled by hand or not at all, call
///   `admin.settle_due`. Test the function itself with
///   `grind/testing.abandoned`.
///
/// ```gleam
/// let jobs = grind.named(runtime_name)
/// worker.new("agent.run", input:, output:, perform: run_agent)
/// |> worker.with_error_codec(error_codec)
/// |> worker.with_abandonment(worker.ReplayAfterLeaseExpiry(1))
/// |> worker.with_settlement(fn(transaction, job) {
///   let run_id = abandoned.job_id(job)
///   use Nil <- result.try(insert_notice(transaction, run_id))
///   // Tell open screens to reread once the decision has committed.
///   use _ <- result.try(
///     grind.submit_in(jobs, transaction, job.new(reread, run_id))
///     |> result.map_error(grind.describe_submit_error),
///   )
///   Ok(worker.ConfirmFailure("the agent run stopped mid-way"))
/// })
/// ```
pub fn with_settlement(
  worker: Worker(input, output, error),
  settle: fn(pog.Connection, abandoned.Abandoned(input)) ->
    Result(Settlement(output, error), String),
) -> Worker(input, output, error) {
  definition.Worker(
    ..worker,
    settlement: Some(fn(transaction, held) {
      settle(transaction, abandoned.from_definition(held))
      |> result.map(fn(settlement) {
        case settlement {
          ConfirmSuccess(output) -> definition.SettleSuccess(output)
          ConfirmFailure(error) -> definition.SettleFailure(error)
          AuthorizeReplay -> definition.SettleReplay
          LeaveUncertain(reason:) -> definition.SettleLeaveUncertain(reason:)
        }
      })
    }),
  )
}

/// Writes the application's own rows in the transaction that ends the
/// worker's job without success, so both commit or neither does.
///
/// When the handler or the settlement answers without success, Grind first
/// stores that answer. It then calls `write` with an open transaction and the job
/// (`grind/ended`), and ends the job in the same commit. Until then the job is
/// `Executing`. **Neither the handler nor the settlement runs again because
/// `write` refuses.**
///
/// The attempt makes the first try and keeps its concurrency slot until that try
/// ends, at most one second after the storage deadline. Each try holds one
/// connection of the main pool while `write` runs. Without a free one it waits up
/// to one more deadline, and then leaves the job to the next try, which can start
/// at once. So give the pool a connection for each ending that may run at the same
/// time. Later tries, and the endings of
/// settled jobs, run one at a time for each queue and node.
///
/// It runs for every `ended.Cause`: the last attempt, a declined retry, the
/// snooze limit, a result Grind refuses, a discard, a cancellation of a job
/// that ran, and a settlement's `ConfirmFailure`. It does not run for a success,
/// a retry or a snooze.
///
/// **These six paths end a job without it.** Your row then still says what it
/// said before, usually that the work is pending, although no job will do it:
///
/// 1. A person cancels a job that waits: one that never ran, or one that waits
///    for its next try. `grind.cancel` then returns `CancelledBeforeRun`. The
///    caller must write the row.
/// 2. An operator confirms a failure with `admin.resolve_uncertain`, or ends a
///    stored answer with `admin.end_answered_in`. The operator must write the
///    row; `admin.resolve_uncertain_in` and `admin.end_answered_in` take the
///    transaction for it.
/// 3. The stored input does not decode when an attempt starts. The function needs
///    the input. If it stops decoding after the answer is stored, the job does
///    not end: it stays `Executing`, and Grind tries the ending again.
/// 4. A node that registers the same worker without the ending runs the job.
/// 5. Such a node settles the job, also when a node with the ending ran it.
/// 6. A node of Grind 0.4.0 or earlier ends the job as `ContractMismatch`,
///    because it registers other codec versions.
///
/// The last three need an old node, so they happen in a rolling deploy or after
/// a rollback. Grind does not check for any of the six. If such a row matters,
/// something of yours must look for rows whose job is over.
///
/// **There are two ways to add an ending to a worker that is already live:**
///
/// - **Keep the worker's version and accept the gap.** Until the last old node
///   stops, a job that ends on an old node has no row. No job waits. This way
///   needs a worker that already has its error codec: the first error codec
///   changes what a node must register to take the job, as a new version does.
/// - **Give the worker a new version and let jobs wait.** Old nodes do not touch
///   the jobs of the new version, so each of them has its row; they wait until a
///   new node runs. Jobs of the old version still end on old nodes without a
///   row. Those that are left when the last old node stops wait, and keep their
///   unique keys, until a node registers the old version: register it beside the
///   new one until its jobs are finished.
///
/// `write` runs under the application's `search_path` (on a runtime built
/// from a database URL, Grind's own schema, so qualify your tables) and
/// `READ COMMITTED`, with the job's row locked, within the storage deadline:
///
/// - Write only on `transaction`. **`write` may run more than once**; every
///   run but the committed one is rolled back, and an effect outside the
///   transaction is not. Submit a follow-up job with `grind.submit_in` for
///   anything else, such as a message or an event.
/// - Do not commit, roll back or change the session, `transaction_timeout`
///   included. Grind refuses a transaction that `write` ended or replaced. A `COMMIT` inside `write`
///   keeps the writes made before it, the job does not end, and the next try
///   writes them again.
/// - The job's row is locked first and yours after it. A transaction that
///   locks your row and then this job's takes them in the opposite order and
///   can deadlock with it; PostgreSQL ends one of the two.
/// - Return `Error(reason)` to refuse. Nothing commits, and Grind tries again
///   after one lease of the queue, doubling up to the larger of one hour and
///   one lease. A crash, a failed statement, a refusal at `COMMIT` and a
///   `write` that outlives the storage deadline do the same. Each reports
///   `telemetry.ending_failed` with the kind of failure and not `reason`.
///
/// A second `with_ending` adds to the first: both run in that order in the one
/// transaction.
///
/// The worker needs an error codec, which must read back what it encodes. An
/// error that it cannot read back ends the job as `ResultRefused`, at any
/// attempt. For a settlement, such an error declines the job, which stays
/// uncertain for an operator.
///
/// A node ends an answer only when it registers the same worker, version and
/// codec versions with an ending. `telemetry.unrunnable_jobs` reports answers
/// that a node cannot end. When no node can, use `admin.end_answered_in`. Where
/// consumers are polled by hand or not at all, call `admin.settle_due`. Test the
/// function itself with `grind/testing.ended`.
///
/// ```gleam
/// worker.responding("invoice.import", input:, output:, handle: import)
/// |> worker.with_error_codec(import_error_codec)
/// |> worker.with_ending(fn(transaction, job) {
///   pog.query("UPDATE imports SET set_aside = $2 WHERE id = $1")
///   |> pog.parameter(pog.int(ended.input(job)))
///   |> pog.parameter(pog.text(describe(ended.cause(job))))
///   |> pog.execute(on: transaction)
///   |> result.replace(Nil)
///   |> result.map_error(string.inspect)
/// })
/// ```
pub fn with_ending(
  worker: Worker(input, output, error),
  write: fn(pog.Connection, ended.Ended(input, error)) -> Result(Nil, String),
) -> Worker(input, output, error) {
  definition.Worker(
    ..worker,
    ending: Some(case worker.ending {
      None -> write
      Some(first) -> fn(transaction, ending) {
        use Nil <- result.try(first(transaction, ending))
        write(transaction, ending)
      }
    }),
  )
}

/// The worker's id.
pub fn id(worker: Worker(input, output, error)) -> String {
  worker.id
}

/// The worker's version.
pub fn version(worker: Worker(input, output, error)) -> String {
  worker.version
}

/// The job's id, the durable integer `job.id` returns at submit.
pub fn job_id(context: Context) -> Int {
  context.job_id
}

/// The current business attempt, from 1.
pub fn attempt(context: Context) -> Int {
  context.attempt
}

/// The job's attempt limit.
pub fn max_attempts(context: Context) -> Int {
  context.max_attempts
}

/// How many times this job has snoozed so far.
pub fn snooze_count(context: Context) -> Int {
  context.snooze_count
}

/// The queue the job runs in.
pub fn queue(context: Context) -> String {
  context.queue
}

/// The job's correlation: the one given with `job.with_correlation`, or one
/// Grind generated at submit. Pass it on to the packages the handler calls.
pub fn correlation(context: Context) -> Correlation {
  context.correlation
}

/// A selector that yields once a caller's `grind.cancel` of this job has
/// committed. Grind sees the cancellation at the attempt's next lease
/// renewal, within a third of the queue's lease. A handler that stops early
/// returns `Cancelled`; one that returns `Succeeded` anyway commits its
/// output, because its work is done.
pub fn cancellation(context: Context) -> process.Selector(Nil) {
  context.cancellation
}

/// When the handler will be stopped, if the worker has a timeout.
pub fn deadline(context: Context) -> Option(Timestamp) {
  context.deadline
}

/// The runtime's pool, the one `grind.connection` returns, for the
/// handler's own queries. A worker is defined before the runtime starts, so
/// this is how its handler reaches the shared pool. Queries on it run
/// under the application's `search_path`. It is not the attempt's
/// acknowledgement: a write commits on its own, so a handler that may run
/// twice writes idempotently.
pub fn connection(context: Context) -> pog.Connection {
  context.connection
}
