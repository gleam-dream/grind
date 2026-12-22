//// Cancellation requested while a handler runs, read through the public
//// API: a returned success and a refused result keep their outcome, and a
//// retryable failure ends cancelled with no further attempt (ADR-0024).
//// The acknowledgement receipt behind these results is in
//// `grind/queue/cancellation_test`.

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/option.{None}
import gleam/time/duration
import gleeunit/should
import grind
import grind/admin
import grind/facade/support
import grind/job
import grind/support/env
import grind/worker
import pog

pub fn facade_success_after_cancellation_keeps_its_output_test() -> Nil {
  case env.queue_database_url() {
    Error(Nil) -> Nil
    Ok(url) -> {
      let running = process.new_subject()
      let succeeding =
        worker.new(
          support.unique("cancel.success"),
          input: support.int_codec(),
          output: support.int_codec(),
          perform: fn(n) {
            wait_for_release(running)
            Ok(n * 10)
          },
        )
        |> worker.with_queue(support.unique("cancel-success"))
      use jobs <- support.with_runtime(url, grind.with_worker(_, succeeding))
      let assert Ok(grind.Inserted(handle)) =
        grind.submit(jobs, job.new(succeeding, 4))
      cancel_while_running(jobs, handle, running)

      grind.await(jobs, handle, within: duration.seconds(10))
      |> should.equal(Ok(grind.Succeeded(40)))
      grind.outcome(jobs, handle) |> should.equal(Ok(grind.Succeeded(40)))
      grind.cancel(jobs, handle)
      |> should.equal(Ok(grind.AlreadyFinished(job.Succeeded)))
      only_attempt(jobs, succeeding.queue, job.Succeeded)
    }
  }
}

pub fn facade_refused_output_after_cancellation_is_runtime_failed_test() -> Nil {
  case env.queue_database_url() {
    Error(Nil) -> Nil
    Ok(url) -> {
      let running = process.new_subject()
      let refusing =
        worker.new(
          support.unique("cancel.refused"),
          input: support.int_codec(),
          output: worker.codec(fn(_) { Error("output refused") }, decode.int),
          perform: fn(n) {
            wait_for_release(running)
            Ok(n)
          },
        )
        |> worker.with_queue(support.unique("cancel-refused"))
      use jobs <- support.with_runtime(url, grind.with_worker(_, refusing))
      let assert Ok(grind.Inserted(handle)) =
        grind.submit(jobs, job.new(refusing, 5))
      cancel_while_running(jobs, handle, running)

      let refused =
        grind.Failed(
          grind.RuntimeFailure,
          None,
          "output codec rejected the handler's output: output refused",
        )
      grind.await(jobs, handle, within: duration.seconds(10))
      |> should.equal(Ok(refused))
      grind.outcome(jobs, handle) |> should.equal(Ok(refused))
      grind.cancel(jobs, handle)
      |> should.equal(Ok(grind.AlreadyFinished(job.RuntimeFailed)))
      only_attempt(jobs, refusing.queue, job.RuntimeFailed)
    }
  }
}

pub fn facade_retryable_failure_after_cancellation_ends_cancelled_test() -> Nil {
  case env.queue_database_url() {
    Error(Nil) -> Nil
    Ok(url) -> {
      let running = process.new_subject()
      let failing =
        worker.new(
          support.unique("cancel.retryable"),
          input: support.int_codec(),
          output: support.int_codec(),
          perform: fn(n) {
            wait_for_release(running)
            Error(n)
          },
        )
        |> worker.with_queue(support.unique("cancel-retryable"))
        |> worker.with_max_attempts(5)
      use jobs <- support.with_runtime(url, grind.with_worker(_, failing))
      let assert Ok(grind.Inserted(handle)) =
        grind.submit(jobs, job.new(failing, 6))
      cancel_while_running(jobs, handle, running)

      grind.await(jobs, handle, within: duration.seconds(10))
      |> should.equal(Ok(grind.Cancelled("cancelled by caller")))
      grind.outcome(jobs, handle)
      |> should.equal(Ok(grind.Cancelled("cancelled by caller")))
      grind.cancel(jobs, handle) |> should.equal(Ok(grind.AlreadyCancelled))
      // The failure did not schedule a retry: the one attempt is the last.
      only_attempt(jobs, failing.queue, job.Cancelled)
    }
  }
}

/// Tells the test the handler is running, then waits for it to be released.
fn wait_for_release(running: process.Subject(process.Subject(Nil))) -> Nil {
  let release = process.new_subject()
  process.send(running, release)
  let _ = process.receive(release, within: 10_000)
  Nil
}

/// Requests cancellation while the job's handler is executing, then lets
/// the handler return.
fn cancel_while_running(
  jobs: grind.Grind,
  handle: job.JobHandle(input, output, error),
  running: process.Subject(process.Subject(Nil)),
) -> Nil {
  let assert Ok(release) = process.receive(running, within: 10_000)
  grind.cancel(jobs, handle) |> should.equal(Ok(grind.CancellationRequested))
  process.send(release, Nil)
}

/// The queue holds one job, finished in `state` after a single attempt, and
/// its cancellation request is cleared.
fn only_attempt(jobs: grind.Grind, queue: String, state: job.State) -> Nil {
  let assert Ok([summary]) =
    admin.list(jobs, admin.query(limit: 10) |> admin.in_queue(queue))
  summary.state |> should.equal(state)
  summary.attempt |> should.equal(1)
  let assert Ok(request) =
    pog.query(
      "SELECT cancel_requested_at IS NULL FROM grind_jobs WHERE queue = $1",
    )
    |> pog.parameter(pog.text(queue))
    |> pog.returning(decode.at([0], decode.bool))
    |> pog.execute(on: grind.connection(jobs))
  request.rows |> should.equal([True])
}
