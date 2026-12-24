//// A job whose codec versions no worker registers any more, through the public
//// API: it waits, it keeps its unique key, and a caller can cancel it.

import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{int_codec, unique, with_runtime}
import grind/job
import grind/support/env.{queue_database_url, with_url}
import grind/testing
import grind/unique as uniqueness
import grind/worker

/// The full-input key holds the version of the input codec, not of the output
/// codec. So the new submission meets the old job, which nothing runs.
pub fn facade_a_waiting_job_keeps_its_unique_key_until_it_is_cancelled_test() {
  use url <- with_url(queue_database_url())
  let id = unique("waiting.unique")
  let queue = unique("waiting-unique")
  let submission = fn(output_version) {
    job.new(define(id, queue, output_version), 1)
    |> job.unique(uniqueness.policy(
      uniqueness.full_input(),
      uniqueness.while_retained(),
    ))
  }
  use jobs <- with_runtime(url, fn(config) {
    config
    |> grind.with_worker(define(id, queue, "new"))
    |> grind.without_consumers
  })
  let drain = fn() {
    testing.drain(jobs, queue:, limit: 5, within: duration.seconds(10))
  }
  let assert Ok(grind.Inserted(old)) = grind.submit(jobs, submission("old"))
  let assert Ok(grind.Existing(conflict)) =
    grind.submit(jobs, submission("new"))
  conflict.job_id |> should.equal(job.id(old))
  conflict.state |> should.equal(job.Queued)
  drain() |> should.equal(Ok(0))

  grind.cancel(jobs, conflict.handle)
  |> should.equal(Ok(grind.CancelledBeforeRun))
  let assert Ok(grind.Inserted(new)) = grind.submit(jobs, submission("new"))
  drain() |> should.equal(Ok(1))
  grind.outcome(jobs, new) |> should.equal(Ok(grind.Succeeded(1)))
}

fn define(
  id: String,
  queue: String,
  output_version: String,
) -> worker.Worker(Int, Int, Nil) {
  worker.new(
    id,
    input: int_codec(),
    output: int_codec() |> worker.with_codec_version(output_version),
    perform: Ok,
  )
  |> worker.with_queue(queue)
}
