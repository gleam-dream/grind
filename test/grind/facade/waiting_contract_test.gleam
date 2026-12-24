//// A job whose codec versions no worker registers any more, through the public
//// API: it waits, it keeps its unique key, and a caller can cancel it. A server
//// before 0.5.0 ended it instead, and that ending can still be read.

import gleam/option.{None}
import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{int_codec, unique, with_runtime}
import grind/job
import grind/support/env.{queue_database_url, with_url}
import grind/testing
import grind/unique as uniqueness
import grind/worker
import pog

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

/// Writes the row that a server before 0.5.0 left.
pub fn facade_a_stored_contract_mismatch_is_read_test() {
  use url <- with_url(queue_database_url())
  let queue = unique("waiting-mismatch")
  let work = define(unique("waiting.mismatch"), queue, "new")
  let description =
    "stored output codec version old does not match registered version new"
  use jobs <- with_runtime(url, fn(config) {
    config |> grind.with_worker(work) |> grind.without_consumers
  })
  let assert Ok(grind.Inserted(handle)) = grind.submit(jobs, job.new(work, 1))
  let assert Ok(pog.Returned(count: 1, ..)) =
    pog.query(
      "UPDATE grind_jobs SET state = 'contract_mismatch', failure_description = $2, finished_at = clock_timestamp() WHERE id = $1",
    )
    |> pog.parameter(pog.int(job.id(handle)))
    |> pog.parameter(pog.text(description))
    |> pog.execute(on: grind.connection(jobs))

  grind.state(jobs, handle) |> should.equal(Ok(job.ContractMismatch))
  grind.outcome(jobs, handle)
  |> should.equal(Ok(grind.Failed(grind.ContractMismatch, None, description)))
  grind.cancel(jobs, handle)
  |> should.equal(Ok(grind.AlreadyFinished(job.ContractMismatch)))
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
