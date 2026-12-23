//// A job whose codec version this node does not register waits. A read names
//// both versions: `stored` is what the job holds, `registered` what the worker
//// declares. The handle of its submission still cancels it.

import gleam/option.{None, Some}
import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{int_codec, unique, with_runtime}
import grind/job
import grind/support/env.{queue_database_url, with_url}
import grind/testing
import grind/worker

pub fn postgres_a_job_with_an_old_codec_waits_and_can_be_cancelled_test() {
  use url <- with_url(queue_database_url())
  let id = unique("contract.codec")
  let queue = unique("contract-codec")
  let deployed = fn(output_version) {
    worker.new(
      id,
      input: int_codec(),
      output: int_codec() |> worker.with_codec_version(output_version),
      perform: fn(n) { Ok(n) },
    )
    |> worker.with_queue(queue)
  }
  let handle = {
    use jobs <- with_runtime(url, fn(config) {
      config
      |> grind.with_worker(deployed("old"))
      |> grind.without_consumers
    })
    let assert Ok(grind.Inserted(handle)) =
      grind.submit(jobs, job.new(deployed("old"), 1))
    handle
  }
  use jobs <- with_runtime(url, fn(config) {
    config |> grind.with_worker(deployed("new")) |> grind.without_consumers
  })
  let _ = testing.drain(jobs, queue:, limit: 1, within: duration.seconds(20))
  grind.state(jobs, handle) |> should.equal(Ok(job.Queued))

  let assert Error(error) = grind.bind(jobs, deployed("new"), job.id(handle))
  error
  |> should.equal(
    grind.CodecMismatch(job.OutputCodecMismatch(
      registered: "new",
      stored: "old",
    )),
  )
  grind.describe_read_error(error)
  |> should.equal("grind: the stored output codec version is old, not new")

  grind.cancel(jobs, handle) |> should.equal(Ok(grind.CancelledBeforeRun))
}

/// A worker that gets an error codec reads a job stored without one. The
/// missing version is `None`, so it is never taken for a version of that name.
pub fn postgres_a_missing_error_codec_is_not_a_version_test() {
  use url <- with_url(queue_database_url())
  let id = unique("contract.error")
  let queue = unique("contract-error")
  let plain =
    worker.new(id, input: int_codec(), output: int_codec(), perform: fn(n) {
      Ok(n)
    })
    |> worker.with_queue(queue)
  let with_error =
    plain
    |> worker.with_error_codec(int_codec() |> worker.with_codec_version("none"))
  use jobs <- with_runtime(url, fn(config) {
    config |> grind.with_worker(plain) |> grind.without_consumers
  })
  let assert Ok(grind.Inserted(handle)) = grind.submit(jobs, job.new(plain, 1))
  let assert Error(error) = grind.bind(jobs, with_error, job.id(handle))
  error
  |> should.equal(
    grind.CodecMismatch(job.ErrorCodecMismatch(
      registered: Some("none"),
      stored: None,
    )),
  )
  grind.describe_read_error(error)
  |> should.equal("grind: the stored error codec version is missing, not none")
}
