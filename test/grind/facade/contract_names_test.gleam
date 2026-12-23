//// A read error and an event about one incompatible job use the same names:
//// `stored` is what the job holds, `registered` what the worker declares.

import exception
import gleam/option.{None}
import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{int_codec, unique, with_runtime}
import grind/job
import grind/support/diagnostics
import grind/support/env.{queue_database_url, with_url}
import grind/support/observers.{detach}
import grind/telemetry
import grind/testing
import grind/worker

pub fn a_read_and_an_event_agree_on_codec_versions_test() {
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
  let #(events, attachment) =
    diagnostics.capture(telemetry.contract_mismatch_recorded(), fn(m) {
      m.ref.job_id == job.id(handle)
    })
  use <- exception.defer(fn() { detach(attachment) })

  use jobs <- with_runtime(url, fn(config) {
    config |> grind.with_worker(deployed("new")) |> grind.without_consumers
  })
  let _ = testing.drain(jobs, queue:, limit: 1, within: duration.seconds(20))

  grind.outcome(jobs, handle)
  |> should.equal(
    Ok(grind.Failed(
      grind.ContractMismatch,
      None,
      "stored output codec version old does not match registered version new",
    )),
  )
  let assert Error(error) = grind.bind(jobs, deployed("new"), job.id(handle))
  error
  |> should.equal(grind.CodecMismatch(
    kind: job.OutputCodec,
    registered: "new",
    stored: "old",
  ))
  grind.describe_read_error(error)
  |> should.equal("grind: the stored output codec version is old, not new")
  let assert Ok(#(_, metadata)) =
    diagnostics.await(events, fn(_) { True }, 5000)
  metadata.kind |> should.equal(job.OutputCodec)
  metadata.registered_version |> should.equal("new")
  metadata.stored_version |> should.equal("old")
}

pub fn a_read_names_the_registered_and_the_stored_worker_test() {
  use url <- with_url(queue_database_url())
  let id = unique("contract.worker")
  let deployed =
    worker.new(id, input: int_codec(), output: int_codec(), perform: fn(n) {
      Ok(n)
    })
    |> worker.with_queue(unique("contract-worker"))
    |> worker.with_version("old")
  use jobs <- with_runtime(url, fn(config) {
    config |> grind.with_worker(deployed) |> grind.without_consumers
  })
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(deployed, 1))

  let assert Error(error) =
    grind.bind(jobs, deployed |> worker.with_version("new"), job.id(handle))
  error
  |> should.equal(grind.WorkerMismatch(
    registered_id: id,
    registered_version: "new",
    stored_id: id,
    stored_version: "old",
  ))
  grind.describe_read_error(error)
  |> should.equal(
    "grind: the job belongs to worker " <> id <> " old, not " <> id <> " new",
  )
}
