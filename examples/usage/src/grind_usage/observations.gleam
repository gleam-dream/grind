//// Observations: attach to Grind's Sinal descriptors with plain
//// `sinal.observe`. Events are best-effort, so outcomes are read from the
//// durable rows, never from an event.

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/io
import gleam/json
import gleam/option.{None, Some}
import gleam/result
import gleam/time/duration
import grind
import grind/admin
import grind/job
import grind/telemetry
import grind/worker
import grind_usage/support
import sinal
import sinal/correlation

fn amount() -> worker.Codec(Int) {
  worker.codec(worker.infallible(json.int), decode.int)
}

pub fn run(url: String) -> Nil {
  let double =
    worker.new(
      support.unique("observed.double"),
      input: amount(),
      output: amount(),
      perform: fn(value) { Ok(value * 2) },
    )
    |> worker.with_queue(support.unique("observed"))

  // snips-start: observe
  let acknowledged = process.new_subject()
  let capacity = process.new_subject()
  // A lifecycle event: one committed disposition for one claimed attempt.
  let ack_handler =
    sinal.observe(telemetry.acknowledged(), fn(_measurements, metadata) {
      case metadata.ref.queue == double.queue {
        True -> process.send(acknowledged, metadata)
        False -> Nil
      }
    })
  // snips-end: observe
  // A diagnostic event: the coordinator's local capacity ledger.
  let capacity_handler =
    sinal.observe(telemetry.capacity(), fn(measurements, metadata) {
      case metadata.queue.queue == double.queue {
        True -> process.send(capacity, measurements)
        False -> Nil
      }
    })

  use jobs <- support.with_grind(url, grind.with_worker(_, double))
  let assert Ok(order) = correlation.from_string(support.unique("order"))
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(double, 4) |> job.with_correlation(order))
  let assert Ok(grind.Succeeded(8)) =
    grind.await(jobs, handle, within: duration.seconds(10))

  let assert Ok(ack) = process.receive(acknowledged, 5000)
  let assert True = ack.ref.correlation == order
  let assert job.Succeeded = ack.committed_state
  let assert telemetry.Replied = ack.confirmation

  let assert Ok(initial) = process.receive(capacity, 5000)
  let assert 10 = initial.maximum

  let _ = sinal.detach(ack_handler)
  let _ = sinal.detach(capacity_handler)
  unclaimed(url)
  io.println("observations: acknowledged and capacity events observed")
}

/// A job of a codec version that no worker declares any more, whose handle is
/// lost. The event has what is needed to cancel it.
fn unclaimed(url: String) -> Nil {
  let queue = support.unique("unclaimed")
  let id = support.unique("observed.renamed")
  let work = fn(output_version) {
    worker.new(
      id,
      input: amount(),
      output: amount() |> worker.with_codec_version(output_version),
      perform: Ok,
    )
    |> worker.with_error_codec(amount())
    |> worker.with_queue(queue)
  }
  let reports = process.new_subject()
  let handler =
    sinal.observe(telemetry.unrunnable_jobs(), fn(_measurements, waiting) {
      case waiting.queue == queue {
        True -> process.send(reports, waiting)
        False -> Nil
      }
    })
  let assert Ok(admission) =
    support.with_grind(url, fn(config) { config }, grind.submit(
      _,
      job.new(work("1"), 4),
    ))
  // A runtime reports when it starts, and then once a minute.
  use jobs <- support.with_grind(url, grind.with_worker(_, work("2")))
  let assert Ok(waiting) = process.receive(reports, 5000)
  let assert Ok([summary]) =
    admin.list(jobs, admin.query(limit: 100) |> admin.in_queue(waiting.queue))
  let assert Ok(grind.CancelledBeforeRun) =
    cancel_unclaimed(jobs, waiting, summary.id)
  let assert Ok(job.Cancelled) = grind.state(jobs, grind.handle(admission))
  let _ = sinal.detach(handler)
  Nil
}

// snips-start: cancel-unclaimed
fn cancel_unclaimed(
  jobs: grind.Grind,
  contract: telemetry.UnrunnableJobsMetadata,
  job_id: Int,
) -> Result(grind.CancelResult, String) {
  let codec = fn(version) {
    worker.codec(fn(_) { Error("never written") }, decode.dynamic)
    |> worker.with_codec_version(version)
  }
  // It never runs. `bind` refuses a job of another contract.
  let stand_in =
    worker.new(
      contract.worker_id,
      input: codec(contract.input_version),
      output: codec(contract.output_version),
      perform: Ok,
    )
    |> worker.with_version(contract.worker_version)
  let stand_in = case contract.error_version {
    Some(version) -> worker.with_error_codec(stand_in, codec(version))
    None -> stand_in
  }
  use handle <- result.try(
    grind.bind(jobs, stand_in, job_id)
    |> result.map_error(grind.describe_read_error),
  )
  grind.cancel(jobs, handle) |> result.map_error(grind.describe_cancel_error)
}
// snips-end: cancel-unclaimed
