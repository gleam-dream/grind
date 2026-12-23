//// A node claims only jobs whose whole contract it registers: worker id,
//// worker version and codec versions.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleeunit/should
import grind/internal/attempt
import grind/internal/consumer as queue
import grind/internal/job
import grind/internal/postgres
import grind/internal/registry
import grind/internal/worker
import grind/support/consumer.{manual_policy}
import grind/support/database.{with_database}
import grind/support/env.{queue_database_url, unique_test_run_id, with_url}
import grind/support/job_state.{wait_for_job_state}
import grind/telemetry
import pog
import sinal

/// A rolling deploy that changes a codec version. The node of the old release
/// used to end the job of the new one, which could have run it.
pub fn postgres_an_old_node_leaves_a_new_nodes_job_test() {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  let name = unique("rolling")
  let new = define(input: "2", output: "1", error: None)
  let assert Ok(handle) = postgres.submit(database, name, new, 1)

  let old = define(input: "1", output: "1", error: None)
  let assert Ok(consumer) =
    queue.start(database, registered(name, old), manual_policy())
  queue.process_one(consumer) |> should.equal(Ok(False))
  let assert Ok(_) = queue.stop(consumer)
  postgres.state(database, handle) |> should.equal(Ok(job.Queued))

  let assert Ok(consumer) =
    queue.start(database, registered(name, new), manual_policy())
  use <- exception.defer(fn() { queue.stop(consumer) })
  queue.process_one(consumer) |> should.equal(Ok(True))
  postgres.state(database, handle) |> should.equal(Ok(job.Succeeded))
}

/// Each part of the contract counts, and a missing error codec equals only a
/// missing one.
pub fn postgres_a_claim_compares_the_whole_contract_test() {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  let node = define(input: "1", output: "1", error: None)
  let typed = define(input: "1", output: "1", error: Some("1"))
  use #(admitted, node, claimed) <- list.each([
    #(node, node, True),
    #(typed, typed, True),
    #(define(input: "2", output: "1", error: None), node, False),
    #(define(input: "1", output: "2", error: None), node, False),
    #(typed, node, False),
    #(node, typed, False),
    #(define(input: "1", output: "1", error: Some("2")), typed, False),
  ])
  let name = unique("contract")
  let assert Ok(_) = postgres.submit(database, name, admitted, 1)
  let assert Ok(claim) =
    attempt.claim_one(database, name, registered(name, node), "owner", 30_000)
  option.is_some(claim) |> should.equal(claimed)
}

/// The jobs that wait are reported with their contract, and the queue goes on
/// with the others. A job that is not due yet, or that this node runs, is not
/// reported.
pub fn postgres_jobs_that_no_contract_matches_are_reported_test() {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  let name = unique("unclaimed")
  let node = define(input: "1", output: "1", error: None)
  let other = define(input: "1", output: "2", error: Some("3"))
  let assert Ok(later) = postgres.submit(database, name, other, 1)
  let assert Ok(_) =
    pog.query(
      "UPDATE grind_jobs SET available_at = clock_timestamp() + interval '1 hour' WHERE id = $1",
    )
    |> pog.parameter(pog.int(job.id_value(later)))
    |> pog.execute(on: postgres.connection(database))
  let assert Ok(first) = postgres.submit(database, name, other, 2)
  let assert Ok(second) = postgres.submit(database, name, other, 3)
  let assert Ok(runnable) = postgres.submit(database, name, node, 4)

  let reports = process.new_subject()
  let attachment =
    sinal.observe(telemetry.unrunnable_jobs(), fn(measurements, metadata) {
      case metadata.example.queue == name {
        True -> process.send(reports, #(measurements, metadata))
        False -> Nil
      }
    })
  use <- exception.defer(fn() {
    let _ = sinal.detach(attachment)
    Nil
  })
  let assert Ok(policy) = queue.default_policy() |> queue.validate_policy
  let assert Ok(consumer) =
    queue.start(database, registered(name, node), policy)
  use <- exception.defer(fn() { queue.stop(consumer) })

  let assert Ok(#(measurements, metadata)) =
    process.receive(reports, within: 5000)
  measurements |> should.equal(telemetry.UnrunnableJobsMeasurements(count: 2))
  metadata.work |> should.equal(telemetry.Unclaimed)
  metadata.example.job_id |> should.equal(job.id_value(first))
  metadata.example.worker_id |> should.equal("contract.worker")
  metadata.example.worker_version |> should.equal("v1")
  #(metadata.input_version, metadata.output_version, metadata.error_version)
  |> should.equal(#("1", "2", Some("3")))
  wait_for_job_state(database, runnable, job.Succeeded, 250)
  |> should.equal(True)
  list.each([later, first, second], fn(handle) {
    postgres.state(database, handle) |> should.equal(Ok(job.Queued))
  })
}

fn define(
  input input_version: String,
  output output_version: String,
  error error_version: Option(String),
) -> worker.Worker(Int, String, String) {
  let assert Ok(input) =
    worker.codec(input_version, worker.infallible(json.int), decode.int)
  let assert Ok(output) =
    worker.codec(output_version, worker.infallible(json.string), decode.string)
  let run = fn(n) { Ok(int.to_string(n)) }
  let assert Ok(definition) = case error_version {
    None -> worker.define("contract.worker", "v1", input, output, run)
    Some(version) -> {
      let assert Ok(error) =
        worker.codec(version, worker.infallible(json.string), decode.string)
      worker.define_with_error_codec(
        "contract.worker",
        "v1",
        input,
        output,
        error,
        run,
      )
    }
  }
  definition
}

fn registered(
  name: String,
  definition: worker.Worker(Int, String, String),
) -> registry.Registry {
  let assert Ok(workers) = registry.new(name)
  let assert Ok(workers) = registry.register(workers, definition)
  workers
}

fn unique(name: String) -> String {
  name <> "-" <> int.to_string(unique_test_run_id())
}
