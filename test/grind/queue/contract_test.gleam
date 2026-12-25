//// A node claims only jobs whose whole contract it registers: worker id,
//// worker version and codec versions.

import exception
import gleam/dynamic/decode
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
