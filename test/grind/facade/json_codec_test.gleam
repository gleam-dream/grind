//// `worker.json_codec`: a codec whose reader takes the stored JSON text.

import gleam/dynamic/decode
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None}
import gleam/result
import gleam/string
import gleam/time/duration
import grind
import grind/facade/support
import grind/job
import grind/support/env.{with_url}
import grind/testing
import grind/worker

type Order {
  Order(product: String, amount: Int)
}

@external(erlang, "grind_copy_size", "flat_bytes")
fn flat_bytes(term: a) -> Int

/// Refuses an amount below one with its own words, as a library that reads
/// text itself does.
fn read_order(text: String) -> Result(Order, String) {
  let decoder = {
    use product <- decode.field("product", decode.string)
    use amount <- decode.field("amount", decode.int)
    decode.success(Order(product:, amount:))
  }
  case json.parse(text, decoder) {
    Ok(Order(amount:, ..) as order) if amount > 0 -> Ok(order)
    Ok(_) -> Error("the amount must be positive")
    Error(_) -> Error("not an order")
  }
}

fn order_codec(
  read: fn(String) -> Result(Order, String),
) -> worker.Codec(Order) {
  worker.json_codec(
    encode: fn(order: Order) {
      Ok(
        json.object([
          #("product", json.string(order.product)),
          #("amount", json.int(order.amount)),
        ]),
      )
    },
    decode: read,
  )
}

fn doubling(
  read_input: fn(String) -> Result(Order, String),
  read_output: fn(String) -> Result(Order, String),
) -> worker.Worker(Order, Order, Nil) {
  worker.new(
    support.unique("json.codec"),
    input: order_codec(read_input),
    output: order_codec(read_output),
    perform: fn(order) { Ok(Order(..order, amount: order.amount * 2)) },
  )
  |> worker.with_queue(support.unique("json-codec"))
}

pub fn a_worker_runs_with_text_readers_test() {
  let worker = doubling(read_order, read_order)
  assert testing.perform(worker, Order("tea", 2))
    == Ok(worker.Succeeded(Order("tea", 4)))
}

pub fn a_refused_text_gives_the_reason_of_the_reader_test() {
  let worker = doubling(read_order, read_order)
  assert testing.perform(worker, Order("tea", 0))
    == Error(testing.InputUndecodable("the amount must be positive"))
  let refusing = doubling(read_order, fn(_) { Error("never read") })
  assert testing.perform(refusing, Order("tea", 2))
    == Error(testing.OutputRejected("never read"))
}

/// The reader gets the text that PostgreSQL returns, and that is not the text
/// that was encoded: `amount` is the shorter name and stands first.
pub fn a_reader_gets_the_stored_text_test() -> Nil {
  use url <- with_url(env.queue_database_url())
  let stored = "{\"amount\": 2, \"product\": \"tea\"}"
  let reads_stored_text = fn(text) {
    case text == stored {
      True -> read_order(text)
      False -> Error("another text: " <> text)
    }
  }
  let worker = doubling(reads_stored_text, read_order)
  use jobs <- support.with_runtime(url, grind.with_worker(_, worker))
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(worker, Order("tea", 2)))
  assert grind.await(jobs, handle, within: duration.seconds(10))
    == Ok(grind.Succeeded(Order("tea", 4)))
  Nil
}

pub fn a_refused_stored_value_names_the_reason_test() -> Nil {
  use url <- with_url(env.queue_database_url())
  let refuses_output = doubling(read_order, fn(_) { Error("written by hand") })
  use jobs <- support.with_runtime(url, grind.with_worker(_, refuses_output))
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(refuses_output, Order("tea", 2)))
  let assert Error(grind.UndecodableValue(reason)) =
    grind.await(jobs, handle, within: duration.seconds(10))
  assert reason == "written by hand"

  let assert Ok(grind.Inserted(refused)) =
    grind.submit(jobs, job.new(refuses_output, Order("tea", 0)))
  let assert Ok(grind.Failed(grind.RuntimeFailure, None, description)) =
    grind.await(jobs, refused, within: duration.seconds(10))
  assert string.contains(description, "the amount must be positive")
}

/// Grind copies the codec into each job's processes. The constructor adds
/// nothing to what the two functions hold.
pub fn the_codec_copies_as_little_as_its_functions_test() {
  let rows = list.map(list.repeat(0, 1000), int.to_string)
  let read = fn(text) {
    read_order(text) |> result.map(fn(order) { #(order, list.length(rows)).0 })
  }
  let functions = flat_bytes(read)
  assert functions > 10_000
  assert flat_bytes(order_codec(read)) < functions + 200
  assert flat_bytes(order_codec(read_order)) < 200
}
