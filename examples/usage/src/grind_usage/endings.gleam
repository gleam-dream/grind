//// Writing the application's own rows in the transaction that ends a job
//// without success, so a row is set aside exactly when its job is.

import gleam/dynamic/decode
import gleam/io
import gleam/json
import gleam/option.{Some}
import gleam/result
import gleam/string
import gleam/time/duration
import grind
import grind/ended
import grind/job
import grind/testing
import grind/worker
import grind_usage/support
import pog

fn id() -> worker.Codec(Int) {
  worker.codec(worker.infallible(json.int), decode.int)
}

fn text() -> worker.Codec(String) {
  worker.codec(worker.infallible(json.string), decode.string)
}

// snips-start: describe-cause
fn describe(cause: ended.Cause(String)) -> String {
  case cause {
    ended.BudgetExhausted(error)
    | ended.RetryDeclined(error)
    | ended.SettledAsFailed(error:, ..) -> error
    ended.SnoozeLimitReached(reason:, ..)
    | ended.ResultRefused(reason)
    | ended.Discarded(reason)
    | ended.Cancelled(ended.ByHandler(reason)) -> reason
    ended.Cancelled(ended.ByCaller) -> "cancelled"
  }
}

// snips-end: describe-cause

fn set_aside(
  imports: String,
) -> fn(pog.Connection, ended.Ended(Int, String)) -> Result(Nil, String) {
  // snips-start: set-aside
  fn(transaction, job) {
    pog.query("UPDATE " <> imports <> " SET set_aside = $2 WHERE id = $1")
    |> pog.parameter(pog.int(ended.input(job)))
    |> pog.parameter(pog.text(describe(ended.cause(job))))
    |> pog.execute(on: transaction)
    |> result.replace(Nil)
    |> result.map_error(string.inspect)
  }
  // snips-end: set-aside
}

fn import_invoice(
  queue: String,
  imports: String,
) -> worker.Worker(Int, Int, String) {
  // snips-start: declare-ending
  worker.responding(
    "invoice.import",
    input: id(),
    output: id(),
    handle: fn(_context, _id) { worker.Discarded("the invoice has no lines") },
  )
  |> worker.with_error_codec(text())
  |> worker.with_ending(set_aside(imports))
  // snips-end: declare-ending
  |> worker.with_queue(queue)
}

pub fn run(url: String) -> Nil {
  let imports = support.identifier("usage_imports")
  let import_invoice = import_invoice(support.unique("imports"), imports)
  use jobs <- support.with_grind(url, grind.with_worker(_, import_invoice))
  let db = grind.connection(jobs)
  let assert Ok(_) =
    pog.query(
      "CREATE TABLE " <> imports <> " (id bigint PRIMARY KEY, set_aside text)",
    )
    |> pog.execute(on: db)
  let assert Ok(_) =
    pog.query("INSERT INTO " <> imports <> " (id) VALUES (7), (8)")
    |> pog.execute(on: db)

  // The job ends discarded and its row is set aside in one commit.
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(import_invoice, 7))
  let assert Ok(grind.Discarded(_)) =
    grind.await(jobs, handle, within: duration.seconds(10))
  let assert Some("the invoice has no lines") = reason(db, imports, 7)

  // The function alone, in a test's own transaction.
  let job =
    testing.ended(
      job_id: 1,
      input: 8,
      attempt: 20,
      cause: ended.BudgetExhausted("the provider refused the file"),
    )
  let assert Ok(Nil) = pog.transaction(db, set_aside(imports)(_, job))
  let assert Some("the provider refused the file") = reason(db, imports, 8)

  io.println("endings: a discarded import set its row aside")
}

fn reason(db: pog.Connection, imports: String, id: Int) {
  let assert Ok(returned) =
    pog.query("SELECT set_aside FROM " <> imports <> " WHERE id = $1")
    |> pog.parameter(pog.int(id))
    |> pog.returning(decode.field(
      0,
      decode.optional(decode.string),
      decode.success,
    ))
    |> pog.execute(on: db)
  let assert [reason] = returned.rows
  reason
}
