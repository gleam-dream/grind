//// Which waiting jobs a runtime reports as ones that it cannot run
//// (`telemetry.unrunnable_jobs`), and that the report disturbs nothing. Each
//// test has a schema of its own, because the report covers the whole schema.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/static_supervisor
import gleam/string
import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{int_codec, unique, with_runtime}
import grind/internal/due.{Contract}
import grind/internal/postgres
import grind/internal/unrunnable
import grind/job
import grind/support/diagnostics
import grind/support/env.{queue_database_url, with_url}
import grind/support/observers.{detach}
import grind/telemetry.{UnrunnableJobsMeasurements, UnrunnableJobsMetadata}
import grind/worker
import pog

pub fn facade_a_contract_behind_many_foreign_jobs_is_reported_test() {
  use queue, reported <- reports(fn(jobs, queue) {
    submit(jobs, list.repeat(job.new(define("foreign", queue, "1"), 1), 1200))
    submit(jobs, [job.new(define("mine", queue, "old"), 1)])
  })
  reported
  |> list.map(summary)
  |> should.equal([
    #(queue, "foreign", "1", 1200),
    #(queue, "mine", "old", 1),
  ])
}

pub fn facade_a_queue_without_a_worker_here_is_reported_test() {
  use queue, reported <- reports(fn(jobs, queue) {
    submit(jobs, [job.new(define("mine", queue <> "-gone", "1"), 1)])
  })
  reported
  |> list.map(summary)
  |> should.equal([#(queue <> "-gone", "mine", "1", 1)])
}

/// The one whose oldest job waits longest comes first.
pub fn facade_each_contract_has_its_own_report_test() {
  use queue, reported <- reports(fn(jobs, queue) {
    submit(jobs, [
      job.new(
        define("mine", queue, "old") |> worker.with_error_codec(int_codec()),
        1,
      ),
    ])
    submit(jobs, [
      job.new(define("mine", queue, "older"), 1),
      job.new(define("mine", queue, "older"), 2),
    ])
  })
  let assert [#(first, old), #(second, older)] = reported
  old
  |> should.equal(UnrunnableJobsMetadata(
    work: telemetry.Unclaimed,
    queue:,
    worker_id: "mine",
    worker_version: "1",
    input_version: "old",
    output_version: "1",
    error_version: Some("1"),
  ))
  older
  |> should.equal(
    UnrunnableJobsMetadata(..old, input_version: "older", error_version: None),
  )
  #(first.count, first.contracts) |> should.equal(#(1, 2))
  #(second.count, second.contracts) |> should.equal(#(2, 2))
  { first.oldest_due_age_ms >= second.oldest_due_age_ms } |> should.be_true
}

/// A flood of contracts does not become a flood of events, and the event says
/// that some are left out.
pub fn facade_the_number_of_reports_is_bounded_test() {
  use queue, reported <- reports(fn(jobs, queue) {
    submit(jobs, [job.new(define("mine", queue, "first"), 1)])
    submit(
      jobs,
      list.repeat(Nil, 119)
        |> list.index_map(fn(_, index) {
          job.new(define("mine", queue, "flood-" <> int.to_string(index)), 1)
        }),
    )
  })
  list.length(reported) |> should.equal(100)
  let assert [#(measurements, _), ..] = reported
  measurements.contracts |> should.equal(120)
  reported
  |> list.map(summary)
  |> list.first
  |> should.equal(Ok(#(queue, "mine", "first", 1)))
}

pub fn facade_a_job_that_runs_here_or_is_not_due_is_not_reported_test() {
  use _queue, reported <- reports(fn(jobs, queue) {
    submit(jobs, [
      job.new(define("mine", queue, "1"), 1),
      job.new(define("mine", queue, "old"), 1)
        |> job.after(duration.seconds(3600)),
    ])
  })
  reported |> should.equal([])
}

/// Only submits and reads. It still says that jobs wait which it cannot run.
pub fn facade_a_runtime_without_consumers_reports_test() {
  use url <- with_url(queue_database_url())
  let #(schema, queue) = names()
  use reported <- observed(queue)
  let work = define("mine", queue, "1")
  let configure = fn(config) {
    config
    |> grind.with_schema(schema)
    |> grind.with_worker(work)
    |> grind.without_consumers
  }
  with_runtime(url, configure, submit(_, [job.new(work, 1)]))
  let _ = collect(reported)
  use _jobs <- with_runtime(url, configure)
  collect(reported)
  |> list.map(summary)
  |> should.equal([#(queue, "mine", "1", 1)])
}

/// The lock stops the second statement of the report, which reads a table that
/// a claim does not read. Every report then ends at the storage deadline.
pub fn facade_a_report_that_hangs_and_fails_leaves_claims_going_test() {
  use url <- with_url(queue_database_url())
  let #(schema, queue) = names()
  let work = define("mine", queue, "1")
  let configure = fn(config) {
    config
    |> grind.with_schema(schema)
    |> grind.with_statement_deadline(duration.milliseconds(1500))
    |> grind.with_unique_lock_wait(duration.milliseconds(100))
  }
  use holder <- with_runtime(url, configure)
  let database = grind.connection(holder)
  let assert Ok(Nil) = {
    use locked <- pog.transaction(database)
    let table = schema <> ".grind_job_resolutions"
    let assert Ok(_) =
      pog.query("LOCK TABLE " <> table <> " IN ACCESS EXCLUSIVE MODE")
      |> pog.execute(on: locked)
    use jobs <- with_runtime(url, fn(config) {
      configure(config) |> grind.with_worker(work)
    })
    wait_until(fn() { waiting_readers(locked, table) >= 1 })
    let run = fn() {
      let assert Ok(admission) = grind.submit(jobs, job.new(work, 1))
      grind.await(
        jobs,
        grind.handle(admission),
        within: duration.milliseconds(5000),
      )
      |> should.equal(Ok(grind.Succeeded(1)))
    }
    run()
    wait_until(fn() { waiting_readers(locked, table) == 0 })
    run()
    Ok(Nil)
  }
  Nil
}

/// A report that takes longer than the interval is not joined by another one,
/// and the reports go on after the failed ones.
pub fn postgres_reports_do_not_pile_up_and_go_on_after_a_failure_test() {
  use url <- with_url(queue_database_url())
  let #(schema, queue) = names()
  use reported <- observed(queue)
  with_runtime(
    url,
    grind.with_schema(_, schema),
    submit(_, [
      job.new(define("mine", queue, "1"), 1),
    ]),
  )
  let assert Ok(settings) =
    postgres.settings(url)
    |> postgres.with_schema(schema)
    |> postgres.with_statement_deadline(1500)
    |> postgres.with_unique_lock_wait(100)
    |> postgres.validate
  let assert Ok(database) = postgres.start(settings)
  use <- exception.defer(fn() { postgres.close(database) })
  let accepted =
    unrunnable.Accepted(
      runs: [#("another queue", Contract("mine", "1", "1", "1", None))],
      endings: [],
      settlements: [],
    )
  let table = schema <> ".grind_jobs"
  let assert Ok(supervisor) = {
    use locked <- pog.transaction(postgres.connection(database))
    let assert Ok(_) =
      pog.query("LOCK TABLE " <> table <> " IN ACCESS EXCLUSIVE MODE")
      |> pog.execute(on: locked)
    let assert Ok(supervisor) =
      static_supervisor.new(static_supervisor.OneForOne)
      |> static_supervisor.add(unrunnable.supervised(
        fn() { Ok(database) },
        accepted,
        1,
      ))
      |> static_supervisor.start
    wait_until(fn() { waiting_readers(locked, table) == 1 })
    // Longer than the deadline, so the first report fails. PostgreSQL needs up
    // to 200 ms to end a statement that Grind gave up, next to the new one.
    list.repeat(Nil, 40)
    |> list.each(fn(_) {
      { waiting_readers(locked, table) <= 2 } |> should.be_true
      process.sleep(50)
    })
    process.receive(reported, within: 0) |> should.equal(Error(Nil))
    Ok(supervisor)
  }
  let assert Ok(#(measurements, _)) = process.receive(reported, within: 5000)
  measurements.count |> should.equal(1)
  process.unlink(supervisor.pid)
  process.send_exit(supervisor.pid)
}

/// Fills a new schema from one node, then starts a node that runs the worker
/// `mine` with the input codec `1` in one queue. Passes that queue and what the
/// second node reports.
fn reports(
  fill: fn(grind.Grind, String) -> Nil,
  check: fn(String, List(Report)) -> Nil,
) -> Nil {
  use url <- with_url(queue_database_url())
  let #(schema, queue) = names()
  with_runtime(url, grind.with_schema(_, schema), fill(_, queue))
  use reported <- observed(queue)
  use _jobs <- with_runtime(url, fn(config) {
    config
    |> grind.with_schema(schema)
    |> grind.with_worker(define("mine", queue, "1"))
  })
  check(queue, collect(reported))
}

type Report =
  #(telemetry.UnrunnableJobsMeasurements, telemetry.UnrunnableJobsMetadata)

fn names() -> #(String, String) {
  let schema = "unrunnable_" <> int.to_string(env.unique_test_run_id())
  #(schema, unique("unrunnable"))
}

fn observed(queue: String, run: fn(process.Subject(Report)) -> Nil) -> Nil {
  let #(reported, attachment) =
    diagnostics.capture(telemetry.unrunnable_jobs(), fn(contract) {
      string.starts_with(contract.queue, queue)
    })
  use <- exception.defer(fn() { detach(attachment) })
  run(reported)
}

fn collect(reported: process.Subject(Report)) -> List(Report) {
  case process.receive(reported, within: 1000) {
    Error(Nil) -> []
    Ok(report) -> [report, ..collect(reported)]
  }
}

fn summary(report: Report) -> #(String, String, String, Int) {
  let #(UnrunnableJobsMeasurements(count:, ..), contract) = report
  #(contract.queue, contract.worker_id, contract.input_version, count)
}

/// How many sessions wait for a lock on `table`.
fn waiting_readers(connection: pog.Connection, table: String) -> Int {
  let assert Ok(pog.Returned(rows: [count], ..)) =
    pog.query(
      "SELECT count(*) FROM pg_locks WHERE relation = $1::text::regclass AND NOT granted",
    )
    |> pog.parameter(pog.text(table))
    |> pog.returning(decode.field(0, decode.int, decode.success))
    |> pog.execute(on: connection)
  count
}

fn wait_until(holds: fn() -> Bool) -> Nil {
  wait(holds, 250)
}

fn wait(holds: fn() -> Bool, checks: Int) -> Nil {
  case holds() {
    True -> Nil
    False -> {
      { checks > 0 } |> should.be_true
      process.sleep(20)
      wait(holds, checks - 1)
    }
  }
}

fn submit(jobs: grind.Grind, batch: List(job.Job(Int, Int, Int))) -> Nil {
  let assert Ok(_) = grind.submit_many(jobs, batch)
  Nil
}

fn define(
  id: String,
  queue: String,
  input_version: String,
) -> worker.Worker(Int, Int, Int) {
  worker.new(
    id,
    input: int_codec() |> worker.with_codec_version(input_version),
    output: int_codec(),
    perform: Ok,
  )
  |> worker.with_queue(queue)
}
