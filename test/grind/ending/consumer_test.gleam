//// A worker's ending function under a running queue: what a refusal costs,
//// where a lasting one leaves the job, and what a shutdown or a crash of
//// the queue does while the function runs.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/time/duration
import gleeunit/should
import grind
import grind/abandoned
import grind/ended
import grind/ending/support.{
  count_rows, count_rows_in, drain, insert_row, is_repaired, repair, rows_table,
  string_codec, unique, with_database,
}
import grind/facade/support as facade
import grind/internal/postgres
import grind/internal/runtime
import grind/job
import grind/queue
import grind/support/diagnostics
import grind/support/env.{queue_database_url}
import grind/support/observers.{detach}
import grind/telemetry
import grind/worker
import pog

/// The shortest lease the storage deadline allows: the attempt retries a
/// refused ending every two seconds.
const lease_ms = 6000

pub fn facade_a_refused_ending_does_not_run_the_handler_again_test() {
  use observer <- with_database
  let queue_name = unique("ending-refused-once")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let refusing =
    discarding(queue_name, runs)
    |> worker.with_ending(fn(transaction, ending) {
      let assert Ok(Nil) = insert_row(transaction, table, ended.job_id(ending))
      case is_repaired(transaction, table) {
        True -> Ok(Nil)
        False -> Error("the import is locked")
      }
    })
  let #(failures, attachment) =
    diagnostics.capture(telemetry.ending_failed(), fn(metadata) {
      metadata.context.ref.queue == queue_name
    })
  use <- exception.defer(fn() { detach(attachment) })
  use jobs, id <- running(refusing, grace_ms: 1000)

  let assert Ok(_) = process.receive(failures, within: 10_000)
  stored_state(observer, id) |> should.equal("executing")
  count_rows(observer, table) |> should.equal(0)
  repair(observer, table)

  await_state(observer, id, "discarded", 10_000)
  let _ = grind.stop(jobs)
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> list.length |> should.equal(1)
}

/// A job submitted on the ending's transaction commits with the ending. The
/// refused run submitted one too, and that one is gone.
pub fn facade_a_job_submitted_from_the_ending_runs_once_test() {
  use observer <- with_database
  let queue_name = unique("ending-follow-up")
  let table = rows_table(observer, queue_name)
  let told = process.new_subject()
  let submitted = process.new_subject()
  let tell =
    worker.new(
      "ending.tell",
      input: string_codec(),
      output: string_codec(),
      perform: fn(reason) {
        process.send(told, reason)
        Ok(reason)
      },
    )
    |> worker.with_queue(queue_name)
  let name = process.new_name("ending_follow_up_grind")
  let jobs = grind.named(name)
  let ending =
    discarding(queue_name, process.new_subject())
    |> worker.with_ending(fn(transaction, ending) {
      case
        grind.submit_in(jobs, transaction, job.new(tell, ended.reason(ending)))
      {
        Error(error) -> Error(grind.describe_submit_error(error))
        Ok(_) -> {
          process.send(submitted, Nil)
          case is_repaired(transaction, table) {
            True -> insert_row(transaction, table, ended.job_id(ending))
            False -> Error("the import is locked")
          }
        }
      }
    })
  let assert Ok(url) = queue_database_url()
  let assert Ok(_) =
    grind.start(
      grind.new(facade.pool_config(url))
        |> facade.fast
        |> grind.with_worker(ending)
        |> grind.with_worker(tell)
        |> grind.with_queue(
          queue.new(queue_name)
          |> queue.with_lease(duration.milliseconds(lease_ms))
          |> queue.with_poll_interval(duration.milliseconds(100)),
        )
        |> grind.with_startup_migration,
      name,
    )
  use <- exception.defer(fn() { grind.stop(jobs) })
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(ending, "import 12"))

  let assert Ok(Nil) = process.receive(submitted, within: 10_000)
  process.receive(told, within: 500) |> should.equal(Error(Nil))
  repair(observer, table)

  process.receive(told, within: 10_000)
  |> should.equal(Ok("nothing to import"))
  stored_state(observer, job.id(handle)) |> should.equal("discarded")
  count_rows(observer, table) |> should.equal(1)
  process.receive(told, within: 500) |> should.equal(Error(Nil))
}

/// The job is held for its result to be settled, although the handler
/// discarded it.
pub fn facade_a_lasting_refusal_reaches_the_settlement_test() {
  use observer <- with_database
  let queue_name = unique("ending-refused-hold")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let causes = process.new_subject()
  let refusing =
    discarding(queue_name, runs)
    |> worker.with_ending(refuse(table))
    |> worker.with_settlement(fn(_, held) {
      process.send(causes, abandoned.cause(held))
      Ok(worker.LeaveUncertain("the import could not be set aside"))
    })
  use jobs, id <- running(refusing, grace_ms: 1000)

  process.receive(causes, within: 40_000)
  |> should.equal(Ok(abandoned.LeaseExpired))
  let _ = grind.stop(jobs)

  stored_state(observer, id) |> should.equal("uncertain")
  count_rows(observer, table) |> should.equal(0)
  drain(runs) |> list.length |> should.equal(1)
}

pub fn facade_a_lasting_refusal_replays_the_handler_then_holds_test() {
  use observer <- with_database
  let queue_name = unique("ending-refused-replay")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let refusing =
    discarding(queue_name, runs)
    |> worker.with_abandonment(worker.ReplayAfterLeaseExpiry(max_replays: 1))
    |> worker.with_ending(refuse(table))
  use jobs, id <- running(refusing, grace_ms: 1000)

  await_state(observer, id, "uncertain", 40_000)
  let _ = grind.stop(jobs)

  count_rows(observer, table) |> should.equal(0)
  drain(runs) |> list.length |> should.equal(2)
}

/// The grace expires while the function runs. Both writes commit or neither.
pub fn facade_a_shutdown_during_the_ending_leaves_both_or_neither_test() {
  use traps_exits <- list.each([False, True])
  use observer <- with_database
  let queue_name = unique("ending-shutdown")
  let table = rows_table(observer, queue_name)
  let entered = process.new_subject()
  let slow =
    discarding(queue_name, process.new_subject())
    |> worker.with_ending(slowly(table, entered, traps_exits))
  use jobs, id <- running(slow, grace_ms: 100)
  let assert Ok(function) = process.receive(entered, within: 10_000)

  let _ = grind.stop(jobs)
  await_end(function)

  case settled(observer, id, table) {
    #("discarded", written) -> written |> should.equal(1)
    unended -> unended |> should.equal(#("executing", 0))
  }
}

/// The queue's process crashes while the function runs. Whether or not that
/// ending commits, the job ends with one row.
pub fn facade_a_queue_crash_during_the_ending_writes_once_test() {
  use traps_exits <- list.each([False, True])
  use observer <- with_database
  let queue_name = unique("ending-crash")
  let table = rows_table(observer, queue_name)
  let entered = process.new_subject()
  let slow =
    discarding(queue_name, process.new_subject())
    |> worker.with_abandonment(worker.ReplayAfterLeaseExpiry(max_replays: 3))
    |> worker.with_ending(slowly(table, entered, traps_exits))
  use jobs, id <- running(slow, grace_ms: 100)
  let assert Ok(function) = process.receive(entered, within: 10_000)

  let assert Ok(runtime.StopPlan(coordinators: [#(coordinator, _)], ..)) =
    runtime.stop_plan(jobs)
  let assert Ok(crashed) = process.named(coordinator)
  process.kill(crashed)
  await_end(function)

  case settled(observer, id, table) {
    #("discarded", written) -> written |> should.equal(1)
    unended -> unended |> should.equal(#("executing", 0))
  }
  await_state(observer, id, "discarded", 30_000)
  let _ = grind.stop(jobs)
  count_rows(observer, table) |> should.equal(1)
}

// -- Support -----------------------------------------------------------------

/// A worker whose handler reports each run and discards its job.
fn discarding(
  queue_name: String,
  runs: process.Subject(Nil),
) -> worker.Worker(String, String, Nil) {
  worker.responding(
    "ending.discarding",
    input: string_codec(),
    output: string_codec(),
    handle: fn(_, _) {
      process.send(runs, Nil)
      worker.Discarded("nothing to import")
    },
  )
  |> worker.with_queue(queue_name)
}

fn refuse(
  table: String,
) -> fn(pog.Connection, ended.Ended(String, Nil)) -> Result(Nil, String) {
  fn(transaction, ending) {
    let assert Ok(Nil) = insert_row(transaction, table, ended.job_id(ending))
    Error("the import is locked")
  }
}

/// Writes its row, reports its process, and returns 700 ms later.
fn slowly(
  table: String,
  entered: process.Subject(process.Pid),
  traps_exits: Bool,
) -> fn(pog.Connection, ended.Ended(String, Nil)) -> Result(Nil, String) {
  fn(transaction, ending) {
    process.trap_exits(traps_exits)
    let written = insert_row(transaction, table, ended.job_id(ending))
    process.send(entered, process.self())
    process.sleep(700)
    written
  }
}

/// Runs one job of `worker` in a runtime of its own.
fn running(
  worker: worker.Worker(String, String, Nil),
  grace_ms grace_ms: Int,
  run run: fn(grind.Grind, Int) -> Nil,
) -> Nil {
  let assert Ok(url) = queue_database_url()
  let tuning =
    queue.new(worker.queue)
    |> queue.with_lease(duration.milliseconds(lease_ms))
    |> queue.with_poll_interval(duration.milliseconds(100))
    |> queue.with_shutdown_grace(duration.milliseconds(grace_ms))
  use jobs <- facade.with_runtime(url, fn(config) {
    config
    |> facade.fast
    |> grind.with_worker(worker)
    |> grind.with_queue(tuning)
  })
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(worker, "import 12"))
  run(jobs, job.id(handle))
}

fn stored_state(database: postgres.Database, id: Int) -> String {
  read_state(postgres.connection(database), id, "")
}

/// The job's state and the rows its ending wrote, once no transaction holds
/// the job's row. The row stays locked while the rows are counted, so no
/// ending commits between the two reads.
fn settled(
  database: postgres.Database,
  id: Int,
  table: String,
) -> #(String, Int) {
  let assert Ok(read) =
    pog.transaction(postgres.connection(database), fn(transaction) {
      let state = read_state(transaction, id, " FOR UPDATE")
      Ok(#(state, count_rows_in(transaction, table)))
    })
  read
}

fn read_state(connection: pog.Connection, id: Int, locking: String) -> String {
  let assert Ok(pog.Returned(rows: [state], ..)) =
    pog.query(
      "SELECT state FROM grind_jobs WHERE id = " <> int.to_string(id) <> locking,
    )
    |> pog.returning(decode.field(0, decode.string, decode.success))
    |> pog.execute(on: connection)
  state
}

fn await_state(
  database: postgres.Database,
  id: Int,
  expected: String,
  budget_ms: Int,
) -> Nil {
  let state = stored_state(database, id)
  case state == expected || budget_ms <= 0 {
    True -> state |> should.equal(expected)
    False -> {
      process.sleep(50)
      await_state(database, id, expected, budget_ms - 50)
    }
  }
}

/// Waits for the process that ran the function to end.
fn await_end(pid: process.Pid) -> Nil {
  let monitor = process.monitor(pid)
  let assert Ok(Nil) =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(_) { Nil })
    |> process.selector_receive(within: 10_000)
  Nil
}
