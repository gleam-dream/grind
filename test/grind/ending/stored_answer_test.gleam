//// A worker with an ending stores its answer first, and one later step ends
//// the job with the application's row. A refused row repeats that step, never
//// the handler or the settlement.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{Some}
import gleam/result
import gleam/time/duration
import gleeunit/should
import grind
import grind/admin
import grind/ended
import grind/ending/support.{
  count_rows, drain, insert_row, is_repaired, repair, rows_table, string_codec,
  unique, with_database,
}
import grind/facade/support as facade
import grind/internal/postgres
import grind/internal/worker as definition
import grind/job
import grind/queue
import grind/support/diagnostics
import grind/support/env.{queue_database_url}
import grind/support/observers.{detach}
import grind/support/syncrep
import grind/telemetry
import grind/worker
import pog

/// The shortest lease the storage deadline allows, and the wait before the
/// second try of an ending.
const lease_ms = 6000

/// Longer than the lease a stopped node leaves behind.
const past_a_lease_ms = 8000

/// Longer than an attempt can hold a refused answer: its lease, renewed once.
const past_the_attempt_ms = 14_000

/// Two tries of a refused ending and some slack.
const ended_within_ms = 25_000

// -- An attempt's answer ----------------------------------------------------------

pub fn a_refused_row_never_runs_the_handler_again_test() {
  use observer <- with_database
  let queue_name = unique("answer-attempt")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let worker = discarding(queue_name, runs) |> ending_into(table)
  use jobs, handle <- running(worker)
  let id = job.id(handle)

  process.sleep(past_the_attempt_ms)
  drain(runs) |> list.length |> should.equal(1)
  stored_state(observer, id) |> should.equal("executing")
  is_held(observer, id) |> should.be_false
  count_rows(observer, table) |> should.equal(0)
  repair(observer, table)

  await_state(observer, id, "discarded", ended_within_ms)
  let _ = grind.stop(jobs)
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> should.equal([])
}

/// PostgreSQL checks a deferred constraint at `COMMIT`, after the function
/// returned `Ok`.
pub fn a_row_refused_at_commit_never_runs_the_handler_again_test() {
  use observer <- with_database
  let queue_name = unique("answer-commit")
  let table = rows_table(observer, queue_name)
  let parents = "public.\"parents_" <> queue_name <> "\""
  let connection = postgres.connection(observer)
  let assert Ok(_) =
    pog.query("CREATE TABLE " <> parents <> " (id bigint PRIMARY KEY)")
    |> pog.execute(on: connection)
  let assert Ok(_) =
    pog.query(
      "ALTER TABLE "
      <> table
      <> " ADD FOREIGN KEY (job_id) REFERENCES "
      <> parents
      <> " DEFERRABLE INITIALLY DEFERRED",
    )
    |> pog.execute(on: connection)
  let runs = process.new_subject()
  let worker =
    discarding(queue_name, runs)
    |> worker.with_ending(fn(transaction, ending) {
      insert_row(transaction, table, ended.job_id(ending))
    })
  use jobs, handle <- running(worker)
  let id = job.id(handle)

  process.sleep(past_the_attempt_ms)
  count_rows(observer, table) |> should.equal(0)
  let assert Ok(Nil) = insert_parent(connection, parents, id)

  await_state(observer, id, "discarded", ended_within_ms)
  let _ = grind.stop(jobs)
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> list.length |> should.equal(1)
}

/// Each attempt runs its own job's ending. One that hangs holds its slot and
/// not the endings of the other jobs, so two that wait for each other finish.
pub fn endings_of_several_jobs_run_at_once_test() {
  use observer <- with_database
  let queue_name = unique("answer-parallel")
  let table = rows_table(observer, queue_name)
  let entered = process.new_subject()
  let worker =
    discarding(queue_name, process.new_subject())
    |> worker.with_ending(fn(transaction, ending) {
      let met = process.new_subject()
      process.send(entered, met)
      let _ = process.receive(met, within: 1000)
      insert_row(transaction, table, ended.job_id(ending))
    })
  use jobs, first <- running(worker)
  let assert Ok(grind.Inserted(second)) =
    grind.submit(jobs, job.new(worker, "import 13"))

  let assert Ok(one) = process.receive(entered, within: 5000)
  let other = process.receive(entered, within: 800)
  process.send(one, Nil)
  let assert Ok(other) = other
  process.send(other, Nil)

  await_state(observer, job.id(first), "discarded", 1000)
  await_state(observer, job.id(second), "discarded", 1000)
  count_rows(observer, table) |> should.equal(2)
}

// -- Every failing cause ------------------------------------------------------------
//
// A cause that skipped the ending would leave its row pending for good. A
// failure confirmed by a settlement is tested in the next section.

pub fn an_exhausted_budget_ends_with_its_row_test() {
  ends_with_its_row(
    ended.BudgetExhausted("rejected"),
    "business_failed",
    fn() { worker.Failed("rejected") },
    worker.with_max_attempts(_, 1),
  )
}

pub fn a_declined_retry_ends_with_its_row_test() {
  ends_with_its_row(
    ended.RetryDeclined("rejected"),
    "business_failed",
    fn() { worker.Failed("rejected") },
    worker.with_retry_policy(_, fn(_, _) { worker.DoNotRetry }),
  )
}

pub fn the_snooze_limit_ends_with_its_row_test() {
  ends_with_its_row(
    ended.SnoozeLimitReached(snoozes: 0, reason: "not ready"),
    "business_failed",
    fn() { worker.Snoozed(duration.seconds(60), "not ready") },
    worker.with_max_snoozes(_, 0),
  )
}

pub fn a_refused_result_ends_with_its_row_test() {
  ends_with_its_row(
    ended.ResultRefused(definition.jsonb_unstorable_reason),
    "runtime_failed",
    // PostgreSQL cannot store a NUL character.
    fn() { worker.Succeeded("\u{0000}") },
    fn(worker) { worker },
  )
}

pub fn a_discard_ends_with_its_row_test() {
  ends_with_its_row(
    ended.Discarded("nothing to import"),
    "discarded",
    fn() { worker.Discarded("nothing to import") },
    fn(worker) { worker },
  )
}

/// The first row is refused. The answer then waits without an attempt, and a
/// later try ends the job with its row. The handler runs once.
fn ends_with_its_row(
  cause: ended.Cause(String),
  state: String,
  respond: fn() -> worker.Response(String, String),
  configure: fn(worker.Worker(String, String, String)) ->
    worker.Worker(String, String, String),
) -> Nil {
  use observer <- with_database
  let queue_name = unique("answer-cause")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let causes = process.new_subject()
  let worker =
    responding(queue_name, runs, respond)
    |> configure
    |> worker.with_ending(fn(transaction, ending) {
      process.send(causes, ended.cause(ending))
      write(transaction, table, ended.job_id(ending))
    })
  use _, handle <- running(worker)
  let id = job.id(handle)

  process.receive(causes, within: 5000) |> should.equal(Ok(cause))
  process.sleep(500)
  stored_state(observer, id) |> should.equal("executing")
  is_held(observer, id) |> should.be_false
  repair(observer, table)

  await_state(observer, id, state, ended_within_ms)
  drain(causes) |> list.unique |> should.equal([cause])
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> list.length |> should.equal(1)
}

// -- 1. A settlement's answer -----------------------------------------------------

/// Asked again, this settlement would authorize a replay.
pub fn a_refused_row_never_asks_the_settlement_again_test() {
  use observer <- with_database
  let queue_name = unique("answer-settlement")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let asked = process.new_subject()
  let causes = process.new_subject()
  let worker =
    worker.new(
      "answer.settled",
      input: string_codec(),
      output: string_codec(),
      perform: fn(input) {
        process.send(runs, Nil)
        process.sleep(5000)
        Ok(input)
      },
    )
    |> worker.with_queue(queue_name)
    |> worker.with_error_codec(string_codec())
    |> worker.with_timeout(worker.After(duration.milliseconds(300)))
    |> worker.with_abandonment(worker.HoldUncertain)
    |> worker.with_settlement(fn(_, _) {
      process.send(asked, Nil)
      Ok(case is_repaired(postgres.connection(observer), table) {
        False -> worker.ConfirmFailure("the provider never answered")
        True -> worker.AuthorizeReplay
      })
    })
    |> worker.with_ending(fn(transaction, ending) {
      process.send(causes, ended.cause(ending))
      write(transaction, table, ended.job_id(ending))
    })
  use jobs, handle <- running(worker)
  let id = job.id(handle)

  process.sleep(past_a_lease_ms)
  stored_state(observer, id) |> should.equal("executing")
  count_rows(observer, table) |> should.equal(0)
  repair(observer, table)

  await_state(observer, id, "business_failed", ended_within_ms)
  let _ = grind.stop(jobs)
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> list.length |> should.equal(1)
  drain(asked) |> list.length |> should.equal(1)
  drain(causes)
  |> list.unique
  |> should.equal([
    ended.SettledAsFailed(
      error: "the provider never answered",
      cancellation_requested: False,
    ),
  ])
}

/// A stored answer is due because it is stored. A settlement clears the due
/// time after its decision, and that must not hide the job from the settler.
pub fn an_answer_without_a_due_time_is_still_ended_test() {
  use observer <- with_database
  let queue_name = unique("answer-due")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let worker = discarding(queue_name, runs) |> ending_into(table)
  let id = answered(observer, worker, table)
  is_held(observer, id) |> should.be_false
  change(observer, id, "settle_at = NULL")
  repair(observer, table)

  use _ <- polling(worker)
  await_state(observer, id, "discarded", ended_within_ms)
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> list.length |> should.equal(1)
}

/// A newer node may store a cause that this one has never heard of. It must
/// not guess how the job ends.
pub fn an_unknown_cause_ends_nothing_test() {
  use observer <- with_database
  let queue_name = unique("answer-unknown")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let worker = discarding(queue_name, runs) |> ending_into(table)
  let id = answered(observer, worker, table)
  is_held(observer, id) |> should.be_false
  change(observer, id, "failure_cause = 'from_a_newer_grind', settle_at = NULL")
  repair(observer, table)

  use jobs <- polling(worker)
  process.sleep(1000)
  stored_state(observer, id) |> should.equal("executing")
  let ended =
    pog.transaction(postgres.connection(observer), fn(transaction) {
      admin.end_answered_in(jobs, transaction, job_id: id)
    })
  let assert Error(pog.TransactionRolledBack(admin.Unavailable(_))) = ended
  stored_state(observer, id) |> should.equal("executing")
  count_rows(observer, table) |> should.equal(0)
  drain(runs) |> list.length |> should.equal(1)
}

// -- 2. An answer whose code is gone ----------------------------------------------

/// The older version of a rolling deploy knows the worker but not its ending.
pub fn a_node_without_the_ending_leaves_the_answer_alone_test() {
  use observer <- with_database
  let queue_name = unique("answer-old-node")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let without = discarding(queue_name, runs)
  let id = answered(observer, without |> ending_into(table), table)

  let Nil = {
    use _ <- polling(without)
    process.sleep(past_a_lease_ms)
  }

  stored_state(observer, id) |> should.equal("executing")
  drain(runs) |> list.length |> should.equal(1)
  repair(observer, table)
  use _ <- polling(without |> ending_into(table))
  await_state(observer, id, "discarded", ended_within_ms)
  count_rows(observer, table) |> should.equal(1)
  drain(runs) |> should.equal([])
}

/// No node registers the worker any more. The operator writes the row in the
/// same transaction.
pub fn an_operator_ends_an_answer_whose_worker_is_gone_test() {
  use observer <- with_database
  let queue_name = unique("answer-operator")
  let table = rows_table(observer, queue_name)
  let runs = process.new_subject()
  let id =
    answered(
      observer,
      discarding(queue_name, runs) |> ending_into(table),
      table,
    )
  let assert Ok(url) = queue_database_url()
  use jobs <- facade.with_runtime(url, grind.without_consumers)

  let assert Ok(admin.Staged(admin.Applied(state))) =
    pog.transaction(postgres.connection(observer), fn(transaction) {
      let assert Ok(Nil) = insert_row(transaction, table, id)
      admin.end_answered_in(jobs, transaction, job_id: id)
    })

  state |> should.equal(job.Discarded)
  stored_state(observer, id) |> should.equal("discarded")
  count_rows(observer, table) |> should.equal(1)
  let assert Ok([summary]) =
    admin.list(jobs, admin.query(limit: 1) |> admin.in_queue(queue_name))
  // The answer is the handler's, whoever ends the job.
  summary.description |> should.equal(Some("nothing to import"))
  drain(runs) |> list.length |> should.equal(1)
}

pub fn an_operator_cannot_end_a_job_without_an_answer_test() {
  use observer <- with_database
  let queue_name = unique("answer-none")
  let assert Ok(url) = queue_database_url()
  use jobs <- facade.with_runtime(url, grind.without_consumers)
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(
      jobs,
      job.new(discarding(queue_name, process.new_subject()), "import 12"),
    )

  let assert Error(pog.TransactionRolledBack(refused)) =
    pog.transaction(postgres.connection(observer), fn(transaction) {
      admin.end_answered_in(jobs, transaction, job_id: job.id(handle))
    })

  refused |> should.equal(admin.NotUncertain)
  stored_state(observer, job.id(handle)) |> should.equal("queued")
}

// -- 3. The receipt ---------------------------------------------------------------

/// Neither the event nor the receipt's reader says that the job is over while
/// its answer waits.
pub fn a_receipt_reads_executing_until_the_job_ends_test() {
  use observer <- with_database
  let queue_name = unique("answer-receipt")
  let table = rows_table(observer, queue_name)
  let #(acknowledged, attachment) =
    diagnostics.capture(telemetry.acknowledged(), fn(metadata) {
      metadata.ref.queue == queue_name
    })
  use <- exception.defer(fn() { detach(attachment) })
  let worker =
    discarding(queue_name, process.new_subject()) |> ending_into(table)
  use jobs, handle <- running(worker)

  let assert Ok(#(_, stored)) = process.receive(acknowledged, within: 5000)
  stored.committed_state |> should.equal(job.Executing)
  stored.proposed |> should.equal(telemetry.ProposedDiscarded)
  let read = fn() {
    let assert Ok(receipt) =
      admin.reconcile_acknowledgement(jobs, handle, stored.command_id)
    receipt.committed_state
  }
  read() |> should.equal(job.Executing)
  grind.state(jobs, handle) |> should.equal(Ok(job.Executing))
  repair(observer, table)

  await_state(observer, job.id(handle), "discarded", ended_within_ms)
  read() |> should.equal(job.Discarded)
  process.receive(acknowledged, within: 0) |> should.equal(Error(Nil))
}

/// The answer commits and its reply is lost. The receipt names the state the
/// job will end in, but the event must say what the job is now.
pub fn a_lost_reply_does_not_announce_the_end_test() {
  use observer <- with_database
  let connection = postgres.connection(observer)
  syncrep.require_syncrep_cluster_configured(connection)
  let queue_name = unique("answer-lost-reply")
  let table = rows_table(observer, queue_name)
  let #(acknowledged, attachment) =
    diagnostics.capture(telemetry.acknowledged(), fn(metadata) {
      metadata.ref.queue == queue_name
    })
  use <- exception.defer(fn() { detach(attachment) })
  let started = process.new_subject()
  let worker =
    responding(queue_name, process.new_subject(), fn() {
      let release = process.new_subject()
      process.send(started, release)
      let assert Ok(Nil) = process.receive(release, within: 5000)
      worker.Discarded("nothing to import")
    })
    |> ending_into(table)
  use _, handle <- running(worker)
  let id = job.id(handle)
  let assert Ok(release) = process.receive(started, within: 5000)
  use <- exception.defer(syncrep.install_syncrep_reply_trigger(
    connection,
    "grind_test_stored_answer_reply_lost",
    "grind_job_acknowledgements",
    "NEW.job_id = " <> int.to_string(id),
  ))

  process.send(release, Nil)
  let assert Ok(backend) =
    syncrep.wait_for_syncrep_trigger_backend(connection, 300)
  syncrep.terminate_backend(connection, backend) |> should.be_true

  let assert Ok(#(_, event)) = process.receive(acknowledged, within: 10_000)
  event.confirmation |> should.equal(telemetry.Reconciled)
  event.committed_state |> should.equal(job.Executing)
  repair(observer, table)
  await_state(observer, id, "discarded", ended_within_ms)
}

// -- 4. A later cancellation ------------------------------------------------------

pub fn a_cancellation_after_the_answer_changes_nothing_test() {
  use observer <- with_database
  let queue_name = unique("answer-cancel")
  let table = rows_table(observer, queue_name)
  let tried = process.new_subject()
  let worker =
    discarding(queue_name, process.new_subject())
    |> worker.with_ending(fn(transaction, ending) {
      process.send(tried, ended.cause(ending))
      write(transaction, table, ended.job_id(ending))
    })
  use jobs, handle <- running(worker)
  let assert Ok(ended.Discarded(_)) = process.receive(tried, within: 5000)

  grind.cancel(jobs, handle) |> should.equal(Ok(grind.CancellationRequested))
  repair(observer, table)

  await_state(observer, job.id(handle), "discarded", ended_within_ms)
  drain(tried)
  |> list.unique
  |> should.equal([ended.Discarded("nothing to import")])
  count_rows(observer, table) |> should.equal(1)
  grind.cancel(jobs, handle)
  |> should.equal(Ok(grind.AlreadyFinished(job.Discarded)))
}

// -- 5. An error that cannot be read back -----------------------------------------

pub fn an_unreadable_error_ends_the_job_as_a_refused_result_test() {
  use observer <- with_database
  let queue_name = unique("answer-one-way")
  let table = rows_table(observer, queue_name)
  let causes = process.new_subject()
  let worker =
    worker.new(
      "answer.one.way",
      input: string_codec(),
      output: string_codec(),
      perform: fn(_) { Error("rejected") },
    )
    |> worker.with_queue(queue_name)
    |> worker.with_error_codec(one_way_codec())
    |> worker.with_max_attempts(1)
    |> worker.with_ending(fn(transaction, ending) {
      process.send(causes, ended.cause(ending))
      insert_row(transaction, table, ended.job_id(ending))
    })
  use _, handle <- running(worker)

  let assert Ok(ended.ResultRefused(_)) =
    process.receive(causes, within: 10_000)
  await_state(observer, job.id(handle), "runtime_failed", ended_within_ms)
  count_rows(observer, table) |> should.equal(1)
}

/// The work was lost, so there is no result to refuse: an operator decides.
pub fn a_settlement_with_an_unreadable_error_is_declined_test() {
  use observer <- with_database
  let queue_name = unique("answer-one-way-settled")
  let table = rows_table(observer, queue_name)
  let asked = process.new_subject()
  let worker =
    worker.new(
      "answer.one.way.settled",
      input: string_codec(),
      output: string_codec(),
      perform: fn(input) {
        process.sleep(5000)
        Ok(input)
      },
    )
    |> worker.with_queue(queue_name)
    |> worker.with_error_codec(one_way_codec())
    |> worker.with_timeout(worker.After(duration.milliseconds(300)))
    |> worker.with_abandonment(worker.HoldUncertain)
    |> worker.with_settlement(fn(_, _) {
      process.send(asked, Nil)
      Ok(worker.ConfirmFailure("the provider never answered"))
    })
    |> worker.with_ending(fn(transaction, ending) {
      insert_row(transaction, table, ended.job_id(ending))
    })
  use _, handle <- running(worker)

  process.receive(asked, within: 10_000) |> should.equal(Ok(Nil))
  process.sleep(past_a_lease_ms)
  stored_state(observer, job.id(handle)) |> should.equal("uncertain")
  count_rows(observer, table) |> should.equal(0)
  drain(asked) |> should.equal([])
}

/// The stored error is what the ending reads.
pub fn an_ending_without_an_error_codec_is_refused_test() {
  let worker =
    worker.new(
      "answer.no.codec",
      input: string_codec(),
      output: string_codec(),
      perform: fn(_) { Error("rejected") },
    )
    |> worker.with_ending(fn(_, _) { Ok(Nil) })
  let config =
    grind.new(facade.pool_config(
      "postgres://grind@127.0.0.1:5432/unused?sslmode=disable",
    ))

  exception.rescue(fn() { grind.with_worker(config, worker) })
  |> result.is_error
  |> should.be_true
}

// -- Support ----------------------------------------------------------------------

/// Reports each run and discards its job. A lost attempt would run again.
fn discarding(
  queue_name: String,
  runs: process.Subject(Nil),
) -> worker.Worker(String, String, String) {
  use <- responding(queue_name, runs)
  worker.Discarded("nothing to import")
}

fn responding(
  queue_name: String,
  runs: process.Subject(Nil),
  respond: fn() -> worker.Response(String, String),
) -> worker.Worker(String, String, String) {
  worker.responding(
    "answer.responding",
    input: string_codec(),
    output: string_codec(),
    handle: fn(_, _) {
      process.send(runs, Nil)
      respond()
    },
  )
  |> worker.with_queue(queue_name)
  |> worker.with_error_codec(string_codec())
  |> worker.with_abandonment(worker.ReplayAfterLeaseExpiry(max_replays: 2))
}

/// Writes the job's row, and refuses until the table is repaired.
fn ending_into(
  worker: worker.Worker(String, String, String),
  table: String,
) -> worker.Worker(String, String, String) {
  worker.with_ending(worker, fn(transaction, ending) {
    write(transaction, table, ended.job_id(ending))
  })
}

fn write(
  transaction: pog.Connection,
  table: String,
  id: Int,
) -> Result(Nil, String) {
  case is_repaired(transaction, table) {
    True -> insert_row(transaction, table, id)
    False -> Error("the import is locked")
  }
}

/// Encodes an error it cannot decode.
fn one_way_codec() -> worker.Codec(String) {
  worker.codec(
    worker.infallible(json.string),
    decode.failure("", "a value this codec can read"),
  )
}

fn insert_parent(
  connection: pog.Connection,
  parents: String,
  id: Int,
) -> Result(Nil, pog.QueryError) {
  case
    pog.query("INSERT INTO " <> parents <> " (id) VALUES ($1)")
    |> pog.parameter(pog.int(id))
    |> pog.execute(on: connection)
  {
    Ok(_) -> Ok(Nil)
    Error(error) -> Error(error)
  }
}

/// A runtime that polls the worker's queue.
fn polling(
  worker: worker.Worker(String, String, String),
  run: fn(grind.Grind) -> a,
) -> a {
  let assert Ok(url) = queue_database_url()
  let tuning =
    queue.new(worker.queue)
    |> queue.with_lease(duration.milliseconds(lease_ms))
    |> queue.with_poll_interval(duration.milliseconds(100))
    |> queue.with_shutdown_grace(duration.milliseconds(500))
  use jobs <- facade.with_runtime(url, fn(config) {
    config
    |> facade.fast
    |> grind.with_worker(worker)
    |> grind.with_queue(tuning)
  })
  run(jobs)
}

/// `polling`, with one job submitted.
fn running(
  worker: worker.Worker(String, String, String),
  run: fn(grind.Grind, job.JobHandle(String, String, String)) -> a,
) -> a {
  use jobs <- polling(worker)
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job.new(worker, "import 12"))
  run(jobs, handle)
}

/// Runs one job until its ending was refused, then stops the runtime. The
/// answer waits.
fn answered(
  observer: postgres.Database,
  worker: worker.Worker(String, String, String),
  table: String,
) -> Int {
  let #(refused, attachment) =
    diagnostics.capture(telemetry.ending_failed(), fn(metadata) {
      metadata.ref.queue == worker.queue
    })
  use <- exception.defer(fn() { detach(attachment) })
  use _, handle <- running(worker)
  let assert Ok(_) = process.receive(refused, within: 10_000)
  stored_state(observer, job.id(handle)) |> should.equal("executing")
  count_rows(observer, table) |> should.equal(0)
  job.id(handle)
}

fn stored_state(database: postgres.Database, id: Int) -> String {
  read(database, id, "state", decode.string)
}

/// Whether an attempt still owns the job.
fn is_held(database: postgres.Database, id: Int) -> Bool {
  read(
    database,
    id,
    "attempt_owner IS NOT NULL OR lease_expires_at IS NOT NULL",
    decode.bool,
  )
}

fn change(database: postgres.Database, id: Int, columns: String) -> Nil {
  let assert Ok(pog.Returned(count: 1, ..)) =
    pog.query(
      "UPDATE grind_jobs SET " <> columns <> " WHERE id = " <> int.to_string(id),
    )
    |> pog.execute(on: postgres.connection(database))
  Nil
}

fn read(
  database: postgres.Database,
  id: Int,
  column: String,
  decoder: decode.Decoder(a),
) -> a {
  let assert Ok(pog.Returned(rows: [value], ..)) =
    pog.query(
      "SELECT " <> column <> " FROM grind_jobs WHERE id = " <> int.to_string(id),
    )
    |> pog.returning(decode.field(0, decoder, decode.success))
    |> pog.execute(on: postgres.connection(database))
  value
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
