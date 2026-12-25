//// What the settler does with stored answers (docs/design/design.typ,
//// "Answers and endings"): the answer of a settlement, composed endings, a
//// node without the ending, and what a user can read meanwhile.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/time/duration
import gleam/time/timestamp
import gleeunit/should
import grind
import grind/admin
import grind/ended
import grind/ending/support.{
  type Claimed, claim, count_rows, drain, finish, id, insert_row, is_repaired,
  make_due, plain, repair, rows_table, state, string_codec, try_ending, unique,
  update_job, with_database, with_own_schema, with_settings, with_short_deadline,
  with_url,
}
import grind/facade/support as facade
import grind/internal/answer
import grind/internal/application_write
import grind/internal/attempt
import grind/internal/ending
import grind/internal/job
import grind/internal/postgres
import grind/internal/queue/settler
import grind/internal/registry
import grind/internal/settlement
import grind/internal/store
import grind/internal/unrunnable
import grind/job as public_job
import grind/support/diagnostics
import grind/support/env.{queue_database_url}
import grind/support/observers.{detach}
import grind/support/trigger
import grind/telemetry
import grind/testing
import grind/worker
import pog

// -- A settlement's answer --------------------------------------------------------

/// The settlement's decision is stored, so the event says that the job is
/// still executing. The cancellation that was pending is remembered.
pub fn a_settled_failure_waits_for_its_ending_test() {
  use cancelled <- list.each([False, True])
  use database <- with_database
  let queue = unique("settler-settled")
  let table = rows_table(database, queue)
  let causes = process.new_subject()
  let claimed =
    claim(
      database,
      settled_as_failed(queue)
        |> worker.with_ending(fn(transaction, ending) {
          process.send(causes, ended.cause(ending))
          insert_row(transaction, table, ended.job_id(ending))
        }),
      "discard",
    )
  let #(resolved, attachment) =
    diagnostics.capture(telemetry.resolved(), fn(metadata) {
      metadata.ref.job_id == id(claimed)
    })
  use <- exception.defer(fn() { detach(attachment) })
  abandon(claimed)
  case cancelled {
    True -> {
      let assert Ok(_) = postgres.cancel(database, claimed.handle)
      Nil
    }
    False -> Nil
  }

  settle(claimed)
  |> should.equal(settlement.Settled(id(claimed), job.Executing))
  let assert Ok(#(_, event)) = process.receive(resolved, within: 1000)
  event.committed_state |> should.equal(public_job.Executing)
  state(claimed) |> should.equal(job.Executing)
  count_rows(database, table) |> should.equal(0)
  let assert ending.Ended(..) = try_ending(claimed)

  state(claimed) |> should.equal(job.BusinessFailed)
  count_rows(database, table) |> should.equal(1)
  drain(causes)
  |> should.equal([
    ended.SettledAsFailed(
      error: "the provider never answered",
      cancellation_requested: cancelled,
    ),
  ])
}

/// The operator's decision needs neither the worker nor its ending.
pub fn an_operators_failure_ends_the_job_without_its_ending_test() {
  use database <- with_database
  let queue = unique("settler-operator")
  let table = rows_table(database, queue)
  let claimed = claim(database, plain(queue) |> writing(table), "unsure")
  finish(claimed) |> should.equal(Ok(True))

  postgres.resolve_uncertain(
    database,
    claimed.handle,
    postgres.ResolutionRequest(
      queue,
      "on-call",
      "the provider lost it",
      postgres.ConfirmBusinessFailure("lost"),
    ),
  )
  |> should.equal(Ok(postgres.ResolutionApplied(job.BusinessFailed)))

  try_ending(claimed) |> should.equal(ending.NothingDue)
  count_rows(database, table) |> should.equal(0)
}

pub fn a_waiting_job_is_cancelled_without_its_ending_test() {
  use database <- with_database
  let queue = unique("settler-waiting")
  let table = rows_table(database, queue)
  let claimed = claim(database, plain(queue) |> writing(table), "snooze")
  finish(claimed) |> should.equal(Ok(True))

  postgres.cancel(database, claimed.handle)
  |> should.equal(Ok(postgres.CancelledBeforeRun))

  state(claimed) |> should.equal(job.Cancelled)
  try_ending(claimed) |> should.equal(ending.NothingDue)
  count_rows(database, table) |> should.equal(0)
}

// -- Data and composition ------------------------------------------------------------

pub fn the_snooze_limit_says_how_often_the_job_snoozed_test() {
  use database <- with_database
  let queue = unique("settler-snoozes")
  let causes = process.new_subject()
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_max_snoozes(2)
        |> worker.with_ending(fn(_, ending) {
          process.send(causes, ended.cause(ending))
          Ok(Nil)
        }),
      "snooze",
    )
  finish(claimed) |> should.equal(Ok(True))
  let run_again = fn() {
    update_job(claimed, "available_at = clock_timestamp()")
    let again =
      support.claimed_again(database, claimed.definition, claimed.handle)
    finish(again) |> should.equal(Ok(True))
  }

  run_again()
  state(claimed) |> should.equal(job.Scheduled)
  try_ending(claimed) |> should.equal(ending.NothingDue)

  run_again()
  let assert ending.Ended(..) = try_ending(claimed)
  drain(causes)
  |> should.equal([ended.SnoozeLimitReached(snoozes: 2, reason: "not ready")])
}

/// Both write in the one transaction, the first declared first. A refusal of
/// the second takes the first one's row back.
pub fn two_endings_commit_together_test() {
  use database <- with_database
  let queue = unique("settler-two")
  let table = rows_table(database, queue)
  let order = process.new_subject()
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_ending(fn(transaction, ending) {
          process.send(order, "first")
          insert_row(transaction, table, ended.job_id(ending))
        })
        |> worker.with_ending(fn(transaction, ending) {
          process.send(order, "second")
          case is_repaired(transaction, table) {
            True -> insert_row(transaction, table, ended.job_id(ending))
            False -> Error("not yet")
          }
        }),
      "discard",
    )
  finish(claimed) |> should.equal(Ok(True))

  let assert ending.TryFailed(_, ending.FunctionFailed("not yet")) =
    try_ending(claimed)
  count_rows(database, table) |> should.equal(0)
  repair(database, table)
  make_due(claimed)
  let assert ending.Ended(..) = try_ending(claimed)

  count_rows(database, table) |> should.equal(2)
  drain(order) |> should.equal(["first", "second", "first", "second"])
}

// -- A node without the ending ----------------------------------------------------------

/// A node that runs or settles the job with an older worker ends it itself,
/// and the row is never written. `worker.with_ending` gives the two ways to add
/// an ending to a live worker.
pub fn a_node_without_the_ending_ends_its_own_jobs_test() {
  use database <- with_database
  let queue = unique("settler-old-node")
  let table = rows_table(database, queue)

  let ran = claim(database, plain(queue), "discard")
  finish(ran) |> should.equal(Ok(True))
  state(ran) |> should.equal(job.Discarded)

  let lost = claim(database, settled_as_failed(queue), "discard")
  abandon(lost)
  settle(lost)
  |> should.equal(settlement.Settled(id(lost), job.BusinessFailed))

  let with_ending = duties(plain(queue) |> writing(table))
  settler.end_one(database, with_ending, lease_ms, [])
  |> should.equal(Ok(ending.NothingDue))
  count_rows(database, table) |> should.equal(0)
}

/// A node whose codec has another version could not read the job. It neither
/// settles it nor ends it, and a node that has the version still can.
pub fn a_node_with_another_codec_version_leaves_the_job_alone_test() {
  use database <- with_own_schema
  let queue = unique("settler-contract")
  let table = rows_table(database, queue)
  let worker = settled_as_failed(queue) |> writing(table)
  let recoded = worker |> worker.with_error_codec(versioned_codec("other"))
  let other = duties(recoded)
  let claimed = claim(database, worker, "discard")
  abandon(claimed)
  let #(reported, attachment) =
    diagnostics.capture(telemetry.unrunnable_jobs(), fn(metadata) {
      metadata.queue == queue
    })
  use <- exception.defer(fn() { detach(attachment) })

  settler.settle_one(database, other, lease_ms, [])
  |> should.equal(Ok(settlement.NothingDue))
  report(database, worker)
  // Without a settlement the job waits for an operator, as designed.
  report(database, plain(queue))
  process.receive(reported, within: 200) |> should.equal(Error(Nil))
  report(database, recoded)
  let assert Ok(#(measurements, metadata)) =
    process.receive(reported, within: 2000)
  measurements.count |> should.equal(1)
  metadata.work |> should.equal(telemetry.Unsettled)
  metadata.error_version |> should.equal(Some("1"))
  // The same for a worker that this node does not have at all.
  update_job(claimed, "worker_version = 'unknown'")
  report(database, recoded)
  process.receive(reported, within: 200) |> should.equal(Error(Nil))
  update_job(claimed, "worker_version = '1'")
  settle(claimed)
  |> should.equal(settlement.Settled(id(claimed), job.Executing))
  settler.end_one(database, other, lease_ms, [])
  |> should.equal(Ok(ending.NothingDue))
  let assert ending.Ended(..) = try_ending(claimed)

  count_rows(database, table) |> should.equal(1)
}

/// The function's process dies with a process that it linked. More of these
/// than a supervisor allows restarts must not stop the settler.
pub fn dying_functions_do_not_stop_the_settler_test() {
  use database <- with_database
  let queue = unique("settler-dying")
  let table = rows_table(database, queue)
  let entered = process.new_subject()
  let worker =
    plain(queue)
    |> worker.with_ending(fn(transaction, ending) {
      process.send(entered, Nil)
      case ended.input(ending) {
        "cancel" -> process.kill(process.self())
        _ -> Nil
      }
      insert_row(transaction, table, ended.job_id(ending))
    })
  let assert Ok(url) = queue_database_url()
  use jobs <- facade.with_runtime(url, fn(config) {
    config |> facade.fast |> grind.with_worker(worker)
  })
  list.repeat(Nil, 6)
  |> list.each(fn(_) {
    let assert Ok(_) = grind.submit(jobs, job_of(worker, "cancel"))
    let assert Ok(Nil) = process.receive(entered, within: 5000)
  })

  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job_of(worker, "discard"))

  let assert Ok(grind.Discarded(_)) =
    grind.await(jobs, handle, within: duration.seconds(10))
  count_rows(database, table) |> should.equal(1)
}

/// Whether the answer waited or not, the finished job reads the same.
pub fn waiting_does_not_change_how_a_job_ends_test() {
  use database <- with_database
  use #(input, cancelled) <- list.each(
    list.flat_map(
      ["discard", "cancel", "fail", "snooze", "unstorable"],
      fn(input) { [#(input, False), #(input, True)] },
    ),
  )
  let ended_row = fn(configure) {
    let worker =
      plain(unique("settler-same"))
      |> worker.with_max_attempts(1)
      |> worker.with_max_snoozes(0)
      |> configure
    let claimed = claim(database, worker, input)
    case cancelled {
      True -> {
        let assert Ok(postgres.CancellationRequested) =
          postgres.cancel(database, claimed.handle)
        Nil
      }
      False -> Nil
    }
    finish(claimed) |> should.equal(Ok(True))
    let _ = try_ending(claimed)
    row(claimed)
  }

  let without = ended_row(fn(worker) { worker })
  let with = ended_row(worker.with_ending(_, fn(_, _) { Ok(Nil) }))

  with |> should.equal(without)
  let assert [_, "true", ..] = without
}

/// The state, whether the job finished, and every column an ending writes.
fn row(claimed: Claimed) -> List(String) {
  let assert Ok(pog.Returned(rows: [row], ..)) =
    pog.query(
      "SELECT ARRAY[state, (finished_at IS NOT NULL)::text, coalesce(failure_cause, '-'), coalesce(failure_description, '-'), coalesce(error::text, '-'), coalesce(output::text, '-'), coalesce(attempt_owner, '-'), coalesce(lease_expires_at::text, '-'), coalesce(cancel_requested_at::text, '-'), coalesce(settle_at::text, '-'), attempt_count::text, snooze_count::text] FROM grind_jobs WHERE id = $1",
    )
    |> pog.parameter(pog.int(id(claimed)))
    |> pog.returning(decode.field(0, decode.list(decode.string), decode.success))
    |> pog.execute(on: postgres.connection(claimed.database))
  row
}

// -- What a user can read -------------------------------------------------------------

/// The observer reads the row from another connection when the event arrives.
pub fn the_end_is_announced_once_after_the_row_can_be_read_test() {
  use database <- with_database
  let queue = unique("settler-event")
  let table = rows_table(database, queue)
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_ending(fn(transaction, ending) {
          case is_repaired(transaction, table) {
            True -> insert_row(transaction, table, ended.job_id(ending))
            False -> Error("not yet")
          }
        }),
      "discard",
    )
  let rows = process.new_subject()
  let #(announced, attachment) =
    diagnostics.capture(telemetry.ended(), fn(metadata) {
      case metadata.ref.job_id == id(claimed) {
        True -> {
          process.send(rows, #(count_rows(database, table), state(claimed)))
          True
        }
        False -> False
      }
    })
  use <- exception.defer(fn() { detach(attachment) })

  finish(claimed) |> should.equal(Ok(True))
  let assert ending.TryFailed(..) = try_ending(claimed)
  process.receive(announced, within: 200) |> should.equal(Error(Nil))
  repair(database, table)
  make_due(claimed)
  let assert ending.Ended(..) = try_ending(claimed)

  let assert Ok(#(_, event)) = process.receive(announced, within: 2000)
  event.final_state |> should.equal(public_job.Discarded)
  event.failure_cause |> should.equal(None)
  event.ending_try |> should.equal(2)
  event.attempt.attempt |> should.equal(1)
  process.receive(rows, within: 0) |> should.equal(Ok(#(1, job.Discarded)))
  try_ending(claimed) |> should.equal(ending.NothingDue)
  process.receive(announced, within: 200) |> should.equal(Error(Nil))
}

/// The event has the cause of `acknowledged`: why a failure was the last one.
pub fn the_end_says_why_a_failure_was_the_last_one_test() {
  use database <- with_database
  let queue = unique("settler-cause")
  let table = rows_table(database, queue)
  let worker = plain(queue) |> writing(table) |> worker.with_max_attempts(1)
  let #(announced, attachment) =
    diagnostics.capture(telemetry.ended(), fn(metadata) {
      metadata.ref.queue == queue
    })
  use <- exception.defer(fn() { detach(attachment) })
  let assert Ok(url) = queue_database_url()
  use jobs <- facade.with_runtime(url, fn(config) {
    config |> facade.fast |> grind.with_worker(worker)
  })

  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job_of(worker, "fail"))

  let assert Ok(grind.Failed(..)) =
    grind.await(jobs, handle, within: duration.seconds(10))
  let assert Ok(#(_, event)) = process.receive(announced, within: 2000)
  event.final_state |> should.equal(public_job.BusinessFailed)
  event.failure_cause |> should.equal(Some(public_job.BudgetExhausted))
}

/// A node reports the answers it cannot end, and nothing when it can.
pub fn a_node_reports_the_answers_it_cannot_end_test() {
  use database <- with_own_schema
  let queue = unique("settler-report")
  let table = rows_table(database, queue)
  let worker = plain(queue) |> writing(table)
  let #(reported, attachment) =
    diagnostics.capture(telemetry.unrunnable_jobs(), fn(metadata) {
      metadata.queue == queue
    })
  use <- exception.defer(fn() { detach(attachment) })
  let first = claim(database, worker, "discard")
  finish(first) |> should.equal(Ok(True))
  let second = claim(database, worker, "discard")
  finish(second) |> should.equal(Ok(True))
  // The oldest answer is stored ten seconds ago.
  let assert Ok(_) =
    pog.query(
      "UPDATE grind_job_acknowledgements SET committed_at = committed_at - interval '10 seconds' WHERE job_id = $1",
    )
    |> pog.parameter(pog.int(id(first)))
    |> pog.execute(on: postgres.connection(database))

  report(database, worker)
  process.receive(reported, within: 200) |> should.equal(Error(Nil))
  report(database, plain(queue))
  let assert Ok(#(measurements, metadata)) =
    process.receive(reported, within: 2000)
  measurements.count |> should.equal(2)
  metadata.work |> should.equal(telemetry.Unended)
  metadata.worker_id |> should.equal(worker.id)
  { measurements.oldest_due_age_ms >= 10_000 } |> should.be_true
  { measurements.oldest_due_age_ms < 60_000 } |> should.be_true

  // An answer of a newer Grind is reported by a node that has the ending.
  update_job(second, "failure_cause = 'from_a_newer_grind'")
  report(database, worker)
  let assert Ok(#(measurements, _)) = process.receive(reported, within: 2000)
  measurements.count |> should.equal(1)
  { measurements.oldest_due_age_ms < 10_000 } |> should.be_true
  let assert ending.Ended(job_id:, ..) = try_ending(second)
  job_id |> should.equal(id(first))
  try_ending(second) |> should.equal(ending.NothingDue)
}

/// The answer decides the job, so a later request leaves no trace on it.
pub fn a_cancellation_after_the_answer_writes_nothing_test() {
  use database <- with_database
  let queue = unique("settler-late-cancel")
  let table = rows_table(database, queue)
  let claimed = claim(database, plain(queue) |> writing(table), "discard")
  finish(claimed) |> should.equal(Ok(True))
  let #(decided, attachment) =
    diagnostics.capture(telemetry.cancellation_decided(), fn(metadata) {
      metadata.ref.job_id == id(claimed)
    })
  use <- exception.defer(fn() { detach(attachment) })
  let before = row(claimed)

  postgres.cancel(database, claimed.handle)
  |> should.equal(Ok(postgres.CancellationRequested))

  row(claimed) |> should.equal(before)
  process.receive(decided, within: 200) |> should.equal(Error(Nil))
}

/// Of two that end the same answer, one does.
pub fn an_answer_ends_a_job_once_test() {
  use database <- with_database
  let queue = unique("settler-once")
  let table = rows_table(database, queue)
  let claimed = claim(database, plain(queue) |> writing(table), "discard")
  finish(claimed) |> should.equal(Ok(True))

  let assert Ok(results) =
    pog.transaction(postgres.connection(database), fn(transaction) {
      let assert Ok(Some(stored)) = answer.lock(transaction, id(claimed))
      let end = fn() { answer.finish(transaction, id(claimed), stored) }
      let first = end()
      let second = end()
      let again = answer.lock(transaction, id(claimed))
      Ok(#(first, second, again))
    })

  results |> should.equal(#(Ok(True), Ok(False), Ok(None)))
}

/// An attempt runs the ending of its own job, not of an older one that waits.
pub fn an_attempt_ends_its_own_job_test() {
  use database <- with_database
  let queue = unique("settler-own")
  let table = rows_table(database, queue)
  let worker = plain(queue) |> writing(table)
  let older = claim(database, worker, "discard")
  finish(older) |> should.equal(Ok(True))
  let own = claim(database, worker, "discard")
  finish(own) |> should.equal(Ok(True))

  attempt.end_waiting(database, own.claim, lease_ms)

  state(own) |> should.equal(job.Discarded)
  state(older) |> should.equal(job.Executing)
}

// -- Several nodes -----------------------------------------------------------------

const racers = 8

/// A settler whose take read the queue just before another's take committed
/// locks that row for a moment, finds it no longer due and leaves it. The
/// other's try must still end the job: a try that gave up would leave a job
/// that nobody refused waiting for a whole lease.
pub fn racing_settlers_leave_no_answer_waiting_test() {
  use database <- with_database
  let queue = unique("settler-race")
  let table = rows_table(database, queue)
  let claimed = claim(database, plain(queue) |> writing(table), "discard")
  let jobs =
    many(
      claimed,
      400,
      "attempt_owner = NULL, lease_expires_at = NULL, failure_cause = 'discarded', failure_description = 'none'",
    )

  race(claimed)

  in_state(claimed, "executing") |> should.equal(0)
  in_state(claimed, "discarded") |> should.equal(jobs)
  count_rows(database, table) |> should.equal(jobs)
}

/// The same for the jobs that wait for a settlement. A take reads past the jobs
/// that this node cannot settle, and holds its lock while it does.
pub fn racing_settlers_leave_no_job_unsettled_test() {
  use database <- with_database
  let queue = unique("settler-race-settling")
  let claimed = claim(database, settled_as_failed(queue), "discard")
  let jobs =
    many(
      claimed,
      1500,
      "state = 'uncertain', uncertain_at = clock_timestamp(), settle_attempt_id = attempt_id, settle_at = clock_timestamp(), input_version = CASE WHEN id % 10 = 0 THEN input_version ELSE 'other' END",
    )
  let others = jobs - matching(claimed, "input_version <> 'other'")

  race(claimed)

  in_state(claimed, "uncertain") |> should.equal(others)
  in_state(claimed, "business_failed") |> should.equal(jobs - others)
}

/// The try waits for a row that another holds for a moment, and the storage
/// deadline limits the wait. A try that gives up is reported.
pub fn a_try_waits_for_a_held_row_test() {
  use #(held_ms, ended) <- list.each([#(500, True), #(4000, False)])
  use database <- with_short_deadline
  let queue = unique("settler-held")
  let table = rows_table(database, queue)
  let claimed = claim(database, plain(queue) |> writing(table), "discard")
  finish(claimed) |> should.equal(Ok(True))
  let #(failed, attachment) =
    diagnostics.capture(telemetry.ending_failed(), fn(metadata) {
      metadata.ref.job_id == id(claimed)
    })
  use <- exception.defer(fn() { detach(attachment) })
  let slow_take =
    trigger.install_trigger(
      postgres.connection(database),
      "settler_slow_take",
      when: "BEFORE UPDATE",
      on: "grind_jobs",
      run: "IF NEW.id = "
        <> int.to_string(id(claimed))
        <> " AND NEW.settle_at IS NOT NULL THEN PERFORM pg_sleep(0.6); END IF;",
    )
  use <- exception.defer(slow_take)
  // Queued behind the slow take, so it gets the row before the try does.
  let holder = process.new_subject()
  process.spawn(fn() {
    process.sleep(200)
    let _ =
      pog.transaction(postgres.connection(database), fn(transaction) {
        let assert Ok(_) =
          pog.query("SELECT 1 FROM grind_jobs WHERE id = $1 FOR UPDATE")
          |> pog.parameter(pog.int(id(claimed)))
          |> pog.execute(on: transaction)
        process.sleep(held_ms)
        Ok(Nil)
      })
    process.send(holder, Nil)
  })

  let outcome = try_ending(claimed)

  case ended, outcome {
    True, ending.Ended(..) -> Nil
    False, ending.TryFailed(..) | False, ending.CommitUnknown(_) -> {
      let assert Ok(_) = process.receive(failed, within: 1000)
      state(claimed) |> should.equal(job.Executing)
    }
    _, _ -> panic as { "unexpected: " <> string.inspect(outcome) }
  }
  let assert Ok(_) = process.receive(holder, within: 10_000)
  Nil
}

/// Fills the claimed job's queue with copies that hold `set`, and returns how
/// many jobs that makes. They share one attempt, which no statement here minds.
fn many(claimed: Claimed, copies: Int, set: String) -> Int {
  list.repeat(Nil, copies)
  |> list.each(fn(_) {
    let assert Ok(_) =
      postgres.submit(
        claimed.database,
        claimed.queue,
        claimed.definition,
        "discard",
      )
  })
  let connection = postgres.connection(claimed.database)
  let assert Ok(_) =
    pog.query(
      "UPDATE grind_jobs AS job SET attempt_id = claimed.attempt_id, attempt_epoch = claimed.attempt_epoch, attempt_owner = claimed.attempt_owner, lease_expires_at = claimed.lease_expires_at, attempt_count = 1, state = 'executing' FROM grind_jobs AS claimed WHERE claimed.id = $1 AND job.queue = claimed.queue",
    )
    |> pog.parameter(pog.int(id(claimed)))
    |> pog.execute(on: connection)
  let assert Ok(_) =
    pog.query("UPDATE grind_jobs SET " <> set <> " WHERE queue = $1")
    |> pog.parameter(pog.text(claimed.queue))
    |> pog.execute(on: connection)
  copies + 1
}

/// Runs the queue's due work in several settlers at once, until each finds none.
fn race(claimed: Claimed) -> Nil {
  let done = process.new_subject()
  list.repeat(Nil, racers)
  |> list.each(fn(_) {
    process.spawn(fn() {
      let result =
        settler.run_due(claimed.database, claimed.duties, lease_ms, 1000)
      process.send(done, result)
    })
  })
  list.repeat(Nil, racers)
  |> list.each(fn(_) {
    let assert Ok(Ok(_)) = process.receive(done, within: 60_000)
  })
}

fn in_state(claimed: Claimed, state: String) -> Int {
  matching(claimed, "state = '" <> state <> "'")
}

fn matching(claimed: Claimed, condition: String) -> Int {
  let assert Ok(pog.Returned(rows: [count], ..)) =
    pog.query(
      "SELECT count(*) FROM grind_jobs WHERE queue = $1 AND " <> condition,
    )
    |> pog.parameter(pog.text(claimed.queue))
    |> pog.returning(decode.field(0, decode.int, decode.success))
    |> pog.execute(on: postgres.connection(claimed.database))
  count
}

/// The function's process does not outlive the settler, also when it traps
/// exits.
pub fn a_try_ends_with_its_settler_test() {
  use database <- with_database
  let started = process.new_subject()
  let caller =
    process.spawn_unlinked(fn() {
      let _ =
        application_write.take_and_try(
          postgres.connection(database),
          within: 60_000,
          take: pog.query("SELECT 1")
            |> pog.returning(decode.at([0], decode.int)),
          choose: fn(_) {
            fn(_, _, _) {
              process.trap_exits(True)
              process.send(started, process.self())
              process.sleep(60_000)
            }
          },
        )
      Nil
    })
  let assert Ok(function) = process.receive(started, within: 1000)
  let monitor = process.monitor(function)

  process.kill(caller)

  process.new_selector()
  |> process.select_specific_monitor(monitor, fn(_) { Nil })
  |> process.selector_receive(within: 2000)
  |> should.equal(Ok(Nil))
}

/// `admin.settle_due` runs endings too, and `admin.list` shows a stored answer
/// with its next try.
pub fn an_operator_reads_and_runs_a_stored_answer_test() {
  use database <- with_database
  let queue = unique("settler-list")
  let table = rows_table(database, queue)
  let worker =
    plain(queue)
    |> worker.with_ending(fn(transaction, ending) {
      case is_repaired(transaction, table) {
        True -> insert_row(transaction, table, ended.job_id(ending))
        False -> Error("not yet")
      }
    })
  let claimed = claim(database, worker, "discard")
  finish(claimed) |> should.equal(Ok(True))
  let assert Ok(url) = queue_database_url()
  use jobs <- facade.with_runtime(url, fn(config) {
    config |> grind.with_worker(worker) |> grind.without_consumers
  })
  let mark = fn() -> Option(#(Int, Bool)) {
    let assert Ok([summary]) =
      admin.list(jobs, admin.query(limit: 1) |> admin.in_queue(queue))
    summary.state |> should.equal(public_job.Executing)
    use mark <- option.map(summary.settlement)
    let assert Some(due) = admin.mark_due_at(mark)
    let later =
      timestamp.difference(timestamp.system_time(), due)
      |> duration.to_milliseconds
    #(admin.mark_tries(mark), later > 1000)
  }

  mark() |> should.equal(Some(#(0, False)))
  admin.settle_due(jobs, queue:, limit: 10) |> should.equal(Ok(1))
  mark() |> should.equal(Some(#(1, True)))
  admin.settle_due(jobs, queue:, limit: 10) |> should.equal(Ok(0))
  repair(database, table)
  make_due(claimed)
  admin.settle_due(jobs, queue:, limit: 10) |> should.equal(Ok(1))

  state(claimed) |> should.equal(job.Discarded)
  count_rows(database, table) |> should.equal(1)
}

/// A test that drains a queue sees its jobs end, and the jobs that their
/// endings submit run in the same drain.
pub fn a_drain_ends_the_jobs_it_runs_test() {
  use database <- with_database
  let queue = unique("settler-drain")
  let table = rows_table(database, queue)
  let told = process.new_subject()
  let tell =
    worker.new(
      "settler.tell",
      input: string_codec(),
      output: string_codec(),
      perform: fn(input) {
        process.send(told, input)
        Ok(input)
      },
    )
    |> worker.with_queue(queue)
  let name = process.new_name("settler_drain_grind")
  let jobs = grind.named(name)
  let discarded =
    plain(queue)
    |> worker.with_ending(fn(transaction, ending) {
      case grind.submit_in(jobs, transaction, job_of(tell, "set aside")) {
        Ok(_) -> insert_row(transaction, table, ended.job_id(ending))
        Error(error) -> Error(grind.describe_submit_error(error))
      }
    })
  let assert Ok(url) = queue_database_url()
  let assert Ok(_) =
    grind.start(
      grind.new(facade.pool_config(url))
        |> grind.with_worker(discarded)
        |> grind.with_worker(tell)
        |> grind.without_consumers,
      name,
    )
  use <- exception.defer(fn() { grind.stop(jobs) })
  let assert Ok(grind.Inserted(handle)) =
    grind.submit(jobs, job_of(discarded, "discard"))

  testing.drain(jobs, queue:, limit: 10, within: duration.seconds(10))
  |> should.equal(Ok(2))

  grind.state(jobs, handle) |> should.equal(Ok(public_job.Discarded))
  count_rows(database, table) |> should.equal(1)
  drain(told) |> should.equal(["set aside"])
}

// -- The end of a try on the server ------------------------------------------------------

type Slow {
  SlowStatement
  /// Each statement is short.
  ManyStatements
  /// A deferred trigger runs inside `COMMIT`.
  SlowCommit
  /// The function takes the server's limit away, against its documentation.
  LimitRemoved
  SlowSettlement
  /// The decision takes most of the try's time and cannot commit, and the write
  /// that records it is slow.
  SlowDecline
}

/// Killing a try ends only the client. The server sees that the connection is
/// gone, or it went on and kept the job's row locked for every node.
pub fn a_killed_try_frees_the_job_test() {
  use database <- with_one_session
  use slow <- list.each([ManyStatements, SlowCommit, LimitRemoved])

  use claimed <- try_slow(database, slow, host: [])

  is_free_within(claimed, 600) |> should.be_true
}

/// The server does not see it when the host vanishes, or when a pooler dropped the
/// parameter that makes it look. Then its own limit ends the transaction, also
/// where the host has a longer one, which PostgreSQL already counts. The limit
/// comes three seconds after the kill, so a node that stands still for two seconds
/// kills first.
pub fn a_try_whose_kill_the_server_does_not_see_frees_the_job_test() {
  use database <- with_one_session
  use slow <- list.each([SlowStatement, SlowCommit, SlowSettlement, SlowDecline])

  use claimed <- try_slow(database, slow, host: [
    "SET client_connection_check_interval = 0",
    "SET transaction_timeout = '1min'",
  ])

  is_free_within(claimed, 2000) |> should.be_false
  is_free_within(claimed, 1600) |> should.be_true
}

/// Runs one try that is killed at its deadline, on a session that `host` has set,
/// and then `check`. The try commits nothing.
fn try_slow(
  database: postgres.Database,
  slow: Slow,
  host host: List(String),
  check check: fn(Claimed) -> Nil,
) -> Nil {
  let connection = postgres.connection(database)
  let queue = unique("settler-slow")
  let table = rows_table(database, queue)
  let _ =
    trigger.stall_commit(
      connection,
      string.replace(queue, "-", "_"),
      after: "INSERT",
      on: table,
      matching: "true",
    )
  let run = fn(transaction, statements) {
    list.try_each(statements, execute(transaction, _))
  }
  let ending = fn(write) { plain(queue) |> worker.with_ending(write) }
  let settling = fn(settle) {
    plain(queue)
    |> worker.with_abandonment(worker.HoldUncertain)
    |> worker.with_settlement(settle)
  }
  let sleep = "SELECT pg_sleep(8)"
  let claimed =
    claim(
      database,
      case slow {
        SlowStatement -> ending(fn(tx, _) { run(tx, [sleep]) })
        ManyStatements ->
          ending(fn(tx, _) {
            run(tx, list.repeat("SELECT pg_sleep(0.8)::text", 9))
          })
        SlowCommit ->
          ending(fn(tx, ended) { insert_row(tx, table, ended.job_id(ended)) })
        LimitRemoved ->
          ending(fn(tx, _) {
            run(tx, ["SET LOCAL transaction_timeout = 0", sleep])
          })
        SlowSettlement ->
          settling(fn(tx, _) {
            run(tx, [sleep])
            |> result.replace(worker.ConfirmFailure("never answered"))
          })
        SlowDecline ->
          settling(fn(_, _) {
            process.sleep(1200)
            Ok(worker.AuthorizeReplay)
          })
      },
      "discard",
    )
  let job_id = id(claimed)
  let set_session = fn() {
    list.try_each(host, execute(connection, _)) |> should.equal(Ok(Nil))
  }
  case slow {
    SlowSettlement | SlowDecline -> {
      update_job(claimed, "cancel_requested_at = clock_timestamp()")
      abandon(claimed)
      use <- slow_update(claimed, "NEW.settle_at IS NULL")
      set_session()
      settle(claimed)
      |> should.equal(settlement.TryFailed(job_id, settlement.FunctionTimedOut))
      check(claimed)
    }
    _ -> {
      finish(claimed) |> should.equal(Ok(True))
      set_session()
      try_ending(claimed)
      |> should.equal(case slow {
        SlowCommit -> ending.CommitUnknown(job_id)
        _ -> ending.TryFailed(job_id, ending.FunctionTimedOut)
      })
      check(claimed)
    }
  }
  count_rows(database, table) |> should.equal(0)
}

/// A shorter limit of the host ends the try first, and closes the connection.
pub fn a_stricter_limit_of_the_host_stays_test() {
  use database <- with_one_session
  let worker =
    plain(unique("settler-stricter"))
    |> worker.with_ending(fn(transaction, _) {
      execute(transaction, "SELECT pg_sleep(8)")
    })
  let claimed = claim(database, worker, "discard")
  finish(claimed) |> should.equal(Ok(True))
  let connection = postgres.connection(database)
  execute(connection, "SET transaction_timeout = '700ms'")
  |> should.equal(Ok(Nil))

  let assert ending.TryFailed(_, ending.StorageFailed(_)) = try_ending(claimed)

  // The pool's only connection is replaced.
  execute(connection, "SELECT 1") |> should.equal(Ok(Nil))
  is_free(claimed) |> should.be_true
}

/// A database of one connection, with the shortest storage deadline.
fn with_one_session(run: fn(postgres.Database) -> Nil) -> Nil {
  use url <- with_url
  postgres.settings(url)
  |> postgres.with_pool_size(1)
  |> postgres.with_statement_deadline(1500)
  |> postgres.with_unique_lock_wait(100)
  |> with_settings(run)
}

/// A search or a claim that is slower than its caller waits commits nothing. It
/// used to commit, and the job then waited a whole lease with nobody running it.
pub fn a_statement_nobody_waits_for_commits_nothing_test() {
  use database <- with_short_deadline
  let worker = fn(name) {
    plain(unique(name)) |> worker.with_ending(fn(_, _) { Ok(Nil) })
  }

  let searched = claim(database, worker("settler-late-take"), "discard")
  finish(searched) |> should.equal(Ok(True))
  {
    use <- slow_update(searched, "true")
    let assert Error(_) =
      settler.end_one(database, searched.duties, lease_ms, [])
    is_free_within(searched, 600) |> should.be_true
  }
  let assert ending.Ended(..) = try_ending(searched)

  let queued = claim(database, worker("settler-late-claim"), "discard")
  update_job(
    queued,
    "state = 'queued', attempt_id = NULL, attempt_owner = NULL, lease_expires_at = NULL",
  )
  {
    use <- slow_update(queued, "true")
    let assert Ok(workers) = registry.new(queued.queue)
    let assert Ok(workers) = registry.register(workers, queued.definition)
    let assert Error(_) =
      attempt.claim_one(database, queued.queue, workers, "late", lease_ms)
    is_free_within(queued, 600) |> should.be_true
  }
  state(queued) |> should.equal(job.Queued)
}

/// Makes each update of the job that fits `condition` take 8 seconds.
fn slow_update(claimed: Claimed, condition: String, run: fn() -> a) -> a {
  let remove =
    trigger.install_trigger(
      postgres.connection(claimed.database),
      "settler_slow_update",
      when: "BEFORE UPDATE",
      on: "grind_jobs",
      run: "IF NEW.id = "
        <> int.to_string(id(claimed))
        <> " AND "
        <> condition
        <> " THEN PERFORM pg_sleep(8); END IF;",
    )
  use <- exception.defer(remove)
  run()
}

fn execute(connection: pog.Connection, sql: String) -> Result(Nil, String) {
  pog.query(sql)
  |> pog.execute(on: connection)
  |> result.replace(Nil)
  |> result.map_error(string.inspect)
}

/// Whether the job's row becomes free in the next `ms` milliseconds.
fn is_free_within(claimed: Claimed, ms: Int) -> Bool {
  is_free(claimed)
  || case ms > 0 {
    False -> False
    True -> {
      process.sleep(50)
      is_free_within(claimed, ms - 50)
    }
  }
}

/// Whether no transaction holds the job's row, now.
fn is_free(claimed: Claimed) -> Bool {
  pog.query("SELECT 1 FROM grind_jobs WHERE id = $1 FOR UPDATE NOWAIT")
  |> pog.parameter(pog.int(id(claimed)))
  |> pog.execute(on: postgres.connection(claimed.database))
  |> result.is_ok
}

/// A poll that finds nothing uses no transaction ID, or an idle queue would
/// bring the next freeze of the whole cluster closer.
pub fn an_empty_poll_uses_no_transaction_id_test() {
  use database <- with_database
  let queue = unique("settler-empty")
  let worker =
    settled_as_failed(queue) |> worker.with_ending(fn(_, _) { Ok(Nil) })
  let duties = duties(worker)
  let polls = 100
  let before = next_transaction_id(database)

  list.repeat(Nil, polls)
  |> list.each(fn(_) {
    settler.end_one(database, duties, lease_ms, [])
    |> should.equal(Ok(ending.NothingDue))
    settler.settle_one(database, duties, lease_ms, [])
    |> should.equal(Ok(settlement.NothingDue))
  })

  // The server uses a few for itself.
  { next_transaction_id(database) - before < polls } |> should.be_true
}

fn next_transaction_id(database: postgres.Database) -> Int {
  let assert Ok(pog.Returned(rows: [id], ..)) =
    pog.query("SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint")
    |> pog.returning(decode.field(0, decode.int, decode.success))
    |> pog.execute(on: postgres.connection(database))
  id
}

// -- Too few connections ---------------------------------------------------------------

/// The take and the try share one connection, so nobody can hold the last one
/// between them and make a job wait a lease that nothing refused. The wait for
/// that connection takes nothing from the function's time: here both take a
/// second, with a deadline of one and a half.
pub fn a_take_keeps_its_connection_for_the_try_test() {
  use claimed <- with_one_connection
  let first = hold(claimed.database, 1000)
  let tried = process.new_subject()
  process.spawn(fn() { process.send(tried, claimed.next()) })
  process.sleep(100)
  let second = hold(claimed.database, 3000)

  let assert Ok(Ok(done)) = process.receive(tried, within: 10_000)

  let assert Ok(Nil) = process.receive(first, within: 10_000)
  let assert Ok(Nil) = process.receive(second, within: 10_000)
  done |> should.equal(Some(claimed.job_id))
  count_rows(claimed.reader, claimed.table) |> should.equal(claimed.rows)
  is_due_again(claimed) |> should.be_false
}

/// Without a connection within the deadline nothing is taken: the job stays due
/// and no try counts.
pub fn a_take_without_a_connection_changes_nothing_test() {
  use claimed <- with_one_connection
  let held = hold(claimed.database, 2200)

  let assert Error(_) = claimed.next()

  let assert Ok(Nil) = process.receive(held, within: 10_000)
  is_due_again(claimed) |> should.be_true
}

type Starved {
  Starved(
    database: postgres.Database,
    /// Another pool, to look at the result.
    reader: postgres.Database,
    table: String,
    job_id: Int,
    /// Runs the next due try, and gives back its job.
    next: fn() -> Result(Option(Int), pog.QueryError),
    /// The rows its ending writes.
    rows: Int,
  )
}

/// A due ending, then a due settlement, on a pool of one connection.
fn with_one_connection(run: fn(Starved) -> Nil) -> Nil {
  use reader <- with_database
  use ends <- list.each([True, False])
  let assert Ok(url) = queue_database_url()
  use database <- with_settings(
    postgres.settings(url)
    |> postgres.with_pool_size(1)
    |> postgres.with_statement_deadline(1500)
    |> postgres.with_unique_lock_wait(100),
  )
  let queue = unique("settler-starved")
  let table = rows_table(database, queue)
  let worker = case ends {
    True ->
      plain(queue)
      |> worker.with_ending(fn(transaction, ending) {
        process.sleep(1000)
        insert_row(transaction, table, ended.job_id(ending))
      })
    False -> settled_as_failed(queue)
  }
  let claimed = claim(database, worker, "discard")
  case ends {
    True -> finish(claimed) |> should.equal(Ok(True))
    False -> abandon(claimed)
  }
  let next = fn() {
    case ends {
      True ->
        settler.end_one(database, claimed.duties, lease_ms, [])
        |> result.map(ending.outcome_job_id)
      False ->
        settler.settle_one(database, claimed.duties, lease_ms, [])
        |> result.map(settlement.outcome_job_id)
    }
  }
  run(
    Starved(
      database:,
      reader:,
      table:,
      job_id: id(claimed),
      next:,
      rows: case ends {
        True -> 1
        False -> 0
      },
    ),
  )
}

/// Whether the job still waits, due and without a counted try.
fn is_due_again(starved: Starved) -> Bool {
  let assert Ok(pog.Returned(rows: [due], ..)) =
    pog.query(
      "SELECT state IN ('executing', 'uncertain') AND COALESCE(settle_at, '-infinity') <= now() AND COALESCE(settle_tries, 0) = 0 FROM grind_jobs WHERE id = $1",
    )
    |> pog.parameter(pog.int(starved.job_id))
    |> pog.returning(decode.field(0, decode.bool, decode.success))
    |> pog.execute(on: postgres.connection(starved.reader))
  due
}

/// Queues for a connection now and keeps it for `ms`, without a transaction,
/// which the server would end when it is idle for too long.
fn hold(database: postgres.Database, ms: Int) -> process.Subject(Nil) {
  let done = process.new_subject()
  process.spawn(fn() {
    let assert Ok(Nil) = {
      use _ <- store.session_safely(postgres.connection(database), 10_000)
      process.sleep(ms)
      #(store.ReturnSession, Ok(Nil))
    }
    process.send(done, Nil)
  })
  process.sleep(50)
  done
}

// -- Support ----------------------------------------------------------------------------

const lease_ms = 30_000

fn job_of(worker: worker.Worker(String, String, String), input: String) {
  public_job.new(worker, input)
}

fn writing(
  worker: worker.Worker(String, String, String),
  table: String,
) -> worker.Worker(String, String, String) {
  worker.with_ending(worker, fn(transaction, ending) {
    insert_row(transaction, table, ended.job_id(ending))
  })
}

fn versioned_codec(version: String) -> worker.Codec(String) {
  string_codec() |> worker.with_codec_version(version)
}

fn settled_as_failed(queue: String) -> worker.Worker(String, String, String) {
  plain(queue)
  |> worker.with_abandonment(worker.HoldUncertain)
  |> worker.with_settlement(fn(_, _) {
    Ok(worker.ConfirmFailure("the provider never answered"))
  })
}

fn duties(worker: worker.Worker(String, String, String)) -> registry.Duties {
  registry.duties(registered(worker))
}

fn registered(
  worker: worker.Worker(String, String, String),
) -> registry.Registry {
  let assert Ok(workers) = registry.new(worker.queue)
  let assert Ok(workers) = registry.register(workers, worker)
  workers
}

/// Reports as a node that runs only `worker`.
fn report(
  database: postgres.Database,
  worker: worker.Worker(String, String, String),
) -> Nil {
  unrunnable.report(database, unrunnable.accepted([registered(worker)]))
}

/// Expires the job's lease and lets the cross-queue scan hold it uncertain.
fn abandon(claimed: Claimed) -> Nil {
  update_job(claimed, "lease_expires_at = clock_timestamp()")
  let assert Ok(_) =
    postgres.quarantine_expired(claimed.database, limit: 10_000)
  state(claimed) |> should.equal(job.Uncertain)
}

fn settle(claimed: Claimed) -> settlement.Outcome {
  let assert Ok(outcome) =
    settler.settle_one(claimed.database, claimed.duties, lease_ms, [])
  outcome
}
