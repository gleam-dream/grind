//// The transaction that ends a job together with its worker's own write
//// (docs/design/design.typ, "Answers and endings"): one acknowledgement that
//// stores the answer, then one try at a time.

import exception
import fault_proxy
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import gleeunit/should
import grind/ended
import grind/ending/support.{
  type Claimed, claim, claimed_again, count_rows, drain, finish, id, insert_row,
  is_repaired, make_due, owner, plain, receipts, repair, rows_table, state,
  try_ending, unique, update_job, with_database, with_settings,
  with_short_deadline, with_url,
}
import grind/internal/attempt
import grind/internal/ending
import grind/internal/job
import grind/internal/postgres
import grind/internal/worker as definition
import grind/support/diagnostics
import grind/support/env.{unique_test_run_id}
import grind/support/observers.{detach}
import grind/support/syncrep
import grind/telemetry
import grind/testing
import grind/worker
import one_shot
import pog
import sinal/correlation

// -- Endings that call the function ------------------------------------------

pub fn postgres_a_discard_commits_with_the_write_test() {
  ends("discard", "discard", fn(w) { w }, fn(_) { Nil })
  |> committed_as(Ending(
    job.Discarded,
    ended.Discarded("nothing to import"),
    Some("nothing to import"),
  ))
}

pub fn postgres_the_last_attempt_commits_with_the_write_test() {
  ends("exhausted", "fail", worker.with_max_attempts(_, 1), fn(_) { Nil })
  |> committed_as(Ending(
    job.BusinessFailed,
    ended.BudgetExhausted("rejected by the provider"),
    Some("worker returned an application error"),
  ))
}

pub fn postgres_a_declined_retry_commits_with_the_write_test() {
  ends(
    "declined",
    "fail",
    worker.with_retry_policy(_, fn(_, _) { worker.DoNotRetry }),
    fn(_) { Nil },
  )
  |> committed_as(Ending(
    job.BusinessFailed,
    ended.RetryDeclined("rejected by the provider"),
    Some("worker returned an application error"),
  ))
}

pub fn postgres_the_snooze_limit_commits_with_the_write_test() {
  ends("snoozes", "snooze", worker.with_max_snoozes(_, 0), fn(_) { Nil })
  |> committed_as(Ending(
    job.BusinessFailed,
    ended.SnoozeLimitReached(snoozes: 0, reason: "not ready"),
    Some("snooze limit reached after 0 snoozes: not ready"),
  ))
}

pub fn postgres_a_cancelling_handler_commits_with_the_write_test() {
  ends("cancels", "cancel", fn(w) { w }, fn(_) { Nil })
  |> committed_as(Ending(
    job.Cancelled,
    ended.Cancelled(ended.ByHandler("withdrawn")),
    Some("withdrawn"),
  ))
}

/// The handler asked for a retry, a snooze or a terminal failure; what
/// commits is the cancellation.
pub fn postgres_a_pending_cancellation_commits_with_the_write_test() {
  use input <- list.each(["fail", "snooze", "discard", "cancel"])
  ends("pending-" <> input, input, fn(w) { w }, fn(claimed) {
    update_job(claimed, "cancel_requested_at = clock_timestamp()")
  })
  |> committed_as(Ending(
    job.Cancelled,
    ended.Cancelled(ended.ByCaller),
    Some("cancelled by caller"),
  ))
}

pub fn postgres_an_output_the_codec_refuses_commits_with_the_write_test() {
  ends("refused", "unstorable", fn(w) { w }, fn(_) { Nil })
  |> committed_as(Ending(
    job.RuntimeFailed,
    ended.ResultRefused("not a value this worker stores"),
    Some(
      "output codec rejected the handler's output: not a value this worker stores",
    ),
  ))
}

/// The snooze limit was passed too, but the cancellation decided.
pub fn postgres_a_cancellation_at_the_snooze_limit_decides_test() {
  ends("pending-limit", "snooze", worker.with_max_snoozes(_, 0), fn(claimed) {
    update_job(claimed, "cancel_requested_at = clock_timestamp()")
  })
  |> committed_as(Ending(
    job.Cancelled,
    ended.Cancelled(ended.ByCaller),
    Some("cancelled by caller"),
  ))
}

/// PostgreSQL refuses the output, so the answer that is stored is the
/// refusal.
pub fn postgres_an_output_the_database_refuses_commits_with_the_write_test() {
  use database <- with_database
  let queue = unique("ending-db-refused")
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let claimed =
    claim(database, plain(queue) |> writing(table, seen), "anything")

  attempt.acknowledge(
    database,
    queue,
    owner,
    claimed.claim,
    definition.ExecutedSuccess("1", "\"\\u0000\""),
  )
  |> should.equal(Ok(attempt.WaitsForEnding))
  let assert ending.Ended(..) = try_ending(claimed)

  state(claimed) |> should.equal(job.RuntimeFailed)
  drain(seen)
  |> list.map(ended.cause)
  |> should.equal([
    ended.ResultRefused(definition.storage_refusal_reason("22P05")),
  ])
  count_rows(database, table) |> should.equal(1)
}

pub fn postgres_the_function_reads_the_job_that_is_ending_test() {
  use database <- with_database
  let queue = unique("ending-facts")
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let claimed = claim(database, plain(queue) |> writing(table, seen), "discard")

  finish(claimed) |> should.equal(Ok(True))
  let assert ending.Ended(..) = try_ending(claimed)

  let assert [ending] = drain(seen)
  ended.job_id(ending) |> should.equal(id(claimed))
  ended.input(ending) |> should.equal("discard")
  ended.attempt(ending) |> should.equal(1)
  ended.correlation(ending)
  |> should.equal(
    attempt.diagnostic_context(claimed.claim, queue, owner).ref.correlation,
  )
}

// -- Results that do not call it ---------------------------------------------

pub fn postgres_other_results_never_call_the_function_test() {
  use database <- with_database
  use #(input, expected) <- list.each([
    #("done", job.Succeeded),
    #("fail", job.Retryable),
    #("snooze", job.Scheduled),
    #("unsure", job.Uncertain),
  ])
  let queue = unique("ending-not-" <> input)
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let claimed = claim(database, plain(queue) |> writing(table, seen), input)

  finish(claimed) |> should.equal(Ok(True))

  state(claimed) |> should.equal(expected)
  try_ending(claimed) |> should.equal(ending.NothingDue)
  drain(seen) |> should.equal([])
  count_rows(database, table) |> should.equal(0)
}

pub fn postgres_input_that_does_not_decode_never_calls_the_function_test() {
  use database <- with_database
  let queue = unique("ending-undecodable")
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let worker = plain(queue) |> writing(table, seen)
  let assert Ok(handle) = postgres.submit(database, queue, worker, "discard")
  let assert Ok(_) =
    pog.query("UPDATE grind_jobs SET input = '7'::jsonb WHERE id = $1")
    |> pog.parameter(pog.int(job.id_value(handle)))
    |> pog.execute(on: postgres.connection(database))
  let claimed = claimed_again(database, worker, handle)

  finish(claimed) |> should.equal(Ok(True))

  state(claimed) |> should.equal(job.RuntimeFailed)
  try_ending(claimed) |> should.equal(ending.NothingDue)
  drain(seen) |> should.equal([])
}

/// The codec changed while the answer waited. The answer stays.
pub fn postgres_an_answer_whose_input_no_longer_decodes_waits_test() {
  use database <- with_database
  let queue = unique("ending-undecodable-later")
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let claimed = claim(database, plain(queue) |> writing(table, seen), "discard")
  finish(claimed) |> should.equal(Ok(True))
  update_job(claimed, "input = '7'::jsonb")

  let assert ending.TryFailed(_, ending.Undecodable(_)) = try_ending(claimed)

  state(claimed) |> should.equal(job.Executing)
  drain(seen) |> should.equal([])
}

pub fn postgres_a_stale_attempt_never_calls_the_function_test() {
  use database <- with_database
  let queue = unique("ending-stale")
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let worker = plain(queue) |> writing(table, seen)

  // Its lease expired.
  let expired = claim(database, worker, "discard")
  update_job(expired, "lease_expires_at = clock_timestamp()")
  let assert Error(postgres.QueueAckStale(..)) = finish(expired)
  state(expired) |> should.equal(job.Executing)

  // Another attempt owns the job.
  let replaced = claim(database, worker, "discard")
  update_job(replaced, "attempt_epoch = attempt_epoch + 1")
  let assert Error(postgres.QueueAckStale(..)) = finish(replaced)
  state(replaced) |> should.equal(job.Executing)

  // Its job already ended.
  let finished = claim(database, worker, "discard")
  update_job(
    finished,
    "state = 'cancelled', attempt_owner = NULL, lease_expires_at = NULL, finished_at = clock_timestamp()",
  )
  let assert Error(_) = finish(finished)

  try_ending(finished) |> should.equal(ending.NothingDue)
  drain(seen) |> should.equal([])
  count_rows(database, table) |> should.equal(0)
}

// -- Failures of the function -------------------------------------------------

pub fn postgres_a_refused_write_changes_nothing_then_commits_test() {
  let write = fn(transaction, table, job_id) {
    let assert Ok(Nil) = insert_row(transaction, table, job_id)
    Error("the import is locked")
  }
  fails_then_ends("refusal", write, telemetry.EndingFunctionFailed)
}

pub fn postgres_a_raise_changes_nothing_then_commits_test() {
  let write = fn(transaction, table, job_id) {
    let assert Ok(Nil) = insert_row(transaction, table, job_id)
    panic as "a bug in the ending function"
  }
  fails_then_ends("raise", write, telemetry.EndingFunctionCrashed)
}

/// The function's process ends without an exception, as when a process it
/// linked to crashes. The settler, for which this one stands in, goes on.
pub fn postgres_a_linked_crash_changes_nothing_then_commits_test() {
  let write = fn(transaction, table, job_id) {
    let assert Ok(Nil) = insert_row(transaction, table, job_id)
    process.kill(process.self())
    Ok(Nil)
  }
  fails_then_ends("linked", write, telemetry.EndingFunctionCrashed)
}

pub fn postgres_a_hang_changes_nothing_then_commits_test() {
  let write = fn(transaction, table, job_id) {
    let assert Ok(Nil) = insert_row(transaction, table, job_id)
    process.sleep(60_000)
    Ok(Nil)
  }
  fails_then_ends("hang", write, telemetry.EndingFunctionTimedOut)
}

pub fn postgres_a_swallowed_failed_statement_changes_nothing_test() {
  let write = fn(transaction, table, job_id) {
    let assert Ok(Nil) = insert_row(transaction, table, job_id)
    let _ =
      pog.query("SELECT no_such_column FROM pg_class")
      |> pog.execute(on: transaction)
    Ok(Nil)
  }
  fails_then_ends("swallowed", write, telemetry.EndingFunctionFailed)
}

pub fn postgres_a_replaced_transaction_changes_nothing_test() {
  let write = fn(transaction, table, job_id) {
    let assert Ok(_) = pog.query("ROLLBACK") |> pog.execute(on: transaction)
    let assert Ok(_) = pog.query("BEGIN") |> pog.execute(on: transaction)
    insert_row(transaction, table, job_id)
  }
  fails_then_ends("replaced", write, telemetry.EndingTransactionEnded)
}

/// Grind cannot take back a COMMIT the function sends. The writes before it
/// are kept, nothing after it commits, and the answer waits for the next try.
pub fn postgres_a_function_that_commits_keeps_the_answer_test() {
  use database <- with_database
  let queue = unique("ending-commits")
  let table = rows_table(database, queue)
  let calls = process.new_subject()
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_ending(fn(transaction, ending) {
          process.send(calls, Nil)
          let job_id = ended.job_id(ending)
          let assert Ok(Nil) = insert_row(transaction, table, job_id)
          let assert Ok(_) = pog.query("COMMIT") |> pog.execute(on: transaction)
          let assert Ok(_) = pog.query("BEGIN") |> pog.execute(on: transaction)
          insert_row(transaction, table, job_id)
        }),
      "discard",
    )

  finish(claimed) |> should.equal(Ok(True))
  try_ending(claimed)
  |> should.equal(ending.TryFailed(id(claimed), ending.TransactionEnded))

  state(claimed) |> should.equal(job.Executing)
  count_rows(database, table) |> should.equal(1)
  drain(calls) |> should.equal([Nil])
}

/// SQLSTATE class 22 from the function's own statement. Grind rewrites a
/// result PostgreSQL refuses that way as a runtime failure; the stored answer
/// is not one.
pub fn postgres_a_data_error_of_the_function_keeps_the_result_test() {
  let divide = fn(transaction) {
    pog.query("SELECT 1 / 0") |> pog.execute(on: transaction)
  }
  use #(name, write, failure) <- list.each([
    #(
      "returned",
      fn(transaction, _, _) {
        let assert Error(error) = divide(transaction)
        Error(string.inspect(error))
      },
      telemetry.EndingFunctionFailed,
    ),
    #(
      "swallowed",
      fn(transaction, _, _) {
        let _ = divide(transaction)
        Ok(Nil)
      },
      telemetry.EndingFunctionFailed,
    ),
    #(
      "raised",
      fn(transaction, _, _) {
        let assert Ok(_) = divide(transaction)
        Ok(Nil)
      },
      telemetry.EndingFunctionCrashed,
    ),
  ])
  fails_then_ends("data-" <> name, write, failure)
}

/// The same error, raised by the COMMIT.
pub fn postgres_a_data_error_at_the_commit_keeps_the_result_test() {
  a_refused_commit_ends_nothing("PERFORM 1 / 0")
}

/// The driver reports a violated constraint in its own form.
pub fn postgres_a_violated_constraint_at_the_commit_keeps_the_result_test() {
  a_refused_commit_ends_nothing(
    "RAISE EXCEPTION 'no parent' USING ERRCODE = 'foreign_key_violation', CONSTRAINT = 'parent', DETAIL = 'none'",
  )
}

fn a_refused_commit_ends_nothing(raise: String) -> Nil {
  use database <- with_database
  let queue = unique("ending-deferred")
  let suffix = int.to_string(unique_test_run_id())
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let connection = postgres.connection(database)
  let assert Ok(_) =
    pog.query(
      "CREATE FUNCTION public.ending_deferred_"
      <> suffix
      <> "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
      <> raise
      <> "; RETURN NULL; END $$",
    )
    |> pog.execute(on: connection)
  let assert Ok(_) =
    pog.query(
      "CREATE CONSTRAINT TRIGGER deferred AFTER INSERT ON "
      <> table
      <> " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.ending_deferred_"
      <> suffix
      <> "()",
    )
    |> pog.execute(on: connection)
  let claimed = claim(database, plain(queue) |> writing(table, seen), "discard")

  finish(claimed) |> should.equal(Ok(True))
  let assert ending.TryFailed(_, ending.FunctionFailed(_)) = try_ending(claimed)
  state(claimed) |> should.equal(job.Executing)

  let assert Ok(_) =
    pog.query("DROP TRIGGER deferred ON " <> table)
    |> pog.execute(on: connection)
  make_due(claimed)
  let assert ending.Ended(..) = try_ending(claimed)
  state(claimed) |> should.equal(job.Discarded)
  count_rows(database, table) |> should.equal(1)
}

// -- Lost commit replies -------------------------------------------------------

pub fn postgres_a_lost_commit_reply_applies_the_write_once_test() {
  use #(claimed, _, seen, table) <- losing_a_commit(
    "ending-lost-reply",
    fault_proxy.DropReply,
  )
  finish(claimed) |> should.equal(Ok(True))

  // The commit applied both, so nothing is due any more.
  try_ending(claimed) |> should.equal(ending.CommitUnknown(id(claimed)))
  try_ending(claimed) |> should.equal(ending.NothingDue)

  state(claimed) |> should.equal(job.Discarded)
  drain(seen) |> list.length |> should.equal(1)
  count_rows(claimed.database, table) |> should.equal(1)
  receipts(claimed.database, id(claimed)) |> should.equal(1)
}

pub fn postgres_a_commit_that_never_arrived_is_applied_by_the_retry_test() {
  use #(claimed, faults, seen, table) <- losing_a_commit(
    "ending-lost-commit",
    fault_proxy.DropRequest,
  )
  finish(claimed) |> should.equal(Ok(True))

  try_ending(claimed) |> should.equal(ending.CommitUnknown(id(claimed)))
  let assert Ok(fault_proxy.CommitSeen(_, port)) = process.receive(faults, 0)
  state(claimed) |> should.equal(job.Executing)
  count_rows(claimed.database, table) |> should.equal(0)
  // The server still holds the row lock of the half-open session.
  let assert Ok(_) =
    pog.query(
      "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE client_port = $1",
    )
    |> pog.parameter(pog.int(port))
    |> pog.execute(on: postgres.connection(claimed.database))

  make_due(claimed)
  let assert ending.Ended(..) = try_ending(claimed)

  state(claimed) |> should.equal(job.Discarded)
  drain(seen) |> list.length |> should.equal(2)
  count_rows(claimed.database, table) |> should.equal(1)
}

/// The COMMIT was sent and cut at the deadline while it waited for a standby
/// that never answers, so the outcome is unknown rather than failed.
pub fn postgres_a_commit_cut_at_the_deadline_applies_the_write_once_test() {
  use database <- with_short_deadline
  let queue = unique("ending-commit-cut")
  let table = rows_table(database, queue)
  let calls = process.new_subject()
  let connection = postgres.connection(database)
  syncrep.require_syncrep_cluster_configured(connection)
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_ending(fn(transaction, ending) {
          process.send(calls, Nil)
          let assert Ok(_) =
            pog.query("SET LOCAL synchronous_commit = on")
            |> pog.execute(on: transaction)
          insert_row(transaction, table, ended.job_id(ending))
        }),
      "discard",
    )

  finish(claimed) |> should.equal(Ok(True))
  try_ending(claimed) |> should.equal(ending.CommitUnknown(id(claimed)))
  let assert Ok(parked) =
    syncrep.wait_for_syncrep_trigger_backend(connection, 200)
  let _ = syncrep.terminate_backend(connection, parked)
  let assert Ok(Nil) = syncrep.wait_for_backend_gone(connection, parked, 500)

  try_ending(claimed) |> should.equal(ending.NothingDue)
  state(claimed) |> should.equal(job.Discarded)
  drain(calls) |> should.equal([Nil])
  count_rows(database, table) |> should.equal(1)
}

// -- The transaction it runs in -------------------------------------------------

/// On a pool shared with the application, the function's unqualified names
/// resolve as the application's do, and Grind's receipt still goes to its
/// own schema, whatever the function set.
pub fn postgres_the_function_writes_under_the_application_search_path_test() {
  use url <- with_url
  let suffix = int.to_string(unique_test_run_id())
  let assert Ok(config) =
    pog.url_config(process.new_name("grind_ending_shared"), url)
  use database <- with_settings(
    postgres.settings_from_config(config)
    |> postgres.with_schema("ending_shared_" <> suffix),
  )
  let queue = unique("ending-shared")
  let table = "rows_" <> suffix
  let assert Ok(_) =
    pog.query("CREATE TABLE public." <> table <> " (job_id bigint NOT NULL)")
    |> pog.execute(on: postgres.connection(database))
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_ending(fn(transaction, ending) {
          let written = insert_row(transaction, table, ended.job_id(ending))
          let assert Ok(_) =
            pog.query("SET LOCAL search_path = pg_catalog")
            |> pog.execute(on: transaction)
          written
        }),
      "discard",
    )

  finish(claimed) |> should.equal(Ok(True))
  let assert ending.Ended(..) = try_ending(claimed)

  state(claimed) |> should.equal(job.Discarded)
  count_rows(database, "public." <> table) |> should.equal(1)
}

/// As in a settlement, whatever the session's default is. A pooler can drop
/// the startup parameter that pins it, which the `SET` stands in for.
pub fn postgres_the_function_runs_under_read_committed_test() {
  use url <- with_url
  let assert Ok(config) =
    pog.url_config(process.new_name("grind_ending_rr"), url)
  use database <- with_settings(
    config |> pog.pool_size(1) |> postgres.settings_from_config,
  )
  let queue = unique("ending-rr")
  let table = rows_table(database, queue)
  let isolations = process.new_subject()
  let reading =
    plain(queue)
    |> worker.with_ending(fn(transaction, ending) {
      process.send(isolations, isolation(transaction))
      insert_row(transaction, table, ended.job_id(ending))
    })
  let claimed = claim(database, reading, "discard")
  let connection = postgres.connection(database)
  let assert Ok(_) =
    pog.query("SET default_transaction_isolation = 'repeatable read'")
    |> pog.execute(on: connection)
  isolation(connection) |> should.equal("repeatable read")

  finish(claimed) |> should.equal(Ok(True))
  let assert ending.Ended(..) = try_ending(claimed)

  drain(isolations) |> should.equal(["read committed"])
  state(claimed) |> should.equal(job.Discarded)
  count_rows(database, table) |> should.equal(1)
}

fn isolation(connection: pog.Connection) -> String {
  let assert Ok(pog.Returned(rows: [level], ..)) =
    pog.query("SELECT current_setting('transaction_isolation')")
    |> pog.returning(decode.field(0, decode.string, decode.success))
    |> pog.execute(on: connection)
  level
}

// -- What the acknowledgement costs -----------------------------------------------

/// Storing and ending are two statements in one transaction when no ending
/// waits. An answer that waits, and a success, cost one.
pub fn postgres_an_acknowledgement_sends_no_statement_too_many_test() {
  use database <- with_database
  let seen = process.new_subject()
  use #(name, with_ending, input, updates) <- list.each([
    #("none", False, "discard", 2),
    #("none-done", False, "done", 1),
    #("waits", True, "discard", 1),
    #("done", True, "done", 1),
  ])
  let queue = unique("ending-cost-" <> name)
  let table = rows_table(database, queue)
  let worker = case with_ending {
    True -> plain(queue) |> writing(table, seen)
    False -> plain(queue)
  }
  let expected =
    list.flatten([
      ["begin", "SELECT receipt.command_id"],
      list.repeat("UPDATE grind_jobs", updates),
      ["INSERT INTO grind_job_acknowledgements", "commit"],
    ])

  let #(result, statements, spawned) =
    finish_traced(claim(database, worker, input))

  should.be_ok(result)
  heads(statements, expected) |> should.equal(expected)
  spawned |> should.equal(0)
}

pub fn postgres_a_try_leaves_no_message_behind_test() {
  use database <- with_database
  let queue = unique("ending-mailbox")
  let table = rows_table(database, queue)
  let claimed =
    claim(
      database,
      plain(queue)
        |> worker.with_ending(fn(transaction, ending) {
          insert_row(transaction, table, ended.job_id(ending))
        }),
      "discard",
    )
  finish(claimed) |> should.equal(Ok(True))
  let before = message_queue_len()

  let assert ending.Ended(..) = try_ending(claimed)

  count_rows(database, table) |> should.equal(1)
  message_queue_len() |> should.equal(before)
}

// -- Test support for applications -------------------------------------------------

pub fn testing_ended_builds_what_the_function_receives_test() {
  let ending =
    testing.ended(
      job_id: 7,
      input: "import 12",
      attempt: 3,
      cause: ended.SnoozeLimitReached(snoozes: 4, reason: "not ready"),
    )
  ended.job_id(ending) |> should.equal(7)
  ended.input(ending) |> should.equal("import 12")
  ended.attempt(ending) |> should.equal(3)
  ended.cause(ending)
  |> should.equal(ended.SnoozeLimitReached(snoozes: 4, reason: "not ready"))
  ended.correlation(ending)
  |> should.equal(correlation.from_key("grind-job-7"))
}

// -- Support -------------------------------------------------------------------------

type Ending {
  Ending(
    committed: job.State,
    cause: ended.Cause(String),
    description: Option(String),
  )
}

/// Gives the worker an ending that reports each call and writes one row.
fn writing(
  worker: worker.Worker(String, String, String),
  table: String,
  seen: process.Subject(ended.Ended(String, String)),
) -> worker.Worker(String, String, String) {
  worker.with_ending(worker, fn(transaction, ending) {
    process.send(seen, ending)
    insert_row(transaction, table, ended.job_id(ending))
  })
}

/// Runs one attempt to its ending and returns what committed and what the
/// function saw, after checking that it ran once and its row committed.
/// `None` without a test database.
fn ends(
  name: String,
  input: String,
  configure: fn(worker.Worker(String, String, String)) ->
    worker.Worker(String, String, String),
  before_acknowledgement: fn(Claimed) -> Nil,
) -> Option(Ending) {
  let endings = process.new_subject()
  with_database(fn(database) {
    let queue = unique("ending-" <> name)
    let table = rows_table(database, queue)
    let seen = process.new_subject()
    let claimed =
      claim(database, plain(queue) |> configure |> writing(table, seen), input)
    before_acknowledgement(claimed)

    finish(claimed) |> should.equal(Ok(True))
    state(claimed) |> should.equal(job.Executing)
    count_rows(database, table) |> should.equal(0)
    let assert ending.Ended(..) = try_ending(claimed)

    count_rows(database, table) |> should.equal(1)
    receipts(database, id(claimed)) |> should.equal(1)
    let assert [ending] = drain(seen)
    process.send(
      endings,
      Ending(
        committed: state(claimed),
        cause: ended.cause(ending),
        description: description(claimed),
      ),
    )
  })
  option.from_result(process.receive(endings, within: 0))
}

fn committed_as(actual: Option(Ending), expected: Ending) -> Nil {
  case actual {
    None -> Nil
    Some(actual) -> actual |> should.equal(expected)
  }
}

/// The first try runs `write` and must leave the job, its answer and the row as
/// they were. The second one's function succeeds, and the handler's own failure
/// commits with the row.
fn fails_then_ends(
  name: String,
  write: fn(pog.Connection, String, Int) -> Result(Nil, String),
  failure: telemetry.EndingFailure,
) -> Nil {
  use database <- with_short_deadline
  let queue = unique("ending-" <> name)
  let table = rows_table(database, queue)
  let worker =
    plain(queue)
    |> worker.with_max_attempts(1)
    |> worker.with_ending(fn(transaction, ending) {
      case is_repaired(transaction, table) {
        False -> write(transaction, table, ended.job_id(ending))
        True -> insert_row(transaction, table, ended.job_id(ending))
      }
    })
  let claimed = claim(database, worker, "fail")
  let #(failures, attachment) =
    diagnostics.capture(telemetry.ending_failed(), fn(metadata) {
      metadata.ref.job_id == id(claimed)
    })
  use <- exception.defer(fn() { detach(attachment) })

  finish(claimed) |> should.equal(Ok(True))
  let assert ending.TryFailed(..) = try_ending(claimed)

  state(claimed) |> should.equal(job.Executing)
  count_rows(database, table) |> should.equal(0)
  drain(failures)
  |> list.map(fn(sample) { #({ sample.1 }.failure, { sample.1 }.ending_try) })
  |> should.equal([#(failure, 1)])

  // Postponed by one lease.
  try_ending(claimed) |> should.equal(ending.NothingDue)
  repair(database, table)
  make_due(claimed)
  let assert ending.Ended(..) = try_ending(claimed)

  state(claimed) |> should.equal(job.BusinessFailed)
  count_rows(database, table) |> should.equal(1)
  receipts(database, id(claimed)) |> should.equal(1)
  drain(failures) |> should.equal([])
}

/// One claimed discard whose database connection runs through a fault proxy. It
/// drops the `COMMIT` of the first try. The function arms it, since the take
/// before the try sends a `COMMIT` too.
fn losing_a_commit(
  name: String,
  action: fault_proxy.DropAction,
  run: fn(
    #(
      Claimed,
      process.Subject(fault_proxy.ProxyEvent),
      process.Subject(ended.Ended(String, String)),
      String,
    ),
  ) -> Nil,
) -> Nil {
  use url <- with_url
  let assert Ok(config) =
    pog.url_config(process.new_name("grind_ending_proxy"), url)
  let assert Ok(#(proxy, port)) = fault_proxy.start(config.host, config.port)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  use database <- with_settings(
    pog.Config(..config, host: "127.0.0.1", port:)
    |> postgres.settings_from_config
    |> postgres.with_statement_deadline(1500)
    |> postgres.with_unique_lock_wait(100),
  )
  let queue = unique(name)
  let table = rows_table(database, queue)
  let seen = process.new_subject()
  let faults = process.new_subject()
  let first_try = one_shot.armed()
  let worker =
    plain(queue)
    |> writing(table, seen)
    |> worker.with_ending(fn(_, _) {
      case one_shot.take(first_try) {
        True ->
          fault_proxy.arm(
            proxy,
            fault_proxy.Armed(fault_proxy.OnCommit, action),
            faults,
          )
        False -> Nil
      }
      Ok(Nil)
    })
  run(#(claim(database, worker, "discard"), faults, seen, table))
}

fn description(claimed: Claimed) -> Option(String) {
  let assert Ok(pog.Returned(rows: [description], ..)) =
    pog.query("SELECT failure_description FROM grind_jobs WHERE id = $1")
    |> pog.parameter(pog.int(id(claimed)))
    |> pog.returning(decode.field(
      0,
      decode.optional(decode.string),
      decode.success,
    ))
    |> pog.execute(on: postgres.connection(claimed.database))
  description
}

fn finish_traced(
  claimed: Claimed,
) -> #(Result(attempt.Acknowledged, postgres.QueueRunError), List(String), Int) {
  let executed = attempt.execute_claim_inline(claimed.claim)
  statements_and_spawns(fn() {
    attempt.acknowledge(
      claimed.database,
      claimed.queue,
      owner,
      claimed.claim,
      executed,
    )
  })
}

/// Each statement cut to the expected one's length, so a difference shows.
fn heads(statements: List(String), expected: List(String)) -> List(String) {
  case statements, expected {
    [statement, ..statements], [head, ..expected] -> [
      string.slice(statement, 0, string.length(head)),
      ..heads(statements, expected)
    ]
    rest, _ -> rest
  }
}

@external(erlang, "grind_trace", "statements_and_spawns")
fn statements_and_spawns(run: fn() -> a) -> #(a, List(String), Int)

@external(erlang, "grind_test_env", "message_queue_len")
fn message_queue_len() -> Int
