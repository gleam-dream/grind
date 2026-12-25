//// Shared setup for the ending tests: a worker whose handler answers what
//// its input asks for, a table its ending function writes to, and one
//// claimed attempt at a time.

import exception
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/json
import gleam/option.{Some}
import gleam/result
import gleam/string
import gleam/time/duration
import grind/internal/attempt
import grind/internal/ending
import grind/internal/job
import grind/internal/postgres
import grind/internal/queue/settler
import grind/internal/registry
import grind/support/env.{queue_database_url, unique_test_run_id}
import grind/worker
import pog

pub const owner = "ending-node"

const lease_ms = 30_000

pub fn with_url(run: fn(String) -> Nil) -> Nil {
  case queue_database_url() {
    Error(Nil) -> Nil
    Ok(url) -> run(url)
  }
}

pub fn with_database(run: fn(postgres.Database) -> Nil) -> Nil {
  use url <- with_url
  with_settings(postgres.settings(url), run)
}

/// A database with a schema of its own, for what covers a whole schema.
pub fn with_own_schema(run: fn(postgres.Database) -> Nil) -> Nil {
  use url <- with_url
  postgres.settings(url)
  |> postgres.with_schema("ending_" <> int.to_string(unique_test_run_id()))
  |> with_settings(run)
}

/// A database with the shortest storage deadline.
pub fn with_short_deadline(run: fn(postgres.Database) -> Nil) -> Nil {
  use url <- with_url
  postgres.settings(url)
  |> postgres.with_statement_deadline(1500)
  |> postgres.with_unique_lock_wait(100)
  |> with_settings(run)
}

pub fn with_settings(
  settings: postgres.Settings,
  run: fn(postgres.Database) -> Nil,
) -> Nil {
  let assert Ok(validated) = postgres.validate(settings)
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let assert Ok(Nil) = postgres.migrate(database)
  run(database)
}

pub fn unique(prefix: String) -> String {
  prefix <> "-" <> int.to_string(unique_test_run_id())
}

pub fn string_codec() -> worker.Codec(String) {
  worker.codec(worker.infallible(json.string), decode.string)
}

/// A worker without an ending. Its input names what the handler returns.
/// Two attempts, no snooze.
pub fn plain(queue: String) -> worker.Worker(String, String, String) {
  let picky =
    worker.codec(
      fn(value) {
        case value {
          "unstorable" -> Error("not a value this worker stores")
          _ -> Ok(json.string(value))
        }
      },
      decode.string,
    )
  worker.responding(
    "ending.worker",
    input: string_codec(),
    output: picky,
    handle: fn(_context, input) {
      case input {
        "discard" -> worker.Discarded("nothing to import")
        "cancel" -> worker.Cancelled("withdrawn")
        "fail" -> worker.Failed("rejected by the provider")
        "snooze" -> worker.Snoozed(duration.seconds(60), "not ready")
        "unsure" -> worker.Uncertain("the provider did not answer")
        output -> worker.Succeeded(output)
      }
    },
  )
  |> worker.with_queue(queue)
  |> worker.with_error_codec(string_codec())
  |> worker.with_max_attempts(2)
}

/// A table named after the queue, which the ending functions write to.
pub fn rows_table(database: postgres.Database, queue: String) -> String {
  let table = "public.\"rows_" <> queue <> "\""
  let assert Ok(_) =
    pog.query("CREATE TABLE " <> table <> " (job_id bigint NOT NULL)")
    |> pog.execute(on: postgres.connection(database))
  table
}

pub fn insert_row(
  transaction: pog.Connection,
  table: String,
  job_id: Int,
) -> Result(Nil, String) {
  pog.query("INSERT INTO " <> table <> " (job_id) VALUES ($1)")
  |> pog.parameter(pog.int(job_id))
  |> pog.execute(on: transaction)
  |> result.replace(Nil)
  |> result.map_error(string.inspect)
}

pub fn count_rows(database: postgres.Database, table: String) -> Int {
  count_rows_in(postgres.connection(database), table)
}

/// The same count, inside an open transaction.
pub fn count_rows_in(connection: pog.Connection, table: String) -> Int {
  count(connection, "SELECT count(*) FROM " <> table <> " WHERE job_id > 0")
}

/// Marks what made an ending function fail as repaired. The mark is a row
/// for job 0, since each run of the function has its own process.
pub fn repair(database: postgres.Database, table: String) -> Nil {
  let assert Ok(Nil) = insert_row(postgres.connection(database), table, 0)
  Nil
}

pub fn is_repaired(transaction: pog.Connection, table: String) -> Bool {
  let assert Ok(pog.Returned(rows: [repaired], ..)) =
    pog.query("SELECT EXISTS (SELECT 1 FROM " <> table <> " WHERE job_id = 0)")
    |> pog.returning(decode.field(0, decode.bool, decode.success))
    |> pog.execute(on: transaction)
  repaired
}

pub fn receipts(database: postgres.Database, job_id: Int) -> Int {
  count(
    postgres.connection(database),
    "SELECT count(*) FROM grind_job_acknowledgements WHERE job_id = "
      <> int.to_string(job_id),
  )
}

fn count(connection: pog.Connection, sql: String) -> Int {
  let assert Ok(pog.Returned(rows: [count], ..)) =
    pog.query(sql)
    |> pog.returning(decode.field(0, decode.int, decode.success))
    |> pog.execute(on: connection)
  count
}

/// One submitted, claimed and run job, before its acknowledgement.
pub type Claimed {
  Claimed(
    database: postgres.Database,
    queue: String,
    handle: job.JobHandle(String, String, String),
    claim: attempt.ClaimedJob,
    duties: registry.Duties,
    definition: worker.Worker(String, String, String),
  )
}

pub fn claim(
  database: postgres.Database,
  definition: worker.Worker(String, String, String),
  input: String,
) -> Claimed {
  let queue = definition.queue
  let assert Ok(handle) = postgres.submit(database, queue, definition, input)
  claimed_again(database, definition, handle)
}

/// Claims the queue's next due job, which is `handle`'s.
pub fn claimed_again(
  database: postgres.Database,
  definition: worker.Worker(String, String, String),
  handle: job.JobHandle(String, String, String),
) -> Claimed {
  let queue = definition.queue
  let assert Ok(workers) = registry.new(queue)
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(Some(claim)) =
    attempt.claim_one(database, queue, workers, owner, lease_ms)
  Claimed(
    database:,
    queue:,
    handle:,
    claim:,
    duties: registry.duties(workers),
    definition:,
  )
}

/// Runs one try of the queue's next due ending, as its settler does.
pub fn try_ending(claimed: Claimed) -> ending.Outcome {
  let assert Ok(outcome) =
    settler.end_one(claimed.database, claimed.duties, lease_ms, [])
  outcome
}

/// Makes a postponed ending due now.
pub fn make_due(claimed: Claimed) -> Nil {
  update_job(claimed, "settle_at = clock_timestamp()")
}

/// Runs the handler and acknowledges its result, as an attempt does, but leaves
/// an answer to `try_ending`.
pub fn finish(claimed: Claimed) -> Result(Bool, postgres.QueueRunError) {
  let Claimed(database:, queue:, claim:, ..) = claimed
  let executed = attempt.execute_claim_inline(claim)
  attempt.acknowledge(database, queue, owner, claim, executed)
  |> result.replace(True)
}

pub fn id(claimed: Claimed) -> Int {
  job.id_value(claimed.handle)
}

pub fn state(claimed: Claimed) -> job.State {
  let assert Ok(state) = postgres.state(claimed.database, claimed.handle)
  state
}

pub fn update_job(claimed: Claimed, set: String) -> Nil {
  let assert Ok(_) =
    pog.query("UPDATE grind_jobs SET " <> set <> " WHERE id = $1")
    |> pog.parameter(pog.int(id(claimed)))
    |> pog.execute(on: postgres.connection(claimed.database))
  Nil
}

/// Every message now in the subject's mailbox.
pub fn drain(subject: process.Subject(a)) -> List(a) {
  case process.receive(subject, within: 0) {
    Ok(message) -> [message, ..drain(subject)]
    Error(Nil) -> []
  }
}
