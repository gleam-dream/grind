//// A claim and the settler's take read the start of their queue, however long
//// it is. PostgreSQL sorts the whole backlog instead when it expects few
//// matching jobs, so these tests count the blocks that the real statements
//// read.

import gleam/dynamic/decode
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import grind/internal/attempt
import grind/internal/due.{type Contract, Contract}
import grind/internal/postgres
import grind/internal/settlement
import grind/support/database.{with_database}
import grind/support/env.{queue_database_url, unique_test_run_id, with_url}
import pog

pub fn postgres_a_claim_from_a_long_queue_is_bounded_test() {
  assert_claim_bounded([Contract("plan", "1", "1", "1", None)])
}

pub fn postgres_a_claim_with_an_error_codec_is_bounded_test() {
  assert_claim_bounded([Contract("plan", "1", "1", "1", Some("1"))])
}

/// Each worker has versions that no other has. PostgreSQL multiplies the share
/// of each column, so it expects almost no job of any of them.
pub fn postgres_a_claim_for_workers_with_their_own_versions_is_bounded_test() {
  list.repeat(Nil, 20)
  |> list.index_map(fn(_, index) {
    let version = "v" <> int.to_string(index)
    Contract("plan-" <> version, version, version, version, Some(version))
  })
  |> assert_claim_bounded
}

pub fn postgres_a_settlers_take_from_a_long_queue_is_bounded_test() {
  let contracts = [Contract("plan", "1", "1", "1", None)]
  assert_bounded(
    contracts,
    "'uncertain', n, n, now() - interval '1 hour' + n * interval '1 ms'",
    settlement.take_sql(),
    fn(queue) {
      [
        due.contracts(queued(contracts, queue)),
        pog.int(30_000),
        pog.array(pog.int, []),
      ]
    },
  )
}

/// Claims ten jobs.
fn assert_claim_bounded(contracts: List(Contract)) -> Nil {
  assert_bounded(
    contracts,
    "'queued', NULL::bigint, NULL::bigint, NULL::timestamptz",
    attempt.claim_sql(list.length(contracts)),
    fn(_) {
      [
        pog.text("owner"),
        pog.int(30_000),
        pog.int(10),
        ..list.flat_map(contracts, fn(contract) {
          [
            pog.text(contract.worker_id),
            pog.text(contract.worker_version),
            pog.text(contract.input_version),
            pog.text(contract.output_version),
            pog.nullable(pog.text, contract.error_version),
          ]
        })
      ]
    },
  )
}

fn queued(
  contracts: List(Contract),
  queue: String,
) -> List(#(String, Contract)) {
  list.map(contracts, fn(contract) { #(queue, contract) })
}

/// Runs `sql` on a queue of 20,000 jobs, which `contracts` share equally, and
/// rolls back. `state` is the state of job `n`, its attempt, the attempt to
/// settle and when that is due. `parameters` are those of `sql` from `$2` on;
/// the queue is `$1`.
fn assert_bounded(
  contracts: List(Contract),
  state: String,
  sql: String,
  parameters: fn(String) -> List(pog.Value),
) -> Nil {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  // Rows that an earlier test rolled back stay in the index until a vacuum.
  let queue = "plan-" <> int.to_string(unique_test_run_id())
  let assert Error(pog.TransactionRolledBack(plan)) = {
    use connection <- pog.transaction(postgres.connection(database))
    let assert Ok(_) =
      pog.query(
        "INSERT INTO grind_jobs (queue, worker_id, worker_version, input_version, output_version, error_version, input, available_at, state, attempt_id, settle_attempt_id, settle_at) SELECT $1, worker_id, worker_version, input_version, output_version, error_version, to_jsonb(repeat(md5(n::text), 6)), now() - interval '1 hour' + n * interval '1 ms', "
        <> state
        <> " FROM generate_series(1, 20000) AS n JOIN (SELECT *, row_number() OVER () AS position, count(*) OVER () AS total FROM jsonb_to_recordset($2::jsonb) AS contract(worker_id text, worker_version text, input_version text, output_version text, error_version text)) AS contract ON n % total + 1 = position",
      )
      |> pog.parameter(pog.text(queue))
      |> pog.parameter(due.contracts(queued(contracts, queue)))
      |> pog.execute(on: connection)
    let assert Ok(_) =
      pog.query("ANALYZE grind_jobs") |> pog.execute(on: connection)
    let assert Ok(pog.Returned(rows: [plan], ..)) =
      pog.query("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " <> sql)
      |> list.fold([pog.text(queue), ..parameters(queue)], _, pog.parameter)
      |> pog.returning(decode.at([0], decode.string))
      |> pog.execute(on: connection)
    Error(plan)
  }
  let blocks = fn(name) { decode.at(["Plan", name], decode.int) }
  let assert Ok([read]) =
    json.parse(
      plan,
      decode.list({
        use hit <- decode.then(blocks("Shared Hit Blocks"))
        use read <- decode.map(blocks("Shared Read Blocks"))
        hit + read
      }),
    )
  // The rows take more than 800 blocks. Ten claimed jobs take about 175, with
  // their update.
  let assert True = read < 400
  Nil
}
