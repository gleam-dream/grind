//// A claim reads the start of its queue, however long the queue is. PostgreSQL
//// sorts the whole backlog instead when it expects few matching jobs, so these
//// tests count the blocks that the real statement reads.

import gleam/dynamic/decode
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import grind/internal/attempt
import grind/internal/due.{type Contract, Contract}
import grind/internal/postgres
import grind/support/database.{with_database}
import grind/support/env.{queue_database_url, unique_test_run_id, with_url}
import pog

pub fn postgres_a_claim_from_a_long_queue_is_bounded_test() {
  assert_bounded([Contract("plan", "1", "1", "1", None)])
}

pub fn postgres_a_claim_with_an_error_codec_is_bounded_test() {
  assert_bounded([Contract("plan", "1", "1", "1", Some("1"))])
}

/// Each worker has versions that no other has. PostgreSQL multiplies the share
/// of each column, so it expects almost no job of any of them.
pub fn postgres_a_claim_for_workers_with_their_own_versions_is_bounded_test() {
  list.repeat(Nil, 20)
  |> list.index_map(fn(_, index) {
    let version = "v" <> int.to_string(index)
    Contract("plan-" <> version, version, version, version, Some(version))
  })
  |> assert_bounded
}

/// Claims ten of 20,000 jobs, which `contracts` share equally, and rolls back.
fn assert_bounded(contracts: List(Contract)) -> Nil {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  // Rows that an earlier test rolled back stay in the index until a vacuum.
  let queue = "plan-" <> int.to_string(unique_test_run_id())
  let assert Error(pog.TransactionRolledBack(read)) = {
    use connection <- pog.transaction(postgres.connection(database))
    let assert Ok(_) =
      pog.query(
        "INSERT INTO grind_jobs (queue, worker_id, worker_version, input_version, output_version, error_version, input, state, available_at) SELECT $2, worker_id, worker_version, input_version, output_version, error_version, to_jsonb(repeat(md5(n::text), 6)), 'queued', now() - interval '1 hour' + n * interval '1 ms' FROM generate_series(1, 20000) AS n JOIN (SELECT *, row_number() OVER () AS position, count(*) OVER () AS total FROM jsonb_to_recordset($1::jsonb) AS contract(worker_id text, worker_version text, input_version text, output_version text, error_version text)) AS contract ON n % total + 1 = position",
      )
      |> pog.parameter(due.contracts(contracts))
      |> pog.parameter(pog.text(queue))
      |> pog.execute(on: connection)
    let assert Ok(_) =
      pog.query("ANALYZE grind_jobs") |> pog.execute(on: connection)
    Error(blocks_of_a_claim(connection, queue, contracts))
  }
  // The rows take more than 800 blocks. Ten jobs take about 175, with their
  // update.
  let assert True = read < 400
  Nil
}

fn blocks_of_a_claim(
  connection: pog.Connection,
  queue: String,
  contracts: List(Contract),
) -> Int {
  let parameters =
    list.append(
      [pog.text(queue), pog.text("owner"), pog.int(30_000), pog.int(10)],
      list.flat_map(contracts, fn(contract) {
        [
          pog.text(contract.worker_id),
          pog.text(contract.worker_version),
          pog.text(contract.input_version),
          pog.text(contract.output_version),
          pog.nullable(pog.text, contract.error_version),
        ]
      }),
    )
  let assert Ok(pog.Returned(rows: [plan], ..)) =
    pog.query(
      "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
      <> attempt.claim_sql(list.length(contracts)),
    )
    |> list.fold(parameters, _, pog.parameter)
    |> pog.returning(decode.at([0], decode.string))
    |> pog.execute(on: connection)
  let blocks = fn(name) { decode.at(["Plan", name], decode.int) }
  let assert Ok([blocks]) =
    json.parse(
      plan,
      decode.list({
        use hit <- decode.then(blocks("Shared Hit Blocks"))
        use read <- decode.map(blocks("Shared Read Blocks"))
        hit + read
      }),
    )
  blocks
}
