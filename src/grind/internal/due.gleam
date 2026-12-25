//// What the settler's two takes share (docs/design/design.typ, "Settler"):
//// which jobs this node's code fits, and when a job it took is due again.

import gleam/dynamic/decode
import gleam/json
import gleam/list
import gleam/option.{type Option}
import pog

/// The whole contract a job was admitted under. A job whose codecs changed is
/// left for a node that can still read it.
pub type Contract {
  Contract(
    worker_id: String,
    worker_version: String,
    input_version: String,
    output_version: String,
    error_version: Option(String),
  )
}

/// Whether the row `job` was admitted under one of the contracts in the
/// parameter `index`, which `contracts` encodes, and is in its queue.
pub fn fits_sql(index: String) -> String {
  registered_sql(
    index,
    " AND contract.input_version = job.input_version AND contract.output_version = job.output_version AND contract.error_version IS NOT DISTINCT FROM job.error_version",
  )
}

/// Whether the worker and the version of the row `job` are in the parameter
/// `index`, but under other codec versions.
pub fn other_codecs_sql(index: String) -> String {
  registered_sql(index, "") <> " AND NOT " <> fits_sql(index)
}

fn registered_sql(index: String, codecs: String) -> String {
  "EXISTS (SELECT 1 FROM jsonb_to_recordset("
  <> index
  <> "::jsonb) AS contract(queue text, worker_id text, worker_version text, input_version text, output_version text, error_version text) WHERE contract.queue = job.queue AND contract.worker_id = job.worker_id AND contract.worker_version = job.worker_version"
  <> codecs
  <> ")"
}

/// `condition`, for a statement that takes the first rows of an ordered index.
/// PostgreSQL multiplies the share of rows that each comparison of a contract
/// keeps, although one version usually implies the others. It then expects
/// almost no row and sorts the whole backlog. It does not look inside a `CASE`:
/// it expects half of the rows and reads the index from its start.
pub fn unestimated_sql(condition: String) -> String {
  "CASE WHEN " <> condition <> " THEN true ELSE false END"
}

/// The parameter for `fits_sql`: each contract with its queue.
pub fn contracts(contracts: List(#(String, Contract))) -> pog.Value {
  json.array(contracts, fn(entry) {
    let #(queue, contract) = entry
    json.object([
      #("queue", json.string(queue)),
      #("worker_id", json.string(contract.worker_id)),
      #("worker_version", json.string(contract.worker_version)),
      #("input_version", json.string(contract.input_version)),
      #("output_version", json.string(contract.output_version)),
      #("error_version", json.nullable(contract.error_version, json.string)),
    ])
  })
  |> json.to_string
  |> pog.text
}

/// `Contract` from five columns, the first of which is field `first`.
pub fn contract_decoder(first: Int) -> decode.Decoder(Contract) {
  use worker_id <- decode.field(first, decode.string)
  use worker_version <- decode.field(first + 1, decode.string)
  use input_version <- decode.field(first + 2, decode.string)
  use output_version <- decode.field(first + 3, decode.string)
  use error_version <- decode.field(first + 4, decode.optional(decode.string))
  decode.success(Contract(
    worker_id:,
    worker_version:,
    input_version:,
    output_version:,
    error_version:,
  ))
}

/// The columns of `contract_decoder`.
pub const contract_columns =
  "job.worker_id, job.worker_version, job.input_version, job.output_version, job.error_version"

/// What `entries` holds for `contract`.
pub fn for_contract(
  entries: List(#(Contract, a)),
  contract: Contract,
) -> Result(a, Nil) {
  list.key_find(entries, contract)
}

/// The due time after a take that already counted `tries` tries: one lease,
/// doubled for each, up to the larger of one hour and one lease. `lease` is
/// the parameter that holds the lease in milliseconds.
pub fn postponed_sql(tries: String, lease: String) -> String {
  "clock_timestamp() + make_interval(secs => LEAST("
  <> lease
  <> "::float8 * power(2::float8, LEAST("
  <> tries
  <> ", 40)::float8), GREATEST(3600000::float8, "
  <> lease
  <> "::float8)) / 1000.0)"
}
