//// The report of due jobs that this node leaves to another
//// (docs/design/design.typ, "Settler").

import gleam/dynamic/decode
import gleam/list
import grind/internal/due
import grind/internal/events
import grind/internal/postgres.{type Database}
import grind/internal/store
import grind/telemetry
import pog
import sinal/forwarder

/// Reports `[grind, diagnostic, unrunnable_jobs]` when `queue` has a row `job`
/// for which `condition` holds. `parameters` are its parameters from `$2` on. A
/// failed read reports nothing; the next one is a minute away.
pub fn report(
  database: Database,
  queue: String,
  work: telemetry.UnrunnableWork,
  condition: String,
  parameters: List(pog.Value),
) -> Nil {
  let found =
    pog.query(
      "SELECT count(*) OVER (), job.id, job.correlation, "
      <> due.contract_columns
      <> " FROM (SELECT * FROM grind_jobs AS job WHERE queue = $1 AND "
      <> condition
      <> " ORDER BY id LIMIT 1000) AS job ORDER BY job.id LIMIT 1",
    )
    |> pog.parameter(pog.text(queue))
    |> list.fold(parameters, _, pog.parameter)
    |> pog.returning({
      use count <- decode.field(0, decode.int)
      use job_id <- decode.field(1, decode.int)
      use correlation <- decode.field(2, decode.optional(decode.string))
      use contract <- decode.then(due.contract_decoder(3))
      decode.success(#(
        count,
        job_id,
        events.correlation(job_id, correlation),
        contract,
      ))
    })
    |> store.execute_safely(on: postgres.connection(database))
  case found {
    Ok(pog.Returned(rows: [#(count, job_id, correlation, contract)], ..)) -> {
      let _ =
        forwarder.emit(
          postgres.forwarder(database),
          telemetry.unrunnable_jobs(),
          telemetry.UnrunnableJobsMeasurements(count:),
          telemetry.UnrunnableJobsMetadata(
            work:,
            example: telemetry.JobRef(
              job_id:,
              queue:,
              worker_id: contract.worker_id,
              worker_version: contract.worker_version,
              correlation:,
            ),
            input_version: contract.input_version,
            output_version: contract.output_version,
            error_version: contract.error_version,
          ),
        )
      Nil
    }
    _ -> Nil
  }
}
