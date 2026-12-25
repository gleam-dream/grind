//// The report of the due jobs that this runtime cannot run, end or settle
//// (docs/design/design.typ, "Report of unrunnable jobs").
////
//// One process of the runtime reads the whole schema once a minute, one kind of
//// work after the other. It takes one connection of the main pool, and each
//// statement ends at the storage deadline. The next minute starts when a report
//// ends, so a slow database never has two of them. A failed read reports
//// nothing. The process is under a supervisor of its own and is the last child
//// of the runtime, so its crash restarts nothing else.

import gleam/dynamic/decode
import gleam/erlang/process
import gleam/list
import gleam/option
import gleam/otp/actor
import gleam/otp/static_supervisor
import gleam/otp/supervision
import gleam/result
import grind/internal/answer
import grind/internal/attempt
import grind/internal/due.{type Contract}
import grind/internal/ending
import grind/internal/postgres.{type Database}
import grind/internal/registry.{type Registry}
import grind/internal/settlement
import grind/internal/store
import grind/telemetry
import pog
import sinal/forwarder

/// What this runtime can do, with the queue it does it in.
pub type Accepted {
  Accepted(
    runs: List(#(String, Contract)),
    endings: List(#(String, Contract)),
    settlements: List(#(String, Contract)),
  )
}

pub fn accepted(registries: List(Registry)) -> Accepted {
  let contracts = fn(accepts: fn(registry.Selection) -> Bool) {
    use registry <- list.flat_map(registries)
    registry.selections(registry)
    |> list.filter(accepts)
    |> list.map(fn(selection) {
      #(registry.queue(registry), selection.contract)
    })
  }
  Accepted(
    runs: contracts(fn(_) { True }),
    endings: contracts(fn(selection) { option.is_some(selection.end) }),
    settlements: contracts(fn(selection) { option.is_some(selection.settle) }),
  )
}

pub const interval_ms = 60_000

/// Reports when it starts and then `interval_ms` after each report. `database`
/// is asked for each report, so the start never fails.
pub fn supervised(
  database: fn() -> Result(Database, a),
  accepted: Accepted,
  interval_ms: Int,
) -> supervision.ChildSpecification(static_supervisor.Supervisor) {
  static_supervisor.new(static_supervisor.OneForOne)
  |> static_supervisor.add(
    supervision.worker(fn() { start(database, accepted, interval_ms) }),
  )
  |> static_supervisor.supervised()
  |> supervision.restart(supervision.Transient)
}

fn start(
  database: fn() -> Result(Database, a),
  accepted: Accepted,
  interval_ms: Int,
) -> Result(actor.Started(Nil), actor.StartError) {
  actor.new_with_initialiser(1000, fn(self) {
    process.send(self, Nil)
    Ok(actor.initialised(self))
  })
  |> actor.on_message(fn(self, _) {
    let _ = result.map(database(), report(_, accepted))
    process.send_after(self, interval_ms, Nil)
    actor.continue(self)
  })
  |> actor.start
}

/// Sends `[grind, diagnostic, unrunnable_jobs]` for each contract that has due
/// jobs which this runtime cannot run, end or settle.
pub fn report(database: Database, accepted: Accepted) -> Nil {
  let Accepted(runs:, endings:, settlements:) = accepted
  report_work(
    database,
    telemetry.Unclaimed,
    attempt.is_due <> " AND NOT " <> due.fits_sql("$1"),
    "job.available_at",
    [due.contracts(runs)],
  )
  // An answer that was never tried is due since it was stored.
  report_work(
    database,
    telemetry.Unended,
    ending.is_due
      <> " AND NOT (job.failure_cause = ANY($2::text[]) AND "
      <> due.fits_sql("$1")
      <> ")",
    "COALESCE(job.settle_at, (SELECT receipt.committed_at FROM grind_job_acknowledgements AS receipt WHERE receipt.job_id = job.id AND receipt.attempt_id = job.attempt_id), (SELECT max(decision.resolved_at) FROM grind_job_resolutions AS decision WHERE decision.job_id = job.id AND decision.attempt_id = job.attempt_id))",
    [due.contracts(endings), pog.array(pog.text, answer.known_causes())],
  )
  // A job of a worker that declares no settlement here waits for an operator.
  report_work(
    database,
    telemetry.Unsettled,
    settlement.is_due <> " AND " <> due.other_codecs_sql("$1"),
    "job.settle_at",
    [due.contracts(settlements)],
  )
}

/// `condition` selects the rows `job`, and `since` is when one became due. The
/// oldest contracts come first, so a flood of new ones hides none that waits
/// longer, and `contracts` counts those that are left out.
fn report_work(
  database: Database,
  work: telemetry.UnrunnableWork,
  condition: String,
  since: String,
  parameters: List(pog.Value),
) -> Nil {
  let found =
    pog.query(
      "SELECT "
      <> due.contract_columns
      <> ", job.queue, count(*), GREATEST(0, floor(extract(epoch FROM statement_timestamp() - min("
      <> since
      <> ")) * 1000))::bigint AS age, count(*) OVER () FROM grind_jobs AS job WHERE "
      <> condition
      <> " GROUP BY job.queue, "
      <> due.contract_columns
      <> " ORDER BY age DESC LIMIT 100",
    )
    |> list.fold(parameters, _, pog.parameter)
    |> pog.returning({
      use contract <- decode.then(due.contract_decoder(0))
      use queue <- decode.field(5, decode.string)
      use count <- decode.field(6, decode.int)
      use oldest_due_age_ms <- decode.field(7, decode.int)
      use contracts <- decode.field(8, decode.int)
      decode.success(#(
        telemetry.UnrunnableJobsMeasurements(
          count:,
          oldest_due_age_ms:,
          contracts:,
        ),
        telemetry.UnrunnableJobsMetadata(
          work:,
          queue:,
          worker_id: contract.worker_id,
          worker_version: contract.worker_version,
          input_version: contract.input_version,
          output_version: contract.output_version,
          error_version: contract.error_version,
        ),
      ))
    })
    |> store.execute_safely(on: postgres.connection(database))
  case found {
    Error(_) -> Nil
    Ok(returned) -> {
      use #(measurements, metadata) <- list.each(returned.rows)
      forwarder.emit(
        postgres.forwarder(database),
        telemetry.unrunnable_jobs(),
        measurements,
        metadata,
      )
    }
  }
}
