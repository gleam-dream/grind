//// The settler of one queue's consumer (docs/design/design.typ, "Settler").
////
//// It starts when the consumer polls on its own. When it starts, it marks the
//// jobs of its queue that a node of the previous release held uncertain
//// without a mark. Once per poll interval it then settles the jobs that wait
//// for a declared settlement, and ends the jobs whose stored answer waits for
//// its worker's ending, one try at a time, while one is due. Each try runs in
//// a process that ends with the settler. Once a minute it reports due jobs that
//// this node can neither run, settle nor end. The settler runs under a
//// supervisor of its own, so its crash restarts only it and never the
//// consumer's coordinator or renewal pool.

import gleam/erlang/process
import gleam/list
import gleam/option.{type Option}
import gleam/otp/actor
import gleam/otp/static_supervisor
import gleam/otp/supervision
import gleam/result
import grind/internal/attempt
import grind/internal/due
import grind/internal/ending
import grind/internal/postgres.{type Database}
import grind/internal/registry.{type Duties, Duties}
import grind/internal/settlement
import pog

/// What the settler is sent.
pub opaque type Message {
  /// Look for due jobs now.
  Look
  /// Report the due jobs this node leaves alone.
  Report
}

/// The most tries one look runs before yielding to its mailbox, so a
/// backlog cannot hold the settler past a shutdown request for long.
const tries_per_look = 100

const report_interval_ms = 60_000

/// The settler under its own one-for-one supervisor, as a transient child
/// of the consumer's supervisor: a settler whose restarts are exhausted
/// stops without restarting the consumer, and a consumer restart starts it
/// again.
pub fn supervised(
  database: Database,
  duties: Duties,
  lease_ms: Int,
  interval_ms: Int,
) -> supervision.ChildSpecification(static_supervisor.Supervisor) {
  static_supervisor.new(static_supervisor.OneForOne)
  |> static_supervisor.add(
    supervision.worker(fn() { start(database, duties, lease_ms, interval_ms) }),
  )
  |> static_supervisor.supervised()
  |> supervision.restart(supervision.Transient)
}

fn start(
  database: Database,
  duties: Duties,
  lease_ms: Int,
  interval_ms: Int,
) -> Result(actor.Started(process.Subject(Message)), actor.StartError) {
  actor.new_with_initialiser(1000, fn(self) {
    process.send(self, Look)
    process.send(self, Report)
    actor.initialised(#(self, False))
    |> actor.returning(self)
    |> Ok
  })
  |> actor.on_message(fn(state, message) {
    let #(self, recognised) = state
    case message {
      Look -> {
        // Jobs a node of the previous release left unmarked first, until
        // that succeeds once, so they join this look.
        let recognised =
          recognised || recognise_unmarked(database, duties) |> result.is_ok
        let _ = run_due(database, duties, lease_ms, tries_per_look)
        process.send_after(self, interval_ms, Look)
        actor.continue(#(self, recognised))
      }
      Report -> {
        report_unrunnable(database, duties)
        process.send_after(self, report_interval_ms, Report)
        actor.continue(state)
      }
    }
  })
  |> actor.start
}

/// Reports the due jobs that this node can neither run, settle nor end.
pub fn report_unrunnable(database: Database, duties: Duties) -> Nil {
  attempt.report_unclaimed(database, duties.queue, duties.runs)
  settlement.report_unsettled(database, duties.queue, duties.settlements)
  ending.report_unended(database, duties.queue, duties.endings)
}

/// `settlement.recognise_unmarked` for the workers that settle.
pub fn recognise_unmarked(
  database: Database,
  duties: Duties,
) -> Result(Int, pog.QueryError) {
  settlement.recognise_unmarked(database, duties.queue, duties.settlements)
}

/// Settles, then ends, due jobs until none is due, a take fails, or `limit`
/// tries ran. Each job is settled at most once and ended at most once. Returns
/// how many tries ran.
pub fn run_due(
  database: Database,
  duties: Duties,
  lease_ms: Int,
  limit: Int,
) -> Result(Int, pog.QueryError) {
  use settled <- result.try(
    tries(limit, [], fn(already) {
      settle_one(database, duties, lease_ms, already)
      |> result.map(settlement.outcome_job_id)
    }),
  )
  use ended <- result.map(
    tries(limit - settled, [], fn(already) {
      end_one(database, duties, lease_ms, already)
      |> result.map(ending.outcome_job_id)
    }),
  )
  settled + ended
}

/// One try of the next due settlement, never of a job in `already`.
pub fn settle_one(
  database: Database,
  duties: Duties,
  lease_ms: Int,
  already: List(Int),
) -> Result(settlement.Outcome, pog.QueryError) {
  let Duties(queue:, settlements:, endings:, ..) = duties
  let has_ending = fn(contract) {
    due.for_contract(endings, contract) |> result.is_ok
  }
  settlement.settle_next(
    database,
    queue,
    settlements,
    has_ending,
    lease_ms,
    already,
  )
}

/// One try of the next due ending, never of a job in `already`.
pub fn end_one(
  database: Database,
  duties: Duties,
  lease_ms: Int,
  already: List(Int),
) -> Result(ending.Outcome, pog.QueryError) {
  ending.end_next(database, duties.queue, duties.endings, lease_ms, already)
}

/// Runs `next` with the jobs it already tried until it finds none.
fn tries(
  remaining: Int,
  already: List(Int),
  next: fn(List(Int)) -> Result(Option(Int), pog.QueryError),
) -> Result(Int, pog.QueryError) {
  case remaining <= 0 {
    True -> Ok(list.length(already))
    False -> {
      use tried <- result.try(next(already))
      case tried {
        option.None -> Ok(list.length(already))
        option.Some(job_id) -> tries(remaining - 1, [job_id, ..already], next)
      }
    }
  }
}
