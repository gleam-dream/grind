//// A handler that traps exits receives the signal that ends an ordinary
//// handler as a message. It must still end when its queue's coordinator
//// crashes or its shutdown grace expires: nothing renews its lease any more,
//// and lease recovery hands its job to another attempt.

import gleam/erlang/process
import gleam/option.{type Option, None, Some}
import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{fast, int_codec, pool_config, unique}
import grind/internal/consumer
import grind/internal/runtime
import grind/job
import grind/queue
import grind/support/env.{queue_database_url}
import grind/telemetry
import grind/worker
import sinal

/// `stop` asks the replacement coordinator, which runs no jobs, so its clean
/// answer is true only when the crash also ended the handler.
pub fn facade_coordinator_crash_ends_a_handler_that_traps_exits_test() {
  use url <- with_database
  let #(jobs, coordinator, handlers) =
    start_with_trapping_handler(
      url,
      lease_ms: 30_000,
      grace_ms: 100,
      runs_ms: 60_000,
    )
  let assert Ok(handler) = process.receive(handlers, within: 10_000)

  crash(coordinator)
  let ended = ends_within(handler, 2000)
  let stopped = grind.stop(jobs)
  let alive_after_stop = process.is_alive(handler)
  process.kill(handler)

  stopped |> should.equal(Ok(grind.StoppedCleanly))
  #(ended, alive_after_stop) |> should.equal(#(True, False))
}

/// Lease recovery hands the job to a second attempt, which must not run
/// beside the first.
pub fn facade_replay_after_a_coordinator_crash_does_not_overlap_test() {
  use url <- with_database
  let #(jobs, coordinator, handlers) =
    start_with_trapping_handler(
      url,
      lease_ms: 6000,
      grace_ms: 100,
      runs_ms: 60_000,
    )
  let assert Ok(first) = process.receive(handlers, within: 10_000)

  crash(coordinator)
  let assert Ok(second) = process.receive(handlers, within: 20_000)
  let first_alive_beside_second = process.is_alive(first)
  process.kill(first)
  process.kill(second)
  let _ = grind.stop(jobs)

  first_alive_beside_second |> should.be_false
}

/// The job is still reported as active work; only its handler ends.
pub fn facade_expired_grace_ends_a_handler_that_traps_exits_test() {
  use url <- with_database
  let #(jobs, _, handlers) =
    start_with_trapping_handler(
      url,
      lease_ms: 30_000,
      grace_ms: 100,
      runs_ms: 60_000,
    )
  let assert Ok(handler) = process.receive(handlers, within: 10_000)

  let stopped = grind.stop(jobs)
  let ended = ends_within(handler, 2000)
  process.kill(handler)

  stopped |> should.equal(Ok(grind.StoppedWithActiveWork(1)))
  ended |> should.be_true
}

/// A handler that returns within the grace is not cut short: its result is
/// acknowledged before `stop` returns.
pub fn facade_grace_lets_a_handler_that_traps_exits_finish_test() {
  use url <- with_database
  let #(jobs, _, handlers) =
    start_with_trapping_handler(
      url,
      lease_ms: 30_000,
      grace_ms: 10_000,
      runs_ms: 500,
    )
  let assert Ok(_) = process.receive(handlers, within: 10_000)
  let acknowledged = process.new_subject()
  let observation =
    sinal.observe(telemetry.acknowledged(), fn(_, metadata) {
      process.send(acknowledged, metadata.committed_state)
    })

  let stopped = grind.stop(jobs)
  let acknowledgement = process.receive(acknowledged, within: 1000)
  let _ = sinal.detach(observation)

  stopped |> should.equal(Ok(grind.StoppedCleanly))
  acknowledgement |> should.equal(Ok(job.Succeeded))
}

fn with_database(run: fn(String) -> Nil) -> Nil {
  case queue_database_url() {
    Error(Nil) -> Nil
    Ok(url) -> run(url)
  }
}

/// Starts a runtime with one submitted job whose handler traps exits and
/// runs for `runs_ms`. Every attempt sends its handler's pid.
fn start_with_trapping_handler(
  url: String,
  lease_ms lease_ms: Int,
  grace_ms grace_ms: Int,
  runs_ms runs_ms: Int,
) -> #(
  grind.Grind,
  process.Name(consumer.Message),
  process.Subject(process.Pid),
) {
  let handlers = process.new_subject()
  let queue_name = unique("trapping")
  let trapping =
    worker.new(
      unique("trapping.endless"),
      input: int_codec(),
      output: int_codec(),
      perform: fn(n) {
        process.trap_exits(True)
        process.send(handlers, process.self())
        process.sleep(runs_ms)
        Ok(n)
      },
    )
    |> worker.with_queue(queue_name)
    |> worker.with_abandonment(worker.ReplayAfterLeaseExpiry(max_replays: 1))
  let tuning =
    queue.new(queue_name)
    |> queue.with_lease(duration.milliseconds(lease_ms))
    |> queue.with_poll_interval(duration.milliseconds(100))
    |> queue.with_shutdown_grace(duration.milliseconds(grace_ms))
  let config =
    grind.new(pool_config(url))
    |> fast
    |> grind.with_startup_migration
    |> grind.with_worker(trapping)
    |> grind.with_queue(tuning)
  let assert Ok(jobs) = grind.start(config, process.new_name("facade_trapping"))
  let assert Ok(grind.Inserted(_)) = grind.submit(jobs, job.new(trapping, 1))
  let assert Ok(runtime.StopPlan(coordinators: [#(coordinator, _)], ..)) =
    runtime.stop_plan(jobs)
  #(jobs, coordinator, handlers)
}

/// Kills the coordinator and waits for its replacement.
fn crash(coordinator: process.Name(consumer.Message)) -> Nil {
  let assert Ok(crashed) = process.named(coordinator)
  process.kill(crashed)
  wait_for_replacement(coordinator, crashed, 500)
}

fn wait_for_replacement(
  coordinator: process.Name(consumer.Message),
  crashed: process.Pid,
  attempts: Int,
) -> Nil {
  case replacement(coordinator, crashed), attempts {
    Some(_), _ -> Nil
    None, 0 -> panic as "the crashed coordinator was not replaced"
    None, _ -> {
      process.sleep(10)
      wait_for_replacement(coordinator, crashed, attempts - 1)
    }
  }
}

fn replacement(
  coordinator: process.Name(consumer.Message),
  crashed: process.Pid,
) -> Option(process.Pid) {
  case process.named(coordinator) {
    Ok(pid) if pid != crashed -> Some(pid)
    _ -> None
  }
}

fn ends_within(pid: process.Pid, within_ms: Int) -> Bool {
  let monitor = process.monitor(pid)
  let ended =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(down) { down })
    |> process.selector_receive(within: within_ms)
  process.demonitor_process(monitor)
  ended != Error(Nil)
}
