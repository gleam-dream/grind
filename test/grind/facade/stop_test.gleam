//// What `grind.stop` reports about jobs that outlive their grace and about
//// queues that cannot say whether they still run jobs.

import gleam/erlang/process
import gleam/list
import gleam/time/duration
import gleeunit/should
import grind
import grind/facade/support.{int_codec, pool_config, unique}
import grind/internal/consumer
import grind/internal/runtime
import grind/job
import grind/queue
import grind/support/env.{monotonic_ms, queue_database_url, with_url}
import grind/worker

/// A job that outlives its grace is reported, after that one grace. A second
/// grace during the supervisor's shutdown would double the wait, and with
/// the default grace it exceeds the shutdown bound.
pub fn facade_stop_waits_one_grace_for_a_job_that_outlives_it_test() {
  use url <- with_url(queue_database_url())
  let grace_ms = 2000
  let #(jobs, _) = start_with_running_jobs(url, [grace_ms])
  let started_at = monotonic_ms()
  grind.stop(jobs) |> should.equal(Ok(grind.StoppedWithActiveWork(1)))
  { monotonic_ms() - started_at < 2 * grace_ms } |> should.be_true
}

/// Each queue is waited for as long as its own grace, whatever order the
/// queues answer in.
pub fn facade_stop_counts_queues_with_different_graces_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, _) = start_with_running_jobs(url, [100, 4000, 100])
  grind.stop(jobs) |> should.equal(Ok(grind.StoppedWithActiveWork(3)))
}

/// A coordinator blocked in a storage call does not answer the drain, so its
/// running job is unaccounted for.
pub fn facade_stop_reports_a_queue_that_does_not_answer_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, coordinators) = start_with_running_jobs(url, [100])
  let assert [coordinator] = coordinators
  let assert Ok(pid) = process.named(coordinator)
  suspend(pid)
  grind.stop(jobs) |> should.equal(Ok(grind.StoppedUnconfirmed(0)))
}

/// A queue that answers does not hide one that does not, and its jobs count.
pub fn facade_stop_reports_a_silent_queue_beside_a_busy_one_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, coordinators) = start_with_running_jobs(url, [100, 100])
  let assert [silent, _] = coordinators
  let assert Ok(pid) = process.named(silent)
  suspend(pid)
  grind.stop(jobs) |> should.equal(Ok(grind.StoppedUnconfirmed(1)))
}

/// A crashed coordinator that is not back yet cannot say what it was
/// running. Its supervisor is suspended so it stays absent until the drain
/// is over and the shutdown has begun.
pub fn facade_stop_reports_a_queue_without_a_coordinator_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, coordinators) = start_with_running_jobs(url, [100])
  let assert [coordinator] = coordinators
  let assert Ok(pid) = process.named(coordinator)
  let supervisor = supervisor_of(pid)
  let monitor = process.monitor(pid)
  suspend(supervisor)
  process.kill(pid)
  let assert Ok(_) =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(down) { down })
    |> process.selector_receive(within: 1000)

  let stopped = process.new_subject()
  process.spawn(fn() { process.send(stopped, grind.stop(jobs)) })
  wait_for_shutdown_request(supervisor, 250)
  resume(supervisor)
  process.receive(stopped, within: 10_000)
  |> should.equal(Ok(Ok(grind.StoppedUnconfirmed(0))))
}

/// A process that still runs is the one reason for `StopTimedOut`, also when
/// every queue has answered.
pub fn facade_stop_reports_a_process_that_still_runs_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, _) = start_with_running_jobs(url, [100])
  let assert Ok(runtime.StopPlan(root:, ..)) = runtime.stop_plan(jobs)
  suspend(root)
  let stopped = grind.stop(jobs)
  process.is_alive(root) |> should.be_true
  resume(root)
  stopped |> should.equal(Error(grind.StopTimedOut))
}

/// A queue that does not answer does not hide a process that still runs.
pub fn facade_stop_reports_a_process_that_still_runs_beside_a_silent_queue_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, coordinators) = start_with_running_jobs(url, [100])
  let assert [coordinator] = coordinators
  let assert Ok(pid) = process.named(coordinator)
  let assert Ok(runtime.StopPlan(root:, ..)) = runtime.stop_plan(jobs)
  suspend(pid)
  suspend(root)
  let stopped = grind.stop(jobs)
  process.is_alive(root) |> should.be_true
  resume(pid)
  resume(root)
  stopped |> should.equal(Error(grind.StopTimedOut))
}

/// When the top process crashes during the stop, nothing waited for the
/// processes under it, so a queue that does not answer may still run.
pub fn facade_stop_reports_a_top_process_that_crashed_beside_a_silent_queue_test() {
  use url <- with_url(queue_database_url())
  let #(jobs, coordinators) = start_with_running_jobs(url, [100])
  let assert [coordinator] = coordinators
  let assert Ok(pid) = process.named(coordinator)
  let assert Ok(runtime.StopPlan(root:, ..)) = runtime.stop_plan(jobs)
  suspend(pid)
  process.unlink(root)
  process.spawn(fn() {
    process.sleep(500)
    process.kill(root)
  })
  let stopped = grind.stop(jobs)
  resume(pid)
  stopped |> should.equal(Error(grind.StopTimedOut))
}

/// Starts a runtime with one queue per grace, each running one job that
/// outlives every grace here, and returns the queues' coordinators.
fn start_with_running_jobs(
  url: String,
  graces_ms: List(Int),
) -> #(grind.Grind, List(process.Name(consumer.Message))) {
  let running = process.new_subject()
  let queues =
    list.map(graces_ms, fn(grace_ms) {
      let queue_name = unique("stop")
      let endless =
        worker.new(
          unique("stop.endless"),
          input: int_codec(),
          output: int_codec(),
          perform: fn(n) {
            process.send(running, Nil)
            process.sleep(60_000)
            Ok(n)
          },
        )
        |> worker.with_queue(queue_name)
      let tuning =
        queue.new(queue_name)
        |> queue.with_shutdown_grace(duration.milliseconds(grace_ms))
      #(endless, tuning)
    })
  let config =
    list.fold(
      queues,
      grind.new(pool_config(url)) |> grind.with_startup_migration,
      fn(config, entry) {
        config |> grind.with_worker(entry.0) |> grind.with_queue(entry.1)
      },
    )
  let assert Ok(jobs) = grind.start(config, process.new_name("facade_stop"))
  list.each(queues, fn(entry) {
    let assert Ok(grind.Inserted(_)) = grind.submit(jobs, job.new(entry.0, 1))
    let assert Ok(Nil) = process.receive(running, within: 10_000)
  })
  let assert Ok(runtime.StopPlan(coordinators:, ..)) = runtime.stop_plan(jobs)
  #(jobs, list.map(coordinators, fn(entry) { entry.0 }))
}

fn wait_for_shutdown_request(supervisor: process.Pid, attempts: Int) -> Nil {
  case was_told_to_shut_down(supervisor), attempts {
    True, _ -> Nil
    False, 0 -> panic as "stop did not reach the consumer's supervisor"
    False, _ -> {
      process.sleep(20)
      wait_for_shutdown_request(supervisor, attempts - 1)
    }
  }
}

@external(erlang, "grind_stop_probe", "supervisor_of")
fn supervisor_of(pid: process.Pid) -> process.Pid

@external(erlang, "grind_stop_probe", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "grind_stop_probe", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "grind_stop_probe", "was_told_to_shut_down")
fn was_told_to_shut_down(pid: process.Pid) -> Bool
