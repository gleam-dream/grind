//// `gleam run -m grind_bench/load -- <scenario> <args>` -- the bench CLI
//// entry point. Scenarios:
////
////   smoke [job_count]
////     Preload `job_count` jobs (default 1000), drain them, run the full
////     I1-I7 audit, and exit non-zero if it fails. This is
////     `scripts/bench-smoke.sh`'s own gate step.
////
////   l1 <job_count> <consumers> <concurrency> <queues> <cost_ms> [repeat]
////     One point of the drain-throughput matrix: `consumers` independent
////     `Consumer`s (round-robin over `queues` distinct queue names, each
////     with `queue.with_maximum_concurrency(concurrency)`) draining
////     `job_count` preloaded jobs whose handler sleeps `cost_ms` before
////     completing. Appends one row to `<results_dir>/l1.csv` (and one to
////     `<results_dir>/statements.csv` -- the `pg_stat_statements`
////     bucket split). `repeat` (default `0`) is a caller-supplied repeat
////     index, carried through to the CSV row only -- see
////     `scripts/bench-matrix.sh`.
////
////   l7 <job_count> <consumers> <concurrency> [repeat]
////     One point of the coordinator-bottleneck matrix: like `l1` but always
////     one queue and `cost_ms` fixed at 1. This is handler cost; network
////     delay is a separate transport axis and must never be inferred from it. Each
////     consumer's own coordinator `Pid` (`@internal
////     queue.coordinator_pid`) is sampled for `message_queue_len` every
////     20ms for the run's own duration. Appends one row to
////     `<results_dir>/l7.csv`.
////
////   profile <job_count> <consumers> <concurrency>
////     A statistical profiler for the coordinator-bottleneck
////     question -- samples every consumer's own coordinator `current_function`
////     and total `reductions` every 2ms for the run's own duration (a
////     `tools`-application-free stand-in for `eprof`/`fprof`; see
////     `grind_bench_sampler_ffi:current_function_and_reductions/1`'s own
////     doc comment), then reports the sampled function distribution --
////     "where the serial time per job goes" -- to `<results_dir>/profile.csv`
////     and stdout. Same one-queue, `cost_ms = 1` shape as `l7`.
////
//// Every scenario reads `GRIND_BENCH_DATABASE_URL` (required, Grind's own
//// pool -- the `grind_a` role) and `GRIND_BENCH_RESULTS_DIR` (default
//// `"results/adhoc"`, relative to the bench project's own working
//// directory -- this module is always run via `cd bench && gleam run -m
//// grind_bench/load -- ...`, matching how `consumer/`'s own test suite is
//// always run from `consumer/`). `GRIND_BENCH_CTL_DATABASE_URL` (the
//// `grind_ctl` role -- ledger, drain polling, samplers) defaults to
//// `GRIND_BENCH_DATABASE_URL` when unset. `GRIND_BENCH_POSTGRES_LOG` (I6,
//// the disposable cluster's own log file) and
//// `GRIND_BENCH_PG_DATA_DIR` (DB CPU via `ps`) are both optional --
//// their checks/measurements are skipped, not failed, when unset.
//// `GRIND_BENCH_COMMIT`/`GRIND_BENCH_DIRTY` default to
//// `"unknown"`/`"0"`.

import gleam/int
import gleam/io
import gleam/string
import grind_bench/load/admission
import grind_bench/load/baseline
import grind_bench/load/maintenance
import grind_bench/load/open_loop
import grind_bench/load/profile
import grind_bench/load/runtime

pub fn main() -> Nil {
  case runtime.plain_arguments() {
    ["smoke"] -> baseline.run_smoke(1000)
    ["smoke", job_count] -> baseline.run_smoke(int(job_count))
    ["profile", job_count, consumers, concurrency] ->
      profile.run_profile(int(job_count), int(consumers), int(concurrency))
    ["l1", job_count, consumers, concurrency, queues, cost_ms, ..repeat] ->
      baseline.run_l1(
        int(job_count),
        int(consumers),
        int(concurrency),
        int(queues),
        int(cost_ms),
        repeat_index(repeat),
      )
    ["l7", job_count, consumers, concurrency, ..repeat] ->
      baseline.run_l7(
        int(job_count),
        int(consumers),
        int(concurrency),
        repeat_index(repeat),
      )
    ["l2", consumers, interval_ms, filler_rows, duration_ms, ..repeat] ->
      open_loop.run_l2(
        int(consumers),
        int(interval_ms),
        int(filler_rows),
        int(duration_ms),
        repeat_index(repeat),
      )
    ["l3", arrival_per_sec, duration_ms, ..repeat] ->
      open_loop.run_l3(
        int(arrival_per_sec),
        int(duration_ms),
        repeat_index(repeat),
      )
    ["l4", submitters, mode, total_submissions, ..repeat] ->
      admission.run_l4(
        int(submitters),
        mode,
        int(total_submissions),
        repeat_index(repeat),
      )
    ["l5", pruner_on, duration_ms, ..repeat] ->
      maintenance.run_l5(int(pruner_on), int(duration_ms), repeat_index(repeat))
    ["l6t1", concurrency, job_count, cost_ms, ..repeat] ->
      maintenance.run_l6t1(
        int(concurrency),
        int(job_count),
        int(cost_ms),
        repeat_index(repeat),
      )
    ["l6t2", k, d, lease, delay, concurrency, pool, repeat] ->
      maintenance.run_l6t2_resources(
        int(k),
        int(d),
        int(lease),
        int(delay),
        int(concurrency),
        int(pool),
        int(repeat),
      )
    ["l6t2", k, d, lease, delay, repeat] ->
      maintenance.run_l6t2_profile(
        int(k),
        int(d),
        int(lease),
        int(delay),
        int(repeat),
      )
    ["l6t2", k, d, ..repeat] ->
      maintenance.run_l6t2(int(k), int(d), repeat_index(repeat))
    _ -> usage()
  }
}

/// The optional last argument: zero unless given.
fn repeat_index(arguments: List(String)) -> Int {
  case arguments {
    [] -> 0
    [repeat] -> int(repeat)
    _ -> usage()
  }
}

fn usage() -> a {
  io.println(
    "unknown grind_bench/load invocation: "
    <> string.inspect(runtime.plain_arguments()),
  )
  io.println(
    "usage: gleam run -m grind_bench/load -- smoke [job_count] | l1 <job_count> <consumers> <concurrency> <queues> <cost_ms> [repeat] | l7 <job_count> <consumers> <concurrency> [repeat] | profile <job_count> <consumers> <concurrency> | l2 <consumers> <interval_ms> <filler_rows> <duration_ms> [repeat] | l3 <arrival_per_sec> <duration_ms> [repeat] | l4 <submitters> <hot|cold> <total_submissions> [repeat] | l5 <0|1 pruner_on> <duration_ms> [repeat] | l6t1 <concurrency> <job_count> <cost_ms> [repeat] | l6t2 <k_slow_acks> <d_ms> [repeat] | l6t2 <k_slow_acks> <d_ms> <lease_ms> <delay_ms> [<concurrency> <pool>] <repeat>",
  )
  runtime.halt(2)
  panic as "halted"
}

fn int(value: String) -> Int {
  case int.parse(value) {
    Ok(n) -> n
    Error(Nil) -> panic as { "not an integer: " <> value }
  }
}
