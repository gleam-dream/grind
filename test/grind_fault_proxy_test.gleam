//// Fault-proxy tests (acknowledgement deadline).
////
//// These sit a real TCP relay (`grind_fault_proxy.erl`, bound through
//// `fault_proxy.gleam`) between a Grind `Database` and PostgreSQL, so a
//// `COMMIT`, `BEGIN` or renewal `UPDATE` meets a half-open socket: dropped in
//// one direction, or forwarded and then blackholed, but never closed.
//// `fault_proxy_pass_through_test` proves that the relay is transparent.
////
//// The timed tests print how long the affected call took. A single blocked
//// call must stay under twice the configured statement deadline. When one of
//// two acknowledgements is blocked, the other must finish within one deadline,
//// and the blocked one gets a longer limit that includes its retries.

import exception
import fault_proxy
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/json
import gleam/list
import gleam/option.{Some}
import gleam/string
import gleeunit/should
import grind/internal/attempt
import grind/internal/attempt/acknowledgement
import grind/internal/consumer as queue
import grind/internal/job
import grind/internal/postgres
import grind/internal/registry
import grind/internal/worker
import grind/support/database.{with_database}
import grind/support/env.{with_url}
import grind/support/job_state.{wait_for_job_state_tolerating_errors}
import grind/support/submissions.{int_string_worker}
import grind/support/syncrep.{terminate_backend, wait_for_backend_gone}
import pog

@external(erlang, "grind_test_env", "fault_proxy_url")
fn fault_proxy_url() -> Result(String, Nil)

@external(erlang, "grind_test_env", "monotonic_ms")
fn monotonic_ms() -> Int

/// The manually-polled `ValidatedPolicy` every consumer in this suite
/// starts under: no `Poll` timer of its own.
fn manual_policy() -> queue.ValidatedPolicy {
  let assert Ok(policy) =
    queue.default_policy()
    |> queue.with_manual_polling
    |> queue.validate_policy
  policy
}

/// Starts a proxy in front of `base_url`'s real host/port and returns the
/// handle plus a database URL pointing at the proxy instead.
fn start_proxy_for(base_url: String) -> #(fault_proxy.Proxy, String) {
  let assert Ok(config) =
    pog.url_config(process.new_name("grind_fault_proxy_parse"), base_url)
  let assert Ok(#(proxy, proxy_port)) =
    fault_proxy.start(config.host, config.port)
  let url =
    "postgres://"
    <> config.user
    <> "@127.0.0.1:"
    <> int.to_string(proxy_port)
    <> "/"
    <> config.database
    <> "?sslmode=disable"
  #(proxy, url)
}

fn wait_for_idle_in_transaction_backend(
  connection: pog.Connection,
  checks_remaining: Int,
) -> Result(Int, Nil) {
  let query =
    pog.query(
      "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND usename = current_user AND pid <> pg_backend_pid() AND state = 'idle in transaction' ORDER BY query_start DESC LIMIT 1",
    )
    |> pog.returning({
      use pid <- decode.field(0, decode.int)
      decode.success(pid)
    })
  case pog.execute(query, on: connection) {
    Error(_) -> Error(Nil)
    Ok(returned) ->
      case returned.rows {
        [pid] -> Ok(pid)
        [] ->
          case checks_remaining > 0 {
            False -> Error(Nil)
            True -> {
              process.sleep(25)
              wait_for_idle_in_transaction_backend(
                connection,
                checks_remaining - 1,
              )
            }
          }
        _ -> Error(Nil)
      }
  }
}

/// Kills the backend a dropped request left idle in transaction, so a retry
/// that needs its row lock does not wait for
/// `idle_in_transaction_session_timeout`. Does nothing when none is stuck.
fn clear_stuck_backend(observer_connection: pog.Connection) -> Nil {
  case wait_for_idle_in_transaction_backend(observer_connection, 200) {
    Ok(pid) -> {
      terminate_backend(observer_connection, pid) |> should.equal(True)
      let _ = wait_for_backend_gone(observer_connection, pid, 600)
      Nil
    }
    Error(Nil) -> Nil
  }
}

fn retry_ack_until(
  database: postgres.Database,
  queue_name: String,
  attempt_owner: String,
  claimed: attempt.ClaimedJob,
  execution: worker.Execution,
  remaining: Int,
) -> Result(attempt.Acknowledged, postgres.QueueRunError) {
  let result =
    attempt.acknowledge(database, queue_name, attempt_owner, claimed, execution)
  case result, remaining > 0 {
    Ok(attempt.Decided), _ -> result
    _, False -> result
    _, True -> {
      process.sleep(50)
      retry_ack_until(
        database,
        queue_name,
        attempt_owner,
        claimed,
        execution,
        remaining - 1,
      )
    }
  }
}

/// Proves the harness itself works before any test relies on it: a plain
/// `Database` behind the proxy can connect, authenticate, and run the full
/// multi-statement, multi-transaction `migrate` — byte-for-byte transparent
/// relaying, not just "a socket accepted a connection".
pub fn fault_proxy_pass_through_test() {
  use base_url <- with_url(fault_proxy_url())
  let #(proxy, url) = start_proxy_for(base_url)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  use database <- with_database(url)
  let definition =
    int_string_worker("fault.proxy.pass.through", fn(value) {
      Ok("pass-through-" <> int.to_string(value))
    })
  let assert Ok(workers) = registry.new("fault-proxy-pass-through")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(handle) =
    postgres.submit(database, "fault-proxy-pass-through", definition, 5)
  let assert Ok(consumer) = queue.start(database, workers, manual_policy())
  use <- exception.defer(fn() {
    let _ = queue.stop(consumer)
    Nil
  })
  queue.process_one(consumer) |> should.equal(Ok(True))
  postgres.outcome(database, handle)
  |> should.equal(Ok(job.SucceededWith("pass-through-5")))
}

@external(erlang, "grind_fault_proxy_probe", "replaced")
fn replaced(
  pattern: String,
  with: String,
  chunks: List(String),
) -> #(String, List(String))

/// TCP can split a statement anywhere. The proxy replaces the whole pattern, or
/// passes on what only began like it. The last list is what it held after each
/// chunk.
pub fn fault_proxy_replaces_a_split_pattern_test() {
  use #(chunks, received, held) <- list.each([
    #(["a version b"], "a VERSION b", [""]),
    #(["a ver", "sion b"], "a VERSION b", ["ver", ""]),
    #(["a v", "ers", "ion", " b"], "a VERSION b", ["v", "vers", "", ""]),
    #(["a ver", "b version"], "a verb VERSION", ["ver", ""]),
    #(["a ver", "y b"], "a very b", ["ver", ""]),
    #(["a version", " version"], "a VERSION VERSION", ["", ""]),
    #(["versionver", "sion"], "VERSIONVERSION", ["ver", ""]),
  ])
  replaced("version", "VERSION", chunks) |> should.equal(#(received, held))
}

/// T1: `drop_reply` on a manual acknowledgement's own `COMMIT`. The request
/// genuinely reaches PostgreSQL and commits; only the reply is lost, on a
/// socket that is never closed. Prints how long `acknowledge` actually
/// took to return, then reconciles the lost reply from the durable receipt.
pub fn fault_proxy_t1_drop_reply_test() {
  use base_url <- with_url(fault_proxy_url())
  let #(proxy, url) = start_proxy_for(base_url)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  let assert Ok(validated) =
    postgres.settings(url)
    |> postgres.with_pool_size(1)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let deadline_ms = postgres.statement_deadline_ms(database)
  let assert Ok(Nil) = postgres.migrate(database)
  let definition =
    int_string_worker("fault.proxy.t1", fn(value) {
      Ok("t1-" <> int.to_string(value))
    })
  let assert Ok(workers) = registry.new("fault-proxy-t1")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(handle) =
    postgres.submit(database, "fault-proxy-t1", definition, 7)
  let attempt_owner = "fault-proxy-t1-owner"
  let assert Ok(Some(claimed)) =
    attempt.claim_one(
      database,
      "fault-proxy-t1",
      workers,
      attempt_owner,
      30_000,
    )
  let execution = attempt.execute_claim_inline(claimed)
  let job_id = job.id_value(handle)
  let #(_, attempt_id, epoch) = attempt.claim_identity(claimed)
  let command_id =
    acknowledgement.acknowledgement_command_id(job_id, attempt_id, epoch)

  let notify = process.new_subject()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(fault_proxy.OnCommit, fault_proxy.DropReply),
    notify,
  )

  let reply = process.new_subject()
  let start_ms = monotonic_ms()
  let _ =
    process.spawn_unlinked(fn() {
      let ack_result =
        attempt.acknowledge(
          database,
          "fault-proxy-t1",
          attempt_owner,
          claimed,
          execution,
        )
      process.send(reply, ack_result)
    })
  let assert Ok(fault_proxy.CommitSeen(_, _)) =
    process.receive(notify, within: 3000)

  // Bounded by the checkout deadline armed at the ack's own `BEGIN`, not by
  // the outer wait here.
  case process.receive(reply, within: 20_000) {
    Ok(Ok(attempt.Decided)) -> {
      let elapsed = monotonic_ms() - start_ms
      io.println(
        "T1 drop_reply manual ack: bounded, acknowledge itself returned Ok(True) after "
        <> int.to_string(elapsed)
        <> " ms (no reconciliation needed)",
      )
      { elapsed < 2 * deadline_ms } |> should.equal(True)
    }
    Ok(Error(postgres.QueueAckUnknown(returned_command_id, _))) -> {
      let elapsed = monotonic_ms() - start_ms
      io.println(
        "T1 drop_reply manual ack: bounded, acknowledge returned QueueAckUnknown after "
        <> int.to_string(elapsed)
        <> " ms",
      )
      { elapsed < 2 * deadline_ms } |> should.equal(True)
      returned_command_id |> should.equal(command_id)
      let assert Ok(postgres.AcknowledgementReceipt(committed_state:, ..)) =
        postgres.reconcile_acknowledgement(database, handle, command_id)
      committed_state |> should.equal(job.Succeeded)
    }
    Ok(other) ->
      panic as { "T1: unexpected ack result " <> string.inspect(other) }
    Error(Nil) -> {
      io.println(
        "T1 drop_reply manual ack: UNBOUNDED — acknowledge did not return within 20000 ms",
      )
      panic as "T1: acknowledge never returned; see stdout for the unbounded finding"
    }
  }
  postgres.outcome(database, handle)
  |> should.equal(Ok(job.SucceededWith("t1-7")))
}

/// T2: `drop_request` on a manual acknowledgement's own `COMMIT`. PostgreSQL
/// never sees the statement at all and is left idle in transaction, holding
/// the row's lock, until the server-side timeout (or this test's observer
/// backstop) clears it. Prints how long `acknowledge` itself took,
/// confirms no receipt exists (nothing ever committed), then retries the
/// identical acknowledgement once the lock is free.
pub fn fault_proxy_t2_drop_request_test() {
  use base_url <- with_url(fault_proxy_url())
  let #(proxy, url) = start_proxy_for(base_url)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })

  let assert Ok(observer_validated) =
    postgres.settings(base_url)
    |> postgres.with_pool_size(2)
    |> postgres.validate
  let assert Ok(observer) = postgres.start(observer_validated)
  use <- exception.defer(fn() { postgres.close(observer) })
  let observer_connection = postgres.connection(observer)

  let assert Ok(validated) =
    postgres.settings(url)
    |> postgres.with_pool_size(1)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let deadline_ms = postgres.statement_deadline_ms(database)
  let assert Ok(Nil) = postgres.migrate(database)
  let definition =
    int_string_worker("fault.proxy.t2", fn(value) {
      Ok("t2-" <> int.to_string(value))
    })
  let assert Ok(workers) = registry.new("fault-proxy-t2")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(handle) =
    postgres.submit(database, "fault-proxy-t2", definition, 9)
  let attempt_owner = "fault-proxy-t2-owner"
  let assert Ok(Some(claimed)) =
    attempt.claim_one(
      database,
      "fault-proxy-t2",
      workers,
      attempt_owner,
      30_000,
    )
  let execution = attempt.execute_claim_inline(claimed)
  let job_id = job.id_value(handle)
  let #(_, attempt_id, epoch) = attempt.claim_identity(claimed)
  let command_id =
    acknowledgement.acknowledgement_command_id(job_id, attempt_id, epoch)

  let notify = process.new_subject()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(fault_proxy.OnCommit, fault_proxy.DropRequest),
    notify,
  )

  let reply = process.new_subject()
  let start_ms = monotonic_ms()
  let _ =
    process.spawn_unlinked(fn() {
      let ack_result =
        attempt.acknowledge(
          database,
          "fault-proxy-t2",
          attempt_owner,
          claimed,
          execution,
        )
      process.send(reply, ack_result)
    })
  let assert Ok(fault_proxy.CommitSeen(_, _)) =
    process.receive(notify, within: 3000)

  // Bounded by the checkout deadline armed at the ack's own `BEGIN`, even
  // though the request itself was dropped. The call returns on its own,
  // without the observer below.
  case process.receive(reply, within: 20_000) {
    Ok(result) -> {
      let elapsed = monotonic_ms() - start_ms
      io.println(
        "T2 drop_request manual ack: bounded, acknowledge returned "
        <> string.inspect(result)
        <> " after "
        <> int.to_string(elapsed)
        <> " ms",
      )
      { elapsed < 2 * deadline_ms } |> should.equal(True)
    }
    Error(Nil) -> {
      io.println(
        "T2 drop_request manual ack: UNBOUNDED — acknowledge did not return within 20000 ms",
      )
      panic as "T2: acknowledge never returned; see stdout for the unbounded finding"
    }
  }

  // Nothing ever reached the server, so nothing ever committed.
  postgres.reconcile_acknowledgement(database, handle, command_id)
  |> should.equal(Error(postgres.ReceiptNotFound))

  clear_stuck_backend(observer_connection)

  retry_ack_until(
    database,
    "fault-proxy-t2",
    attempt_owner,
    claimed,
    execution,
    60,
  )
  |> should.equal(Ok(attempt.Decided))
  postgres.outcome(database, handle)
  |> should.equal(Ok(job.SucceededWith("t2-9")))
}

/// T4: the coordinator's own lease-renewal `UPDATE`, `drop_reply`'d. Not
/// wrapped in a transaction — a single autocommit statement through the pool.
pub fn fault_proxy_t4_renewal_drop_reply_test() {
  use base_url <- with_url(fault_proxy_url())
  let #(proxy, url) = start_proxy_for(base_url)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  let assert Ok(validated) =
    postgres.settings(url)
    |> postgres.with_pool_size(1)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let deadline_ms = postgres.statement_deadline_ms(database)
  let assert Ok(Nil) = postgres.migrate(database)
  let definition =
    int_string_worker("fault.proxy.t4", fn(value) {
      Ok("t4-" <> int.to_string(value))
    })
  let assert Ok(workers) = registry.new("fault-proxy-t4")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(_handle) =
    postgres.submit(database, "fault-proxy-t4", definition, 3)
  let attempt_owner = "fault-proxy-t4-owner"
  let assert Ok(Some(claimed)) =
    attempt.claim_one(
      database,
      "fault-proxy-t4",
      workers,
      attempt_owner,
      30_000,
    )

  let notify = process.new_subject()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(
      fault_proxy.OnSql("UPDATE grind_jobs j SET lease_expires_at"),
      fault_proxy.DropReply,
    ),
    notify,
  )

  let reply = process.new_subject()
  let start_ms = monotonic_ms()
  let _ =
    process.spawn_unlinked(fn() {
      let renew_result =
        attempt.renew_many_observed(
          postgres.connection(database),
          "fault-proxy-t4",
          attempt_owner,
          [attempt.lease_fence(claimed, attempt_owner)],
          30_000,
        ).value
      process.send(reply, renew_result)
    })
  let assert Ok(fault_proxy.CommitSeen(_, _)) =
    process.receive(notify, within: 3000)

  case process.receive(reply, within: 20_000) {
    Ok(result) -> {
      let elapsed = monotonic_ms() - start_ms
      io.println(
        "T4 renewal drop_reply: bounded, renew returned "
        <> string.inspect(result)
        <> " after "
        <> int.to_string(elapsed)
        <> " ms",
      )
      { elapsed < 2 * deadline_ms } |> should.equal(True)
      result
      |> should.equal(Error(pog.QueryTimeout))
    }
    Error(Nil) -> {
      io.println(
        "T4 renewal drop_reply: UNBOUNDED — renew did not return within 20000 ms",
      )
      panic as "T4: renew never returned; see stdout for the unbounded finding"
    }
  }
}

/// T5: `drop_reply` on a manual acknowledgement's own implicit `BEGIN`
/// (pog's `pog.transaction` sends `begin` as the transaction's first
/// statement on the connection it just checked out) — the same checkout
/// holds through `BEGIN`, so any client-side bound armed at checkout time
/// applies here exactly as it does to `COMMIT` in T1.
pub fn fault_proxy_t5_begin_drop_reply_test() {
  use base_url <- with_url(fault_proxy_url())
  let #(proxy, url) = start_proxy_for(base_url)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })
  let assert Ok(validated) =
    postgres.settings(url)
    |> postgres.with_pool_size(1)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let deadline_ms = postgres.statement_deadline_ms(database)
  let assert Ok(Nil) = postgres.migrate(database)
  let definition =
    int_string_worker("fault.proxy.t5", fn(value) {
      Ok("t5-" <> int.to_string(value))
    })
  let assert Ok(workers) = registry.new("fault-proxy-t5")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(handle) =
    postgres.submit(database, "fault-proxy-t5", definition, 11)
  let attempt_owner = "fault-proxy-t5-owner"
  let assert Ok(Some(claimed)) =
    attempt.claim_one(
      database,
      "fault-proxy-t5",
      workers,
      attempt_owner,
      30_000,
    )
  let execution = attempt.execute_claim_inline(claimed)
  let job_id = job.id_value(handle)
  let #(_, attempt_id, epoch) = attempt.claim_identity(claimed)
  let command_id =
    acknowledgement.acknowledgement_command_id(job_id, attempt_id, epoch)

  let notify = process.new_subject()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(fault_proxy.OnBegin, fault_proxy.DropReply),
    notify,
  )

  let reply = process.new_subject()
  let start_ms = monotonic_ms()
  let _ =
    process.spawn_unlinked(fn() {
      let ack_result =
        attempt.acknowledge(
          database,
          "fault-proxy-t5",
          attempt_owner,
          claimed,
          execution,
        )
      process.send(reply, ack_result)
    })
  let assert Ok(fault_proxy.CommitSeen(_, _)) =
    process.receive(notify, within: 3000)

  // Unlike T1's dropped COMMIT reply, a dropped BEGIN reply means pog's
  // `transaction_layer` never even calls the callback (the `use _ <-
  // result.try(do(conn, "begin"))` short-circuits first) — no acknowledgement
  // was ever attempted, so this must come back `QueueAckUnknown` with no
  // receipt and the job left `Executing`, never `QueueAckFailed` (pog does
  // not expose which statement inside the transaction actually failed, so
  // Grind conservatively treats every `TransactionQueryError` alike).
  case process.receive(reply, within: 20_000) {
    Ok(Error(postgres.QueueAckUnknown(returned_command_id, _))) -> {
      let elapsed = monotonic_ms() - start_ms
      io.println(
        "T5 BEGIN drop_reply: bounded, acknowledge returned QueueAckUnknown after "
        <> int.to_string(elapsed)
        <> " ms (BEGIN itself never got a reply, so the callback never ran)",
      )
      { elapsed < 2 * deadline_ms } |> should.equal(True)
      returned_command_id |> should.equal(command_id)
    }
    Ok(other) ->
      panic as { "T5: unexpected ack result " <> string.inspect(other) }
    Error(Nil) -> {
      io.println(
        "T5 BEGIN drop_reply: UNBOUNDED — acknowledge did not return within 20000 ms",
      )
      panic as "T5: acknowledge never returned; see stdout for the unbounded finding"
    }
  }
  postgres.reconcile_acknowledgement(database, handle, command_id)
  |> should.equal(Error(postgres.ReceiptNotFound))
  postgres.state(database, handle) |> should.equal(Ok(job.Executing))

  // The client-side forced disconnect (once armed) closes the relay's
  // upstream socket too, so the real backend's own open `BEGIN` rolls back
  // on connection loss — no observer backstop needed here. A fresh
  // acknowledgement attempt on a healthy connection now succeeds normally.
  attempt.acknowledge(
    database,
    "fault-proxy-t5",
    attempt_owner,
    claimed,
    execution,
  )
  |> should.equal(Ok(attempt.Decided))
  postgres.outcome(database, handle)
  |> should.equal(Ok(job.SucceededWith("t5-11")))
}

type T3Started {
  T3Started(name: String, release: process.Subject(Nil))
}

/// T3: automatic consumer, `maximum_concurrency: 2`. A's own acknowledgement
/// `COMMIT` is `drop_request`'d; B runs on a sibling attempt under the same
/// coordinator. Each attempt owns its acknowledgement, so B must finish
/// while A is still waiting for its first checkout deadline. A must then
/// settle its retained proposal through the automatic retry without
/// invoking either handler again.
pub fn fault_proxy_t3_concurrent_divergence_test() {
  use base_url <- with_url(fault_proxy_url())
  let #(proxy, url) = start_proxy_for(base_url)
  use <- exception.defer(fn() { fault_proxy.stop(proxy) })

  let assert Ok(observer_validated) =
    postgres.settings(base_url)
    |> postgres.with_pool_size(2)
    |> postgres.validate
  let assert Ok(observer) = postgres.start(observer_validated)
  use <- exception.defer(fn() { postgres.close(observer) })
  let observer_connection = postgres.connection(observer)

  let assert Ok(validated) =
    postgres.settings(url)
    |> postgres.with_pool_size(3)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let assert Ok(Nil) = postgres.migrate(database)

  let assert Ok(input_codec) =
    worker.codec("fp-t3-input-v1", worker.infallible(json.int), decode.int)
  let assert Ok(output_codec) =
    worker.codec(
      "fp-t3-output-v1",
      worker.infallible(json.string),
      decode.string,
    )
  let started = process.new_subject()
  // Each worker's own release subject is created *inside* the worker
  // closure, in the worker actor's own process — a `Subject` can only be
  // `receive`d by the process that created it (`gleam/erlang/process`), so
  // a subject created ahead of time in the test process and closed over
  // here would crash the worker with "Cannot receive with a subject owned
  // by another process" the moment it tried to receive on it.
  let assert Ok(definition_a) =
    worker.define(
      "fault.proxy.t3.a",
      "v1",
      input_codec,
      output_codec,
      fn(value) {
        let release = process.new_subject()
        process.send(started, T3Started("a", release))
        case process.receive(release, within: 20_000) {
          Ok(Nil) -> Ok("a-" <> int.to_string(value))
          Error(Nil) -> Ok("a-timed-out")
        }
      },
    )
  let assert Ok(definition_b) =
    worker.define(
      "fault.proxy.t3.b",
      "v1",
      input_codec,
      output_codec,
      fn(value) {
        let release = process.new_subject()
        process.send(started, T3Started("b", release))
        case process.receive(release, within: 20_000) {
          Ok(Nil) -> Ok("b-" <> int.to_string(value))
          Error(Nil) -> Ok("b-timed-out")
        }
      },
    )
  let assert Ok(workers) = registry.new("fault-proxy-t3")
  let assert Ok(workers) = registry.register(workers, definition_a)
  let assert Ok(workers) = registry.register(workers, definition_b)

  let assert Ok(handle_a) =
    postgres.submit(database, "fault-proxy-t3", definition_a, 1)
  let assert Ok(handle_b) =
    postgres.submit(database, "fault-proxy-t3", definition_b, 2)
  let assert Ok(observed_a) =
    postgres.bind_handle(observer, definition_a, job.id_value(handle_a))
  let assert Ok(observed_b) =
    postgres.bind_handle(observer, definition_b, job.id_value(handle_b))

  let assert Ok(policy) =
    queue.default_policy()
    |> queue.with_maximum_concurrency(2)
    |> queue.with_poll_interval(50)
    |> queue.with_lease_duration(30_000)
    |> queue.validate_policy
  let assert Ok(consumer) = queue.start(database, workers, policy)
  use <- exception.defer(fn() {
    let _ = queue.stop(consumer)
    Nil
  })

  let assert Ok(T3Started(first_name, first_release)) =
    process.receive(started, within: 5000)
  let assert Ok(T3Started(second_name, second_release)) =
    process.receive(started, within: 5000)
  let #(release_a, release_b) = case first_name, second_name {
    "a", "b" -> #(first_release, second_release)
    "b", "a" -> #(second_release, first_release)
    _, _ -> panic as "T3: expected exactly one start each for a and b"
  }

  let notify = process.new_subject()
  fault_proxy.arm(
    proxy,
    fault_proxy.Armed(fault_proxy.OnCommit, fault_proxy.DropRequest),
    notify,
  )

  let start_ms = monotonic_ms()
  process.send(release_a, Nil)
  let assert Ok(fault_proxy.CommitSeen(_, _)) =
    process.receive(notify, within: 3000)
  process.send(release_b, Nil)

  wait_for_job_state_tolerating_errors(observer, observed_b, job.Succeeded, 500)
  |> should.equal(True)
  let b_elapsed = monotonic_ms() - start_ms
  { b_elapsed < postgres.statement_deadline_ms(database) }
  |> should.equal(True)
  postgres.state(observer, observed_a) |> should.equal(Ok(job.Executing))
  io.println(
    "T3: B succeeded in "
    <> int.to_string(b_elapsed)
    <> " ms total while A's own ack COMMIT request was stuck (drop_request)",
  )

  clear_stuck_backend(observer_connection)

  // The failed transaction and its receipt lookup each have their own
  // checkout deadline. The retry timer starts after both calls return;
  // measuring from B's now-independent completion must include both.
  let retry_budget_ms =
    2 * postgres.statement_deadline_ms(database) + 30_000 / 3 + 2000
  let settled =
    wait_for_job_state_tolerating_errors(
      observer,
      observed_a,
      job.Succeeded,
      retry_budget_ms / 20,
    )
  case settled {
    True -> Nil
    False -> {
      io.println(string.inspect(postgres.state(observer, observed_a)))
      io.println(
        "T3 unsettled after " <> int.to_string(monotonic_ms() - start_ms),
      )
      Nil
    }
  }
  settled |> should.equal(True)
  postgres.outcome(observer, observed_a)
  |> should.equal(Ok(job.SucceededWith("a-1")))
  postgres.outcome(observer, observed_b)
  |> should.equal(Ok(job.SucceededWith("b-2")))
  process.receive(started, within: 50) |> should.equal(Error(Nil))
  let a_elapsed = monotonic_ms() - start_ms
  io.println(
    "T3: A converged to Succeeded via the automatic pending-ack retry in "
    <> int.to_string(a_elapsed)
    <> " ms total",
  )
}

/// No proxy: contention for a pool of one connection. One caller holds it for
/// 8 seconds while others wait in the queue past their own checkout deadline.
/// pgo reports that as a plain string that `pog_ffi:convert_error/1` cannot
/// convert and crashes on. Grind checks out through its own FFI, which turns
/// it into a typed error, so every waiting caller must get an answer and none
/// may crash.
pub fn fault_proxy_queue_deadline_test() {
  use base_url <- with_url(fault_proxy_url())
  let assert Ok(validated) =
    postgres.settings(base_url)
    |> postgres.with_pool_size(1)
    |> postgres.validate
  let assert Ok(database) = postgres.start(validated)
  use <- exception.defer(fn() { postgres.close(database) })
  let assert Ok(Nil) = postgres.migrate(database)
  let definition =
    int_string_worker("fault.proxy.contended", fn(value) {
      Ok("contended-" <> int.to_string(value))
    })
  let assert Ok(handle) =
    postgres.submit(database, "fault-proxy-contended", definition, 1)

  let connection = postgres.connection(database)
  let holder_started = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(holder_started, Nil)
      let _ =
        pog.query("SELECT pg_sleep(8)")
        |> pog.timeout(15_000)
        |> pog.execute(on: connection)
      Nil
    })
  let assert Ok(Nil) = process.receive(holder_started, within: 2000)
  // Give the holder a moment to actually check out the sole connection
  // before the contended calls below start queueing behind it.
  process.sleep(300)

  // A burst of several contended callers, not just one: `pgo_pool`'s CoDel
  // overload shedding needs sustained observed queueing delay before it
  // starts returning the (already-handled) `none_available` shape, so a
  // single contended caller mostly just gets that graceful rejection. A
  // burst gives the narrower "reached the front of the queue, but its own
  // deadline fired a moment before it could claim the holder" race (the
  // shape with no `convert_error` clause) more chances to actually occur.
  let reply = process.new_subject()
  let start_ms = monotonic_ms()
  let monitors =
    list.repeat(Nil, 8)
    |> list.map(fn(_) {
      let pid =
        process.spawn_unlinked(fn() {
          let outcome = postgres.state(database, handle)
          process.send(reply, outcome)
        })
      process.monitor(pid)
    })
  let selector =
    list.fold(monitors, process.new_selector(), fn(selector, monitor) {
      process.select_specific_monitor(selector, monitor, CallerDown)
    })
    |> process.select_map(reply, CallerReplied)
  await_contended_callers(selector, start_ms, 8)
}

fn await_contended_callers(
  selector: process.Selector(ContendedCaller),
  start_ms: Int,
  remaining: Int,
) -> Nil {
  case remaining > 0 {
    False -> Nil
    True ->
      case process.selector_receive(selector, within: 8000) {
        Ok(CallerReplied(outcome)) -> {
          let elapsed = monotonic_ms() - start_ms
          io.println(
            "a contended postgres.state call returned "
            <> string.inspect(outcome)
            <> " after "
            <> int.to_string(elapsed)
            <> " ms — no crash",
          )
          await_contended_callers(selector, start_ms, remaining - 1)
        }
        Ok(CallerDown(process.ProcessDown(reason: process.Normal, ..))) ->
          // The same process both replied and then exited normally
          // afterward — its own monitor's `DOWN` is not a crash signal,
          // just bookkeeping noise from a caller that already reported
          // its result via `CallerReplied` above. Does not consume the
          // `remaining` budget; only unexpected exits do.
          await_contended_callers(selector, start_ms, remaining)
        Ok(CallerDown(down)) -> {
          let elapsed = monotonic_ms() - start_ms
          panic as {
            "a contended caller crashed after "
            <> int.to_string(elapsed)
            <> " ms instead of getting a typed error back: "
            <> string.inspect(down)
          }
        }
        Error(Nil) ->
          panic as {
            int.to_string(remaining)
            <> " contended caller(s) neither replied nor went down within 8000 ms"
          }
      }
  }
}

type ContendedCaller {
  CallerReplied(Result(job.State, postgres.JobReadError))
  CallerDown(process.Down)
}
