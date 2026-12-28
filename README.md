# Grind

[![CI](https://github.com/gleam-dream/grind/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gleam-dream/grind/actions/workflows/ci.yml)
[![grind on Hex](https://img.shields.io/hexpm/v/grind?label=Hex%3A%20grind)](https://hex.pm/packages/grind)
[![Gleam](https://img.shields.io/badge/Gleam-FFAFF3?logo=gleam&logoColor=000000)](https://gleam.run/)

Grind is a durable background-job runtime for Gleam applications on Erlang/OTP and PostgreSQL. It retains typed job outcomes in PostgreSQL and runs handlers under OTP supervision.

Grind is its own implementation in Gleam, Erlang and SQL. It does not wrap or call [Oban](https://github.com/oban-bg/oban), and it does not use Oban's schema. Its test suite compares chosen scenarios against Oban OSS 2.24.1 as a behavioural reference, and Grind differs from Oban on purpose where its design says so ([oracle reference](https://github.com/gleam-dream/grind/blob/main/docs/ORACLE.md)).

Use Grind for work that must outlive its request in an Erlang/OTP and PostgreSQL application: notifications, provider callbacks, and delayed or retryable tasks. Jobs can be admitted in the same database transaction as an application write. Operators can recover work when an external effect is uncertain.

Grind is a fit for durable individual jobs with local per-node queue limits. It does not currently provide cron schedules, durable dependency workflows, batch coordination, or cluster-wide rate limits.

## Capabilities

- Define workers with typed input, output, and optional error values, explicit JSON codecs, and versioned stored contracts.
- Submit jobs immediately or for a scheduled time; use stable submission IDs and recover an ambiguous admission with its pending command.
- Configure scoped uniqueness, retries, snoozes, handler timeouts, and what happens after an abandoned attempt.
- Run named queues under OTP supervision with per-node concurrency, database leases, and independent lease renewal.
- Read typed job state and outcomes; list jobs, inspect queue statistics, quarantine expired attempts, and prune finished jobs in bounded batches.
- Observe typed lifecycle events and runtime diagnostics through Sinal. Events are best-effort; durable rows are the source of job outcomes.
- Submit in the caller's open `READ COMMITTED` transaction, or let Grind own admission's transaction.
- Apply Grind migrations at startup or as a deployment step, with one migration owner for each schema.

## Install

Add Grind from Hex:

```sh
gleam add grind
```

The example below uses these direct dependencies. Commit `gleam.toml` and
`manifest.toml` to retain the resolved versions.

```toml
[dependencies]
grind = ">= 0.5.0 and < 0.6.0"
gleam_stdlib = ">= 0.70.0 and < 2.0.0"
gleam_erlang = ">= 1.0.0 and < 2.0.0"
gleam_otp = ">= 1.0.0 and < 2.0.0"
gleam_json = ">= 3.1.0 and < 4.0.0"
gleam_time = ">= 1.0.0 and < 2.0.0"
exception = ">= 2.1.1 and < 3.0.0"
pog = ">= 4.1.0 and < 4.2.0"
```

The Erlang target requires Gleam 1.18 or later and PostgreSQL 17 or later. The server must accept the connection parameter `client_connection_check_interval`, which it refuses on systems that do not support it, such as Windows. A pool whose connection parameters set `default_transaction_isolation` to another level than `read committed` is refused at start, because Grind needs that level and your own transactions would lose theirs. Ask for the level in each transaction that needs it, or use a separate pool. The repository's development shell uses OTP 29 and PostgreSQL 17.

### Behind a connection pooler

Connect Grind directly to PostgreSQL where you can. Grind asks PostgreSQL to end what it has given up, with connection parameters that a pooler can drop.

A start looks at one session of the shared pool, and at one opened as for renewing leases. It refuses to start when `client_connection_check_interval` is 0 there, or when the session's current schema is not Grind's. The second also happens without a pooler, when the role lacks `USAGE` on the schema. `grind.describe_start_error` says which. A start does not notice:

- other sessions of the pooler that still have old settings
- missing keepalives, in PostgreSQL or in PgBouncer
- transaction mode

With PgBouncer:

- **Transaction mode does not work.** Grind's statements then run in the wrong schema, and its `search_path` reaches the application's queries.
- **Session mode with `ignore_startup_parameters` alone is refused at start.** A claim, take or acknowledgement that nobody waits for would keep its locks until the statement ends, and could commit.
- **Session mode with all of the following works.** We ran Grind's tests of claims, renewal, recovery, settlements and endings through PgBouncer 1.25.2, and cut the network in front of it. If you leave out the keepalives, you lose a guard without a message.

In PgBouncer:

```ini
pool_mode = session
ignore_startup_parameters = client_connection_check_interval, default_transaction_isolation, idle_in_transaction_session_timeout, tcp_keepalives_idle, tcp_keepalives_interval, tcp_keepalives_count, tcp_user_timeout, search_path
tcp_keepidle = 5
tcp_keepintvl = 2
tcp_keepcnt = 3
tcp_user_timeout = 10000
```

In PostgreSQL, for the role that the pooler connects with. The settings hold for every application that uses this role, and the second one lowers a stricter default isolation level of the role. So give Grind a role of its own when another application relies on such a default:

```sql
ALTER ROLE app SET client_connection_check_interval = 200;
ALTER ROLE app SET default_transaction_isolation = 'read committed';
-- Twice the statement deadline, which is 4 seconds by default.
ALTER ROLE app SET idle_in_transaction_session_timeout = 8000;
ALTER ROLE app SET tcp_keepalives_idle = 5;
ALTER ROLE app SET tcp_keepalives_interval = 2;
ALTER ROLE app SET tcp_keepalives_count = 3;
ALTER ROLE app SET tcp_user_timeout = 10000;
```

PostgreSQL applies these settings when a session starts, and PgBouncer keeps its server sessions open. After the change, and before you start Grind, stop the clients that already use this role and send this on PgBouncer's admin console:

```sql
RECONNECT;
```

`RELOAD` does not replace the sessions. A client that stays connected keeps its old session until it disconnects. A restart of PgBouncer replaces all of them.

Use this only with Grind in its default schema, `public`, and keep `public` on the role's `search_path`. With `search_path` ignored, the connection that renews leases uses `public`, so a start with another schema is refused.

## Quick start

Define a worker, add Grind to the application's supervision tree, and submit through its registered name. This example uses application-owned `Email` values and simulates delivery by returning a message ID. The application supervisor owns startup, restart, and shutdown.

<!-- prettier-ignore-start -->

<!-- snips: test/grind/facade/readme_test.gleam#quick-start -->
```gleam
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/json
import gleam/otp/static_supervisor as supervisor
import gleam/time/duration
import grind
import grind/job
import grind/worker
import pog

pub type Email {
  Email(to: String, subject: String)
}

fn encode_email(email: Email) -> json.Json {
  json.object([
    #("to", json.string(email.to)),
    #("subject", json.string(email.subject)),
  ])
}

fn email_decoder() -> decode.Decoder(Email) {
  use to <- decode.field("to", decode.string)
  use subject <- decode.field("subject", decode.string)
  decode.success(Email(to:, subject:))
}

pub fn mailer() -> worker.Worker(Email, String, Nil) {
  worker.new(
    "mailer.send",
    input: worker.codec(worker.infallible(encode_email), email_decoder()),
    output: worker.codec(worker.infallible(json.string), decode.string),
    perform: fn(email) { Ok("msg:" <> email.to) },
  )
  |> worker.with_queue("mailers")
}

pub fn children(pool: pog.Config, name: process.Name(grind.Message)) {
  let config =
    grind.new(pool)
    |> grind.with_worker(mailer())
    |> grind.with_startup_migration
  supervisor.new(supervisor.OneForOne)
  |> supervisor.add(grind.supervised(config, name))
}

pub fn send(name: process.Name(grind.Message), email: Email) {
  let jobs = grind.named(name)
  let assert Ok(admission) = grind.submit(jobs, job.new(mailer(), email))
  grind.await(jobs, grind.handle(admission), within: duration.seconds(5))
}

```

<!-- prettier-ignore-end -->

`worker.codec` takes a `gleam/dynamic/decode` decoder. For a library that reads JSON text itself, such as [json_blueprint](https://hexdocs.pm/json_blueprint), `worker.json_codec` takes a function from the stored text to a value or a reason.

The example opts into startup migration. Version 15 builds an index with `CREATE INDEX CONCURRENTLY`, which PostgreSQL refuses inside a transaction; the [migration guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#schema-version-15-builds-an-index-concurrently) lists what operators must do. In production, give DDL permission to the runtime only when that is your migration plan; otherwise call `grind.migrate` in a deployment step or use your migration tool. Choose one migration owner per schema.

## How the runtime fits together

Each configured worker has typed codecs and a stable identity. The runtime starts a coordinator for each used queue; a coordinator claims work into local capacity and starts one temporary attempt actor per handler invocation. Each attempt is fenced by its lease and identity. A separate renewer uses a reserved database connection so ordinary pool saturation does not also stop lease renewal.

```mermaid
flowchart LR
  App[Application registers workers and submits jobs] --> Runtime[Grind OTP supervisor]
  Runtime --> Queue[Per-queue coordinator]
  Queue --> Attempt[Attempt actor]
  Attempt --> Handler[Linked application handler]
  Handler -->|application-owned effect| Provider[External system]
  Attempt -->|fenced outcome and receipt| Postgres[(PostgreSQL)]
  Queue --> Renewer[Lease renewer]
  Renewer -->|reserved connection| Postgres
  Runtime -->|best-effort events| Sinal[Sinal]
```

Queue concurrency is local to each node. Budget one dedicated renewal connection per used queue in addition to the main pool. The application owns external effects; a committed job outcome records Grind's view of the handler result, not an atomic transaction with a provider.

## What each job copies

BEAM processes share no heap. Sending a term to another process copies it and loses its internal sharing, so each copy costs the term's flat size, which can be many times what the term occupies on the sender's heap. Module literals and binaries over 64 bytes are the exceptions: the runtime passes them by reference.

Each claimed job carries its worker's execution closure, which captures the whole worker definition: your `perform` or `handle` function, the codecs, the retry policy and the settlement, and everything they capture. Grind copies that closure three times per job: into the attempt supervisor's start call, into the attempt actor, and into the handler process. Only the handler keeps its copy while the job runs. The attempt actor drops its copy once the handler starts, and the lease renewer receives only the attempt's fence. A worker with a flat size of 1 MB therefore costs about 3 MB of copying per job, and each running handler's heap holds about 1.5 MB of it after collection, on top of whatever the handler itself allocates. Grind copies only the worker that runs the job, not the other registered workers, and the input and output travel as encoded JSON strings. Separately, each queue's consumer holds that queue's whole registry in its supervisor's child specification and in its coordinator, and in its settler the settlements and endings of its workers, and copies it each time one of them starts. A worker that declares a settlement or an ending is also copied into the process that runs each try of it.

Calls copy no workers into the process that makes them, however many the runtime registers. `submit`, `submit_in`, `reconcile_submission`, the reads, `await`, `cancel`, `migrate` and the `admin` functions receive only the database handle from the runtime. `stop` receives the root supervisor and each queue's coordinator name and grace. `testing.drain` runs its jobs in a process it starts, and only that process receives the queue's workers. `admin.settle_due` runs settlements in the calling process, so each call copies the settlements of its queue's workers, each a closure over its worker's definition, and no other worker.

Keep the worker value small:

- Capture small references, such as an id, a process name or a pool name, not an environment record that holds catalogues, agents, codecs or clients.
- Keep static data in module constants or behind a handle such as a `persistent_term` key. Gleam inlines a constant where it is used, so a handler that refers to one captures nothing.
- Build codecs as the [json_blueprint codec guide](https://github.com/gleam-dream/json_blueprint/blob/main/docs/CODEC-PRACTICE.md) describes, on json_blueprint 2.1.1 or later.
- Bound the worker value in a test. Add a one-function Erlang module, like [`grind_usage_copy_size.erl`](examples/usage/src/grind_usage_copy_size.erl), that returns `erts_debug:flat_size(Term) * erlang:system_info(wordsize)`, the bytes one copy takes:

<!-- prettier-ignore-start -->

<!-- snips: examples/usage/src/grind_usage/copy_cost.gleam#copy-cost -->
```gleam
/// Static data lives in a module constant. Gleam inlines a constant where
/// it is used, so the handler below captures nothing and the runtime does
/// not copy the table with each job.
const vat_percent = [#("DE", 19), #("ES", 21), #("FR", 20), #("PT", 23)]

pub fn pricing() -> worker.Worker(Order, Int, Nil) {
  worker.new(
    "pricing.total",
    input: order_codec(),
    output: worker.codec(worker.infallible(json.int), decode.int),
    perform: fn(order) {
      case list.key_find(vat_percent, order.country) {
        Ok(percent) -> Ok(order.cents * { 100 + percent } / 100)
        Error(Nil) -> Ok(order.cents)
      }
    },
  )
}

@external(erlang, "grind_usage_copy_size", "flat_bytes")
fn flat_bytes(term: a) -> Int

/// Bound the worker value in a test, so a later capture of a large value
/// fails here instead of in production memory.
pub fn worker_stays_small() -> Nil {
  let assert True = flat_bytes(pricing()) < 4096
  Nil
}

```

<!-- prettier-ignore-end -->

`erts_debug:flat_size` also counts a module constant captured through a variable, which the runtime does not copy. Refer to the constant inside the handler, as above, and the measurement matches the copy.

## Enqueue many jobs

`grind.submit_many(jobs, list)` admits a list of jobs in one transaction: all commit or none does, and the admissions come back in list order. Jobs without a uniqueness policy are written together, so a batch costs a few round trips instead of several per job. A refused job refuses the whole batch with `BatchRefused(position, reason)`, where `reason` is the error `grind.submit` returns for that job; after `BatchCommitUnknown`, the commit reply was lost, so pass each pending submission to `grind.reconcile_submission`, as the [migration guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#submiterror-has-batchrefused-and-batchcommitunknown-variants) describes.

## Enqueue with an application write

`grind.submit_in` stages admission in the caller's open `READ COMMITTED` transaction on the same database. The job commits or rolls back with the application write. Its reply is staged admission, not proof that the outer transaction committed.

<!-- prettier-ignore-start -->

<!-- snips: examples/usage/src/grind_usage/transactions.gleam#transaction -->
```gleam
let order = support.unique("order")
let assert Ok(grind.Inserted(handle)) =
  pog.transaction(db, fn(tx) {
    let assert Ok(_) =
      pog.query("INSERT INTO usage_orders (id) VALUES ($1)")
      |> pog.parameter(pog.text(order))
      |> pog.execute(tx)
    grind.submit_in(jobs, tx, job.new(receipt, 9) |> job.with_id(order))
  })
```

<!-- prettier-ignore-end -->

The [runnable transaction example](examples/usage/src/grind_usage/transactions.gleam) also shows rollback behavior.

## Writing with a job's ending

A job that ends without success often has a row of the application's to set aside with it. Written by the handler, that row commits before the job does, so a crash between the two leaves them disagreeing, and a last attempt, a cancellation or a refused output is decided only after the handler returned. `worker.with_ending` gives the worker a function that Grind runs inside the transaction that ends the job. The cause carries what is known about it, such as the error:

<!-- prettier-ignore-start -->

<!-- snips: examples/usage/src/grind_usage/endings.gleam#declare-ending -->
```gleam
worker.responding(
  "invoice.import",
  input: id(),
  output: id(),
  handle: fn(_context, _id) { worker.Discarded("the invoice has no lines") },
)
|> worker.with_error_codec(text())
|> worker.with_ending(set_aside(imports))
```

<!-- snips: examples/usage/src/grind_usage/endings.gleam#describe-cause -->
```gleam
fn describe(cause: ended.Cause(String)) -> String {
  case cause {
    ended.BudgetExhausted(error)
    | ended.RetryDeclined(error)
    | ended.SettledAsFailed(error:, ..) -> error
    ended.SnoozeLimitReached(reason:, ..)
    | ended.ResultRefused(reason)
    | ended.Discarded(reason)
    | ended.Cancelled(ended.ByHandler(reason)) -> reason
    ended.Cancelled(ended.ByCaller) -> "cancelled"
  }
}

```

<!-- snips: examples/usage/src/grind_usage/endings.gleam#set-aside -->
```gleam
fn(transaction, job) {
  pog.query("UPDATE " <> imports <> " SET set_aside = $2 WHERE id = $1")
  |> pog.parameter(pog.int(ended.input(job)))
  |> pog.parameter(pog.text(describe(ended.cause(job))))
  |> pog.execute(on: transaction)
  |> result.replace(Nil)
  |> result.map_error(string.inspect)
}
```

<!-- prettier-ignore-end -->

The write and the end of the job commit together or not at all.

- **Your work does not run again because the write fails.** Grind first stores what the handler or the settlement answered. It then runs the function and ends the job in one commit, on one connection of the pool. The first try after a handler runs in that attempt's slot. The queue's settler runs later tries and the endings of settled jobs, one at a time and without a slot. If the function refuses or crashes, only that step is tried again, after one lease and then less often. Until it succeeds the job is `Executing`.
- It runs when the handler or a settlement ends the job without success. It does not run for a success. Six rarer paths end a job without it, such as the cancellation of a job that waits, or a server that still runs older code; the documentation of `worker.with_ending` lists them. Whoever cancels such a job, or ends one through `grind/admin`, must write the row.
- It may run more than once, so it must write only on its transaction and must not end it. Anything else is a follow-up job submitted there with `grind.submit_in`.
- `telemetry.ending_failed` reports each failed try, and `telemetry.ended` the end of the job. If no node can run the function any more, `admin.end_answered_in` ends the job in your transaction.
- Let the jobs of an old worker or codec version finish before you remove it. A server takes only jobs whose worker, version and codec versions it registers; the others stay queued. See [Cancel a job that no worker takes](#cancel-a-job-that-no-worker-takes).
- There are two ways to add an ending to a worker that is already live. Keep its version, and accept that jobs which end on an old server during the deploy have no row. Or give it a new version, and its jobs wait for a new server; register the old version beside it until the old jobs are finished.
- Grind locks the job's row first and the function locks yours after it. A transaction that takes them in the opposite order can deadlock with it.

## When a job is left uncertain

An attempt is abandoned when its node dies, its handler crashes or its handler exceeds its timeout. A crash is a panic, a failed `let assert` or any other exit of the handler's process; it is not retried as a failed attempt. Under the default policy Grind holds a crashed or timed-out job `uncertain` at once, with its cause and a description (for a crash, the kind of failure and where it happened, never a value it carried). An attempt whose lease a renewal finds lost while its handler runs is abandoned too: Grind stops the handler and sends no acknowledgement, and lease-expiry recovery holds the job with the cause `LeaseExpired`, as for a node that died. Grind cannot know whether its effect happened, so once `with_abandonment` allows no further replay it holds the job `uncertain` and never decides on its own. Declare on the worker how such a job is settled, and the queue's consumer hands it to that function, inside a transaction that also records the decision:

<!-- prettier-ignore-start -->

<!-- snips: examples/usage/src/grind_usage/uncertain.gleam#declare-settlement -->
```gleam
worker.new("agent.run", input: text(), output: text(), perform: run_agent)
|> worker.with_error_codec(text())
|> worker.with_timeout(worker.After(duration.milliseconds(100)))
|> worker.with_settlement(fn(transaction, abandoned) {
  // Short writes on the transaction only: they commit with the decision.
  use _ <- result.try(
    pog.query("INSERT INTO " <> notices <> " (run_id) VALUES ($1)")
    |> pog.parameter(pog.int(abandonment.job_id(abandoned)))
    |> pog.execute(on: transaction)
    |> result.map_error(string.inspect),
  )
  Ok(worker.ConfirmFailure("the agent run stopped mid-way"))
})
```

<!-- prettier-ignore-end -->

The function runs inside that transaction and is for database writes only: the notice and the failed outcome commit together or not at all. An effect that must happen only after the commit, such as a notification, an outside call or a message, is a follow-up job submitted on the same transaction with `grind.submit_in`. It commits with the decision and runs afterwards with a job's usual at-least-once delivery, so its handler must be safe to repeat. The function reaches the runtime through `grind.named`, captured when the worker is defined.

- Returning `Error` tries again later, with a growing delay, and the function may run more than once for one abandonment, so nothing in it may have effects outside the transaction. `LeaveUncertain(reason)` keeps the job for an operator; a slow outside read belongs in a checker job submitted the same way.
- A follow-up does not cover a job resolved by hand with `admin.resolve_uncertain`; an application's own tool uses `admin.resolve_uncertain_in` and `grind.submit_in` in one transaction. `AuthorizeReplay` under a pending cancellation declines the job and rolls back the follow-up, so check `cancellation_requested` first.
- Consumers settle due jobs as they poll; where they are polled by hand or not at all, call `admin.settle_due`. `grind/testing.abandoned` builds the abandoned job for a test of the function.

A periodic sweep of `admin.list(... |> admin.in_state(job.Uncertain))` is still needed for a handler that returns `Uncertain` itself, for workers that declare no settlement, for worker versions no running consumer registers, and for queues no node consumes.

## Outcomes as done, failed or uncertain

A durable runtime, or any caller that records attempts at an outside effect, needs to know for each outcome whether the effect is done (performed, with a result), failed (certainly not performed, so trying again cannot duplicate it) or uncertain (not known whether it was performed). Grind keeps its own types; they map to these three:

| Grind value                                                                                        | Effect outcome | Why                                                                                                                                                                                                                                                                                                   |
| -------------------------------------------------------------------------------------------------- | -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Succeeded(output)`, `ConfirmSuccess(output)`                                                      | done           | The handler or an operator reports the effect performed; only a committed `Succeeded` outcome proves the output is stored. An output its encoder refuses commits `RuntimeFailed` instead, and a `ConfirmSuccess` staged with `admin.resolve_uncertain_in` commits only with the caller's transaction. |
| `Failed(error)`, `ConfirmFailure(error)`, `Failed` outcome with `Business` or `BusinessUnrecorded` | failed         | Only under the rule below; Grind retries `Failed` and records no claim about the effect.                                                                                                                                                                                                              |
| `AuthorizeReplay`                                                                                  | failed         | Under the rule below; the job runs again.                                                                                                                                                                                                                                                             |
| `Failed` outcome with `ContractMismatch`                                                           | failed         | The handler did not run. Only a node before 0.5.0 writes it.                                                                                                                                                                                                                                          |
| `Uncertain(evidence)`, `LeaveUncertain(reason)`, an abandoned attempt under `HoldUncertain`        | uncertain      | Held until an operator or a declared settlement decides.                                                                                                                                                                                                                                              |
| `Failed` outcome with `RuntimeFailure`                                                             | uncertain      | The handler's result was refused after it ran, or its stored input did not decode; the outcome does not say which.                                                                                                                                                                                    |
| `Snoozed`, `Discarded`, `Cancelled`                                                                | none           | Decisions about running again; a cancellation replaces only an attempt that failed, snoozed or stopped.                                                                                                                                                                                               |

A handler that performs an outside effect returns `Failed` (or `Snoozed`) only when the effect certainly did not happen, and `Uncertain(evidence)` when it may have. A settlement or an operator confirms failure or authorizes replay only on the same evidence. `Pending(state)` is an unfinished job, not an outcome. `ReplayAfterLeaseExpiry` runs an abandoned attempt again without a decision, so use it only for idempotent effects. A job replayed that way may already have acted in the abandoned attempt, so its later `Failed` outcome, with `Business`, `BusinessUnrecorded` or `ContractMismatch`, speaks only for the last attempt and does not prove the effect absent.

## Recovery and operating limits

- A lost admission reply can return `CommitUnknown(pending)`. Retain that pending command and call `grind.reconcile_submission`; a missing receipt is still unknown. Reuse the same command identity when retrying.
- External effects are not exactly-once: submission receipts deduplicate the admission command, not a provider call. Use a provider-enforced idempotency key or an application ledger when effects must not repeat.
- An abandoned attempt is `Uncertain` by default because its external effect may have happened. Investigate the provider or business ledger before confirming the outcome or authorizing replay, or declare a settlement on the worker. Resolution attribution does not enforce operator permissions.
- Cancellation is cooperative intent. It cannot retract an effect or promise that the handler did no work. A running handler that returns `Succeeded` anyway, or whose result Grind refuses, keeps that outcome; one that fails, snoozes, discards or stops ends `Cancelled`, with no retry.
- `await` may return `Pending`; it does not cancel the job. Its final storage read can exceed the requested wait, and queued database checkout can exceed the storage-call deadline.
- Receipts are pruned with finished jobs. For deduplication or audit history that must outlive job retention, keep an application-owned business record.

## Cancel a job that no worker takes

A server takes only jobs whose worker, version and codec versions it registers. When you remove an old version too early, its jobs stay queued for ever. Deploy the version again, or cancel the jobs.

`telemetry.unrunnable_jobs` with the work `Unclaimed` names each queue and contract with such jobs, how many are due, and how long the oldest one is due. Every server sends it once a minute for all queues, so alert on the age:

- The event names what one server cannot run. Another server or service may run it, as in a rolling deploy. Then the age stays low while that server keeps up.
- The age of a job that no server runs grows with every event. Alert above the longest wait that you accept.
- An event is sent for at most 100 contracts, those whose oldest jobs wait longest. `contracts` says how many there are.
- A report that fails, for example because the database is away, sends nothing until the next minute.
- The report reads all due jobs: about 20 ms with 100,000 of them and 140 ms with 1,000,000, on a local PostgreSQL 17.

Before you cancel, make sure that no server or service still has these versions. `grind.cancel` needs a handle. If you do not have the one of the submission, take the ids of the queue's jobs from `admin.list` and bind each one to a stand-in worker with the contract of the event. A job of another contract is refused:

<!-- prettier-ignore-start -->

<!-- snips: examples/usage/src/grind_usage/observations.gleam#cancel-unclaimed -->
```gleam
fn cancel_unclaimed(
  jobs: grind.Grind,
  contract: telemetry.UnrunnableJobsMetadata,
  job_id: Int,
) -> Result(grind.CancelResult, String) {
  let codec = fn(version) {
    worker.codec(fn(_) { Error("never written") }, decode.dynamic)
    |> worker.with_codec_version(version)
  }
  // It never runs. `bind` refuses a job of another contract.
  let stand_in =
    worker.new(
      contract.worker_id,
      input: codec(contract.input_version),
      output: codec(contract.output_version),
      perform: Ok,
    )
    |> worker.with_version(contract.worker_version)
  let stand_in = case contract.error_version {
    Some(version) -> worker.with_error_codec(stand_in, codec(version))
    None -> stand_in
  }
  use handle <- result.try(
    grind.bind(jobs, stand_in, job_id)
    |> result.map_error(grind.describe_read_error),
  )
  grind.cancel(jobs, handle) |> result.map_error(grind.describe_cancel_error)
}
```

<!-- prettier-ignore-end -->

## Learn more

- [Compiled usage examples](examples/usage/README.md) cover workers, jobs, transactions, handlers, runtime configuration, uniqueness, recovery, retention, and migrations.
- [Public consumer guide](consumer/README.md) exercises the API from a separate package.
- [Design and operating contracts](docs/design/design-layer.pdf) document defaults and the detailed boundaries.
- [Migration guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md) lists what to change for each breaking release, and the [changelog](https://github.com/gleam-dream/grind/blob/main/CHANGELOG.md) lists every change.
- [Benchmark method and retained results](docs/BENCHMARKS.md) include historical measurements and their limits.
