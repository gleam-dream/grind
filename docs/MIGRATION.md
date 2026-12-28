# Migrating Grind

| From | To  | Read                                                                                                                                                                      |
| ---- | --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 0.4  | 0.5 | [Migrating from Grind 0.4 to 0.5](#migrating-from-grind-04-to-05)                                                                                                         |
| 0.3  | 0.4 | One change: a job that succeeds while its cancellation is pending ends `succeeded`. See the [changelog](https://github.com/gleam-dream/grind/blob/main/CHANGELOG.md#040). |
| 0.2  | 0.3 | [Migrating from Grind 0.2 to 0.3](#migrating-from-grind-02-to-03)                                                                                                         |

When you skip versions, follow every row between yours and the new one, the oldest first.

# Migrating from Grind 0.4 to 0.5

Grind 0.5.0 is a breaking release. Change the dependency to `grind >= 0.5.0 and < 0.6.0` in `gleam.toml`. There is no schema migration: the schema stays at version 15. The [changelog](https://github.com/gleam-dream/grind/blob/main/CHANGELOG.md#050) gives the details and the reasons of every change named here.

| Change                                                                        | Who must act                                                                  |
| ----------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| [PostgreSQL 17 is the minimum](#postgresql-17-is-the-minimum)                 | Every installation on PostgreSQL 16 or older                                  |
| [The connection is checked at start](#the-connection-is-checked-at-start)     | Installations behind a pooler, or that set connection parameters of their own |
| [A codec change needs its own deploy](#a-codec-change-needs-its-own-deploy)   | Every installation that changes an input, output or error codec               |
| [Read errors have other names](#read-errors-have-other-names)                 | Code that reads `WorkerMismatch` or `CodecMismatch`                           |
| [The mismatch event is gone](#the-mismatch-event-is-gone)                     | Handlers and alerts for `contract_mismatch_recorded`                          |
| [`grind.stop` has a new answer](#grindstop-has-a-new-answer)                  | Code that matches every `grind.StopOutcome`                                   |
| [A handler that traps exits is killed](#a-handler-that-traps-exits-is-killed) | Handlers that trap exits                                                      |

## Order of the upgrade

1. Upgrade PostgreSQL to 17 or later.
2. Behind a pooler, set it up as the README says under [Behind a connection pooler](https://github.com/gleam-dream/grind/blob/main/README.md#behind-a-connection-pooler).
3. Deploy 0.5.0 without a change to any codec.
4. When no server runs 0.4 any more, codecs may change again.

Servers on 0.4 and 0.5 have not been tested together on one schema. To avoid that state, stop the 0.4 servers before you start the first 0.5 server.

## PostgreSQL 17 is the minimum

**What changed.** On an older server `grind.start` returns `Unavailable`, with a text that names both versions.

**What to do.** Upgrade the server before you deploy.

## The connection is checked at start

**What changed.** Grind adds five connection parameters to its pool: `client_connection_check_interval`, `tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count` and `tcp_user_timeout`. Like `idle_in_transaction_session_timeout`, which Grind set before, they now replace your own values of the same name. `grind.start` and `grind.supervised` refuse:

- a session where `client_connection_check_interval` is 0, or where the schema is not the one of `grind.with_schema`;
- a `pog.Config` that sets `default_transaction_isolation` to another level than `read committed`;
- a `pog.Config` whose `options` parameter contains the name `default_transaction_isolation`, whatever its value.

**What to do.**

- **PgBouncer in session mode** works with the setup in the README. Transaction mode does not work.
- **A server that does not support `client_connection_check_interval`**, such as one on Windows, cannot be used.
- **If your application needs another isolation level**, ask for it at the start of each transaction, or use a separate pool.
- **Remove `default_transaction_isolation` from `options`**, also when it asks for `read committed`.
- **If a transaction of yours needs another idle limit**, set it with `SET LOCAL idle_in_transaction_session_timeout` inside that transaction. Grind's value is twice its statement deadline.
- **Handle `QueryTimeout` as "the statement may have committed".** An outage of about 7 seconds or more can now close the pool's connections, also under your own statements on that pool.

`grind.describe_start_error` names what is wrong when a start is refused.

## A codec change needs its own deploy

**What changed.** A server takes only jobs whose worker, version and codec versions it registers. A job with other codec versions stays queued. Servers on 0.4 took such a job and ended it as `contract_mismatch`.

**What to do.**

- **Do not change a codec in the deploy that brings 0.5.0.** A server on 0.4 can take a job of the new codec and end it.
- **Let the jobs of an old codec version finish before you remove that version from your code**, or cancel them.
- **Check unique jobs after a codec change.** A waiting job keeps its unique key, so a new submission with that key gets `Existing` and nothing runs. Cancel the waiting job with `grind.cancel` and the handle in `Existing`, then submit again. Under the states `unique.AllRetained` a cancelled job keeps its key too: change the policy, or wait until its period ends or the job is deleted.
- **Alert on `telemetry.unrunnable_jobs`** with the work `Unclaimed`. It reports these jobs once a minute, with their number and the age of the oldest. One report names at most 100 contracts, those whose oldest jobs wait longest, and `contracts` says how many there are.

## Read errors have other names

**What changed.** `registered` is what your worker declares and `stored` is what the job holds. `grind.CodecMismatch` holds one value, `job.CodecMismatch`, and `job.CodecKind` is removed.

| In                     | 0.4                | 0.5                  |
| ---------------------- | ------------------ | -------------------- |
| `grind.WorkerMismatch` | `expected_id`      | `registered_id`      |
| `grind.WorkerMismatch` | `expected_version` | `registered_version` |
| `grind.WorkerMismatch` | `actual_id`        | `stored_id`          |
| `grind.WorkerMismatch` | `actual_version`   | `stored_version`     |

```gleam
// 0.4
Error(grind.CodecMismatch(job.OutputCodec, expected, actual)) -> ..

// 0.5
Error(grind.CodecMismatch(job.OutputCodecMismatch(registered:, stored:))) -> ..
```

The compiler finds every use. Do not replace `expected` and `actual` by a text search: the removed event used them for opposite sides.

## The mismatch event is gone

**What changed.** `telemetry.contract_mismatch_recorded` and `telemetry.ContractMismatchMetadata` are removed, because no job ends that way any more.

**What to do.** Delete the handlers, and move alerts to `telemetry.unrunnable_jobs`. The compiler does not find a handler outside Gleam that is attached to `[grind, job, contract_mismatch_recorded]`. It gets no more events.

## `grind.stop` has a new answer

**What changed.** `StoppedUnconfirmed(active_attempts:)` says that the runtime stopped, but that a queue did not report what it was running. At least that many attempts were still running.

**What to do.** Add the case. A deploy script can go on after it. After `Error(StopTimedOut)` a process may still run, and a new runtime under the same name may be refused.

## A handler that traps exits is killed

**What changed.** Such a handler is killed without a message when its queue's shutdown grace expires or its queue's process crashes. It used to receive the shutdown signal as a message and keep running, so a second attempt could start beside it.

**What to do.** Finish cleanup that must happen within the grace, or do it in another process.

# Migrating from Grind 0.2 to 0.3

Grind 0.3.0 is a breaking release. Change the dependency to `grind >= 0.3.0 and < 0.4.0` in `gleam.toml`, then work through the sections below in order. The first one affects every installation.

| Change                                                                                                                              | Who must act                                                                    |
| ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| [Schema version 15 builds an index concurrently](#schema-version-15-builds-an-index-concurrently)                                   | Every installation: whoever runs migrations, with `grind.migrate` or cigogne    |
| [Grind depends on Sinal 0.2](#grind-depends-on-sinal-02)                                                                            | Applications that attach Sinal handlers to Grind events, or depend on Sinal 0.1 |
| [A handler crash has its own cause](#a-handler-crash-has-its-own-cause)                                                             | Workers with a declared settlement, and operators who read uncertain jobs       |
| [A lost lease stops the handler](#a-lost-lease-stops-the-handler)                                                                   | Operators who read uncertain jobs, and handlers with external effects           |
| [`SubmitError` has `BatchRefused` and `BatchCommitUnknown` variants](#submiterror-has-batchrefused-and-batchcommitunknown-variants) | Code that matches `grind.SubmitError` exhaustively                              |

New in 0.3.0 and not breaking: `grind.submit_many`, which admits a list of jobs in one transaction. Two behaviour changes need no action and are listed under [Other changes](#other-changes).

## Schema version 15 builds an index concurrently

**What changed.** Version 15 adds the index `grind_jobs_settle_due_idx` on `grind_jobs (queue, settle_at, id)` for uncertain jobs with a due time. PostgreSQL builds it with `CREATE INDEX CONCURRENTLY`, which cannot run inside a transaction. The version's marker row is then written in its own transaction, as every earlier version's is. A Grind 0.3 runtime that runs consumers refuses a schema below version 15 with `SchemaNotMigrated`.

**Why.** Every consumer whose workers declare a settlement polls for due uncertain jobs. Without the index each poll read every uncertain job of the installation: about 23 ms per poll at 200,000 uncertain jobs, against about 0.1 ms with it. A plain `CREATE INDEX` would block every write to the jobs table for the whole build. [ADR-0023](https://github.com/gleam-dream/grind/blob/main/docs/adr/0023-build-indexes-concurrently-outside-the-version-transaction.md) records the decision.

**What to do.** Apply version 15 before you start 0.3 nodes that run consumers, the way you already apply migrations:

- **With `grind.migrate` or `grind.with_startup_migration`.** Nothing changes in your code. `grind.migrate` builds the index on one connection before the version's transaction and holds Grind's migration lock as a session lock while it builds. That connection must keep its PostgreSQL session for the whole build: connect `grind.migrate` directly to PostgreSQL or through a pooler in session mode, never through a pooler in transaction mode.
- **With the cigogne mirror files.** Copy both new files from `priv/migrations`: `20261125000000-grind_v15_settle_due_idx.sql`, which builds the index and is marked `disable_transaction`, and `20261125000001-grind_v15.sql`, which writes the marker. Apply them in that order. Do not wrap the run in a transaction, for example with `psql --single-transaction` or a migration runner that puts every file in one `BEGIN`: PostgreSQL refuses `CREATE INDEX CONCURRENTLY` there. Cigogne takes no lock for the index file, so run one migrator at a time on a schema, and never mix cigogne and `grind.migrate` on one schema.

**Rolling upgrade.** Grind 0.2.2 nodes keep running against a version 15 schema unless they migrate it. A 0.2.2 runtime that runs consumers accepts any schema at version 14 or newer, so it starts, claims and acknowledges jobs as before. A 0.2.2 `grind.migrate`, and a 0.2.2 node started with `grind.with_startup_migration`, refuse version 15 with `UnsupportedSchemaVersion(15)`; such a node fails to start. This was checked by running Grind 0.2.2 against a schema built from the 0.3.0 migration files: a job ran to `Succeeded`, `grind.migrate` returned `Error(UnsupportedSchemaVersion(15))`, and `grind.start` with startup migration returned `Error(StartupMigrationFailed(UnsupportedSchemaVersion(15)))`. Upgrade in this order:

1. Remove `grind.with_startup_migration` from the 0.2 nodes, or plan for their restarts to fail until they run 0.3.
2. Apply version 15 once, from a deployment step: `grind.migrate` from a 0.3 runtime without consumers, or the cigogne files. The 0.2 nodes keep working meanwhile.
3. Replace the 0.2 nodes with 0.3 nodes. A 0.3 node with consumers refuses a schema below 15, so it must not start before step 2.

While both versions run, a 0.2 consumer reads the cause of a job that a 0.3 node held for a crash as `TimedOut`, because 0.2 knows no `HandlerCrashed`, and 0.2 nodes still treat a crash as a lease expiry.

**What to expect while it runs.**

- Job reads and writes continue. The build takes a `SHARE UPDATE EXCLUSIVE` lock on `grind_jobs`, which does not block `SELECT`, `INSERT`, `UPDATE` or `DELETE`, so submission, claims and acknowledgements keep working. The lock does block `VACUUM` (autovacuum included), `ANALYZE`, other index builds and other schema changes on `grind_jobs` until the build ends.
- The build waits for transactions that were already open when it started. A long application transaction, such as one that holds a `grind.submit_in` admission open, delays the build until it ends.
- The build reads the whole jobs table twice, so its time grows with the table's size. `grind.migrate` gives the version its migration deadline, 30 seconds by default, which a large table can exceed. Raise it for that run, for example `grind.with_migration_deadline(config, duration.minutes(30))`, and run `grind.migrate` as a deployment step rather than at node boot.
- A build that fails or is cut off by the deadline leaves an invalid index and no version 15 marker. Run `grind.migrate` again: it drops the invalid index and builds it again. A cigogne user drops it by hand (`DROP INDEX CONCURRENTLY IF EXISTS grind_jobs_settle_due_idx`) and runs cigogne again.

## Grind depends on Sinal 0.2

**What changed.** Grind's dependency moved from `sinal >= 0.1.0 and < 0.2.0` to `sinal >= 0.2.0 and < 0.3.0`. Grind's own events and their names are unchanged.

**Why.** Sinal 0.2 binds every handler to the process that attaches it, so a handler no longer outlives that process.

**What to do.** If your application depends on Sinal directly, change its range to `sinal >= 0.2.0 and < 0.3.0` and run `gleam deps update sinal`. Attach the handlers that observe Grind events from a long-lived supervised process, as the [Sinal migration guide](https://github.com/gleam-dream/sinal/blob/main/docs/MIGRATION.md) describes: a handler attached in a function that returns is detached when its process exits.

## A handler crash has its own cause

**What changed.** `grind/abandoned.Cause` has a third variant, `HandlerCrashed`, and `grind/testing.with_cause` accepts it. A handler crash is a panic, a failed `let assert`, or any other exit of the handler's process without a return. Under `HoldUncertain`, the default, Grind now holds the crashed job `uncertain` at once, with the cause `HandlerCrashed` and a description of at most 500 characters and 2000 bytes: the kind of failure, its module, function and line, and the message the developer wrote for a `panic`, `let assert ... as`, `assert ... as` or `todo as`. The description never holds a value the failure carried. In 0.2 the job stayed `executing` until its lease expired (30 seconds by default) and was then held `uncertain` with the cause `LeaseExpired` and the text `expired attempt requires outcome reconciliation`, as if its node had died. Under `ReplayAfterLeaseExpiry` a crashed job is still left to lease-expiry recovery, which replays it while replays remain and no cancellation is pending, and otherwise holds it `uncertain` with the cause `LeaseExpired`.

**Why.** A settlement and an operator could not tell a bug in the handler from a lost node, and the job waited a whole lease before anything could decide it.

**What to do.** Add a branch to every settlement that matches `abandoned.cause` exhaustively. A crash usually means a bug in the handler, so keeping the job for an operator is a safe default:

```gleam
// 0.2
case abandoned.cause(job) {
  abandoned.TimedOut -> Ok(worker.ConfirmFailure("timed out"))
  abandoned.LeaseExpired -> Ok(worker.LeaveUncertain("needs a person"))
}

// 0.3
case abandoned.cause(job) {
  abandoned.TimedOut -> Ok(worker.ConfirmFailure("timed out"))
  abandoned.HandlerCrashed -> Ok(worker.LeaveUncertain("the handler crashed"))
  abandoned.LeaseExpired -> Ok(worker.LeaveUncertain("needs a person"))
}
```

Code that waited for lease expiry after a crash now sees the job decided earlier. Jobs that a crash held `uncertain` before the upgrade keep the cause `LeaseExpired`. A message written with `panic as`, `let assert ... as`, `assert ... as` or `todo as` is stored as written, so do not interpolate job data into it.

## A lost lease stops the handler

**What changed.** When a lease renewal finds that a running attempt has lost its lease (the lease expired, or lease-expiry recovery already moved the job), Grind now kills the handler at once and frees its slot. The attempt sends no acknowledgement. Lease-expiry recovery decides the job: once the lease has expired, the next claim's scan holds it `uncertain` with the cause `LeaseExpired`, or replays it under `ReplayAfterLeaseExpiry`. In 0.2 the handler kept running until it returned or reached its timeout (15 minutes by default), and only then was its acknowledgement rejected as stale.

A lost lease and a crash are therefore reported differently. A crash is acknowledged by the attempt itself, at once, with the cause `HandlerCrashed` and its description. A lost lease is never acknowledged by the attempt, and recovery records the cause `LeaseExpired` with the text `expired attempt requires outcome reconciliation`, as for a node that died.

**Why.** After a lease is lost no write of that attempt can commit, and under `ReplayAfterLeaseExpiry` another node may already run the same job, so the old handler only duplicated work and held a slot.

**What to do.** Nothing in your code. `grind/testing.drain` now counts an attempt that lost its lease as processed, as it counts a replay-safe timeout, instead of failing after the handler returned; read the job's durable state for its outcome. A handler can be stopped in the middle of its work after a lost lease, so give its external effects an idempotency key, as for any abandoned attempt. Grind notices a lost lease at the next renewal, up to a third of the lease after the loss.

## `SubmitError` has `BatchRefused` and `BatchCommitUnknown` variants

**What changed.** `grind.SubmitError` has two new variants. Only `grind.submit_many` returns them.

- `BatchRefused(position: Int, reason: SubmitError)`: the job at `position` in the list, counted from 0, was refused with `reason`, the error `grind.submit` returns for that job, and nothing of the batch was written. `grind.submit_error_kind` classifies it as its `reason`.
- `BatchCommitUnknown(pending: List(PendingSubmission))`: the commit reply was lost, so the batch may or may not have committed. `grind.submit_error_kind` classifies it `Unknown`.

A batch that PostgreSQL rolled back is never reported as unknown. When a concurrent admission of the same job took one of the batch's ids, `submit_many` returns `UniquenessContended`; retrying the same batch then finds that admission.

**What to do.** Add both branches to every exhaustive match on `SubmitError`. Treat `BatchRefused` as a refusal of the job it names. Treat `BatchCommitUnknown` like `CommitUnknown`: pass each pending submission, one per job in list order, to `grind.reconcile_submission`, or retry the same batch when every job has an id.

```gleam
case grind.submit_many(jobs, batch) {
  Ok(admissions) -> handle(admissions)
  Error(grind.BatchRefused(position:, reason:)) -> reject(position, reason)
  Error(grind.BatchCommitUnknown(pending:)) -> reconcile(pending)
  Error(other) -> report(other)
}
```

## Other changes

- A consumer now claims into all its free slots with one statement, instead of one job per statement. A shutdown request that arrives while a claim statement runs is handled after that statement's jobs start, so up to one batch (at most the free slots) can start after the request.
- After Grind's root supervisor is killed or crashes, the next start under the same name waits until every process of the previous runtime has exited, at most the longest queue grace plus the connect timeout and five seconds. A start that waits longer fails with `the previous runtime under this name did not stop in time`. In 0.2 the restart failed with `already_started` until the application's supervisor gave up.
