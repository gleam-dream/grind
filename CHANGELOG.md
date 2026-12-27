# Changelog

## Unreleased

### Breaking

- Grind requires PostgreSQL 17 or later. On an older server `grind.start` returns `Unavailable` with a text that names both versions. Upgrade the server before you deploy this version.
- Grind adds `client_connection_check_interval`, `tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count` and `tcp_user_timeout` to the connection parameters of its pool. A server on a system that does not support the first, such as Windows, refuses the connection. A pooler can refuse each one that it does not know, and a pooler that only ignores them removes the guard for claims and takes, so Grind does not start. The README has the setup that works with PgBouncer in session mode. Transaction mode does not work. `grind.describe_start_error` says so when no connection could be made.
- `grind.start` and `grind.supervised` refuse a session where `client_connection_check_interval` is 0 or the schema is not the one of `grind.with_schema`. A pooler that drops connection parameters can cause both, and a role without `USAGE` on the schema causes the second. The error is the existing `Unavailable`, and `grind.describe_start_error` names what is wrong. A node with consumers opens one more connection for a moment when it starts.
- A network outage from about 7 seconds can now cost the pool its connections, and the statements and transactions that run on them, the application's own included. The application sees no error at once. pog gives up at its own limit, 5 seconds by default for a query and always for a whole transaction, and reports `QueryTimeout`. A statement or a `COMMIT` that finished during the outage may have committed.
- The connection parameters that Grind sets replace your own values of the same name. Your value used to win, for example an `idle_in_transaction_session_timeout` in the `pog.Config` that you give to `grind.new`.
- `grind.start` and `grind.supervised` refuse a `pog.Config` whose connection parameters set `default_transaction_isolation` to another level than `read committed`, or whose `options` parameter contains that name at all, whatever the value and also inside another value. Your value used to win, and Grind needs `read committed`. The error is the existing `StartFailed`, and its text says which of the two it is. Ask for the level at the start of each transaction that needs it, or use a separate pool. A default of the role or the database is still replaced and not refused.
- A handler that traps exits is now killed, without a message, once its queue's shutdown grace expires or its queue's process crashes. It used to receive the shutdown signal as a message and keep running, so lease recovery could start a second attempt beside it. Cleanup that must happen has to finish within the grace or live in another process. Handlers that do not trap exits end as before.
- Read errors name codec and worker versions by what they are. `registered` is what your worker declares, `stored` is what the job holds. Do not search and replace `expected` and `actual`: in 0.4 `grind.ReadError` and the event `contract_mismatch_recorded` used them for opposite sides. `grind.QueueMismatch` keeps its fields.

  | In                     | Before             | Now                  |
  | ---------------------- | ------------------ | -------------------- |
  | `grind.WorkerMismatch` | `expected_id`      | `registered_id`      |
  | `grind.WorkerMismatch` | `expected_version` | `registered_version` |
  | `grind.WorkerMismatch` | `actual_id`        | `stored_id`          |
  | `grind.WorkerMismatch` | `actual_version`   | `stored_version`     |

  The compiler finds every Gleam use of an old label. A pattern without labels, such as `WorkerMismatch(a, b, c, d)`, still means the same, because the order is unchanged.

- `grind.CodecMismatch` holds one value, `job.CodecMismatch`, which replaces `job.CodecKind`. It says which codec differs, and both versions of an error codec are an `Option`: a job or worker without an error codec used to show the version `"none"`, which a codec can also be called.

  ```gleam
  // Before
  Error(grind.CodecMismatch(job.OutputCodec, expected, actual)) -> ..
  // After
  Error(grind.CodecMismatch(job.OutputCodecMismatch(registered:, stored:))) -> ..
  ```

  `grind.describe_read_error` now says `missing` where it said `none`. A match on `grind.CodecMismatch(..)` still compiles.

- A server takes only jobs whose worker, version **and codec versions** it registers. It used to take a job with other codec versions and end it as `contract_mismatch`, although another server could have run it, for example during a rolling deploy. Such a job now stays queued, spends no attempt and keeps its unique key. See ADR-0027.
  - Let the jobs of an old codec version finish before you remove it from your code. To give one up, cancel it with the handle of its submission. Without the handle, get one from `grind.bind` with the job's id from `admin.list` and a stand-in worker that has the job's worker ID, version and codec versions. `telemetry.unrunnable_jobs` carries these, and the README has the code.
  - **A unique job can stop without an error.** The waiting job keeps its unique key. After a change of the output or error codec, a new submission with the same `unique.full_input` key gets `Existing` with the waiting job, and nothing runs until the period of the policy ends. With `unique.while_retained` it never ends. With a `unique.selected` key this also happens after a change of the input codec. The old job used to end and free its key. Cancel it with `grind.cancel` and the handle in `Existing`, then submit again.
  - A caller that waits for the result of such a job now keeps waiting. It used to get `Failed(ContractMismatch, ..)`.
  - `job.ContractMismatch` and `grind.ContractMismatch` stay, for the jobs that already ended so. During the deploy of 0.5.0 itself, servers on 0.4 still end jobs that way. So do not change a codec in the deploy that brings 0.5.0: a server on 0.4 can take a job of the new codec and end it. Change the codec in a later deploy, when no server runs 0.4 any more.
- `telemetry.contract_mismatch_recorded` and `telemetry.ContractMismatchMetadata` are removed, because nothing records a mismatch any more. Delete their handlers, or move an alert to `telemetry.unrunnable_jobs` with the work `Unclaimed`. A handler outside Gleam that is attached to `[grind, job, contract_mismatch_recorded]` just gets no more events.

- `grind.StopOutcome` has a new case, `StoppedUnconfirmed(active_attempts:)`: the runtime stopped, but a queue did not say what it was running. At least that many attempts were still running. Add it to a full match. `Error(StopTimedOut)` now means one thing: a process may still be running, so a new runtime under the same name may be refused. After `StoppedUnconfirmed` a deploy script can go on.

### Added

- `worker.json_codec` builds a codec from an encoder and a function that reads the stored JSON text. Use it with a library that reads JSON text itself, such as json_blueprint, whose next major version no longer makes a `gleam/dynamic/decode` decoder. `worker.codec` is unchanged. PostgreSQL can return the text with another member order and more spaces than it was written with, so give a reader with its own size limit more room than the payload limit.
- `worker.with_ending` gives a worker a function that Grind runs in the transaction that ends a job without success, so the application's own rows commit with the end of the job or not at all. It covers a discard, a cancellation of a job that ran, a last or declined attempt, the snooze limit, a refused result and a settlement's `ConfirmFailure`. Grind stores the answer first, and then runs the function: the first time in the attempt's slot, and for a later try or a settled job in the queue's settler. A function that refuses is tried again; the handler and the settlement are not. The function reads the job and the typed cause through the new module `grind/ended`. It may run more than once and must write only on its transaction. It needs an error codec: `grind.with_worker` panics without one. Six rarer paths end a job without it, such as the cancellation of a job that waits; the documentation of `worker.with_ending` lists them, and two ways to add an ending to a worker that is already live. Workers without it end their jobs as before, and there is no migration. See ADR-0026.
- `admin.end_answered_in` ends a job whose ending function no node can run any more, with its stored answer, in your own transaction.
- `testing.ended` builds the value an ending function receives, for a test. `testing.drain` runs the endings of the jobs it runs, and `admin.settle_due` runs due endings after due settlements.
- `telemetry.ended` is a new lifecycle event, `[grind, job, ended]`. For a worker with an ending it says that the job is over; the `acknowledged` and `resolved` events of such a job say `Executing`. A count of failures for such a worker reads this event. It carries the final state and the `failure_cause` that `acknowledged` has for other workers.
- `telemetry.ending_failed` is a new diagnostic event, `[grind, diagnostic, ending_failed]`, with the job, the attempt, the try and the kind of failure of an ending function.
- `telemetry.unrunnable_jobs` is a new diagnostic event, `[grind, diagnostic, unrunnable_jobs]`. Every runtime sends it when it starts and then once a minute, one event for each queue and contract with due jobs that this runtime cannot handle: `Unclaimed` for jobs that no consumer of the runtime accepts, `Unended` for answers it cannot end, `Unsettled` for settlements that it has only under other codec versions. It covers all queues and the whole backlog, and gives the number of jobs and the age of the oldest. Other servers may handle these jobs, so alert on the age. A report names at most 100 contracts for each kind of work, and `contracts` says how many there are.

### Changed

- The description of a job that snoozed too often reads "snooze limit reached after 7 snoozes: ...". It used to name the worker's limit, which a deploy may have changed since. Review anything that searches for "snooze limit of".
- A stored value that its codec cannot read is described with the same words everywhere, such as "expected Int, found String at amount". A job's description, a settlement, an ending and `grind/testing` used to show the Gleam error value.
- Every consumer that polls on its own runs a settler process, also when no worker declares a settlement or an ending.
- Every runtime, also one without consumers, runs three queries a minute for `telemetry.unrunnable_jobs`. They read all due jobs of the schema: about 20 ms with 100,000 of them and 140 ms with 1,000,000, on a local PostgreSQL 17.

### Fixed

- A result that arrives after another node has decided its job no longer blocks a slot. The acknowledgement was repeated without limit when the job had no lease any more, for example after a settlement, an operator's resolution or a replay that was not claimed yet. It is now reported once as rejected and the slot takes the next job.
- A declared settlement works when the session's default isolation is not `READ COMMITTED`, for example behind a pooler that drops Grind's startup parameters. A try whose function returned a decision used to fail with `SettlementTransactionEnded`, so the job stayed uncertain, and `grind.submit_in` refused the transaction inside the function. `SettlementTransactionEnded` now means only that the function ended or replaced its transaction; if a check of Grind's own fails after the function, the event says `SettlementStorageFailed`. Review alerts that read these names.
- A settlement is run only by a node that registers the job's codec versions, besides its worker and version. After a codec change, a node used to try for ever a job whose input it could not read. Such a job now waits for a node that can, or for an operator, and `telemetry.unrunnable_jobs` reports it.
- The settler finds the next job to settle at once, also in a long queue, when the jobs in front are its own. PostgreSQL sorted all due settlements for each single job, which took about 47 ms with 100,000 of them. Jobs of other contracts in front still cost time, and more with each contract that the server registers: ADR-0027 has the figures.
- With several nodes, a settlement could wait a whole lease although nobody refused it. Another node's search for due jobs can hold the job's row for a moment, and the try then gave up. It now waits for the row, within the storage deadline.
- PostgreSQL ends a statement that Grind no longer waits for soon after its connection is closed. One that finishes first still commits, so its outcome stays unknown until it is read back. Grind gave up after its deadline, but PostgreSQL went on: a slow statement of a settlement or an ending function kept the job locked for every node until it was done, a slow claim could still commit and leave the job `executing` for a whole lease with nobody running it, and a slow `COMMIT` could end the job long after its try. This holds for every statement on the runtime's pool, the application's own included, once its connection is closed.
- PostgreSQL also ends the transaction of a settlement or an ending function by itself, three seconds after Grind kills the try, for a server that cannot see that the connection is gone. The limit covers the deferred triggers of `COMMIT`, but not the write of the commit itself: nothing limits a wait for the disk or for a synchronous standby. A stricter `transaction_timeout` of your session stays and ends the try first.
- When the host of a node vanishes, PostgreSQL ends its sessions after about 11 seconds. A claim or an acknowledgement that ran at that moment kept its locks for as long as the statement took, and a claim then committed for a node that was gone.
- A decision that must be declined is recorded also when the settlement function sent `COMMIT` and changed the session's `search_path`, which its documentation forbids. The job was tried again after every lease instead.
- A settlement that finds no free connection stays due. It used to count as a try, wait a whole lease and report `SettlementCommitUnknown`, although nothing had been sent. A settlement function whose process died is reported as `SettlementFunctionCrashed` and no longer as `SettlementFunctionTimedOut`.
- A settlement function whose linked process crashes no longer stops the queue's settler. Several such crashes in a few seconds stopped it for good, and no job of the queue was settled until the consumer restarted.
- `grind.stop` waits one shutdown grace for a job that outlives it, then returns `StoppedWithActiveWork`. It used to wait a second grace, and with the default grace it returned `StopTimedOut` after 21 seconds.
- `grind.stop` no longer returns `StoppedCleanly` while a job is still running, when a queue cannot report because its process is blocked or absent. Such a queue used to count as having no running jobs. The result is now `StoppedUnconfirmed`, or `StopTimedOut` when the process stays blocked and the runtime does not stop in time.
- `grind.stop` counts the running jobs of every queue when queues have different graces. It could miss a queue with a long grace when one with a short grace answered first.

## 0.4.0

### Breaking

- A running job whose cancellation is pending keeps its handler's result when the handler returns `Succeeded`: the job commits `succeeded` with its output instead of `cancelled` with no output, and a later `cancel` returns `AlreadyFinished(Succeeded)`. A result Grind refuses (`Failed` with `RuntimeFailure`) likewise commits as a runtime failure instead of `cancelled`. A handler that fails, snoozes, discards or stops still ends `Cancelled`, with no retry. Cancellation cannot undo a performed effect, and reporting one as cancelled discarded its output and said the work was not done. See ADR-0024.

## 0.3.1

### Changed

- Grind accepts `sinal >= 0.2.0 and < 0.4.0`, so an application can use it beside Sinal 0.3.

### Fixed

- The documentation of `worker.with_settlement` names a handler crash under `HoldUncertain` as a cause of abandonment, states that the wait between tries doubles up to the larger of one hour and one lease, and says that a lost commit reply leaves the outcome unknown.

## 0.3.0

This release breaks the public API and adds schema version 15. Read the [migration guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md) before upgrading from 0.2.

### Breaking

- Schema version 15 builds `grind_jobs_settle_due_idx` with `CREATE INDEX CONCURRENTLY`, outside a transaction; never wrap Grind migrations in one transaction. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#schema-version-15-builds-an-index-concurrently).
- Grind depends on `sinal >= 0.2.0 and < 0.3.0`. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#grind-depends-on-sinal-02).
- `abandoned.Cause` has a new variant, `HandlerCrashed`, and a crashed handler's job is held uncertain at once under `HoldUncertain`. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#a-handler-crash-has-its-own-cause).
- `grind.SubmitError` has two new variants, `BatchRefused(position, reason)` and `BatchCommitUnknown(pending)`, both returned only by `submit_many`. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#submiterror-has-batchrefused-and-batchcommitunknown-variants).

### Added

- `grind.submit_many` admits a list of jobs in one transaction, all or nothing, with admissions in list order. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#submiterror-has-batchrefused-and-batchcommitunknown-variants).

### Changed

- A lease renewal that finds the lease lost stops the running handler without an acknowledgement; lease-expiry recovery records the job as `LeaseExpired`. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#a-lost-lease-stops-the-handler).
- A consumer claims into all its free slots with one statement, starts the batch's runnable attempts first, and then parks rows whose codec contract no longer matches in one statement guarded by the claim, not by the lease. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#other-changes).
- A restart under the same runtime name waits until the previous runtime's processes have exited. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#other-changes).
- A crash description is at most 500 characters and 2000 bytes, prefix included, and holds the message the developer wrote for `panic`, `let assert`, `assert` or `todo`. See [the guide](https://github.com/gleam-dream/grind/blob/main/docs/MIGRATION.md#a-handler-crash-has-its-own-cause).

## 0.2.2

### Fixed

- Public calls no longer copy every registered worker into the calling process. `submit`, `submit_in`, `reconcile_submission`, the reads, `await`, `cancel`, `migrate`, the `admin` functions and `stop` each fetched the whole runtime record, which holds every queue's registry, from the runtime's process. BEAM copies a reply into its receiver, so each call copied every worker definition and everything it captures. They now receive only the database handle, or for `stop` the root supervisor and the queues' coordinator names and graces. `testing.drain` fetches its queue's workers in the process that runs the jobs, and `admin.settle_due` receives only its queue's settlements. The public API is unchanged.
