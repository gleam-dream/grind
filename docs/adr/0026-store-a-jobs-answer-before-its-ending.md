# Store a job's answer before its ending

<a id="adr-0026"></a>

## Decision

- A job ends without success in two steps. One statement stores the **answer**: the cause, the error and the bare reason. One statement, `finish`, ends the job with the stored answer. Both live in `src/grind/internal/answer.gleam`, and every way to end a job without success goes through them, except `contract_mismatch` at a claim.
- A stored answer is a row in state `executing` without an owner. No other row has that form, because a claim always writes an owner. The answer is due because it is stored: `settle_at` only postpones the next try.
- For a worker without an ending, both statements run in one transaction. For a worker with one (`worker.with_ending`), the attempt or the settlement commits the answer first. The function and `finish` then run in one transaction.
- The attempt that stored the answer runs the first try for its own job and then frees its slot. The settler of the queue runs what is left over: the answer of a settlement, a refused try, or the job of a node that died. Both use the same take and the same try, and the answer is due from its commit on, so nothing has to be handed over.
- A try that refuses, crashes or hangs commits nothing and is repeated after one lease, doubling up to the larger of one hour and one lease. Neither the handler nor the settlement runs for it.
- The rule of [ADR-0024](0024-keep-a-completed-attempts-result-over-a-pending-cancellation.md) is written once, in the store statement. A cancellation after that changes nothing and returns `CancellationRequested`.
- Only `answer.read` makes a stored answer from a row. It fails for a cause it does not know and for columns no answer has, so an answer of a newer Grind waits for a node that can read it.
- `ended.Cause` carries its data: the typed error, the snooze count, the reason, or who cancelled. The error is read back from storage. A worker with an ending decodes each error it encodes before storing it, and one that does not read back is a refused result.
- A settlement's `ConfirmFailure` stores its answer in its own commit and runs the ending as an attempt's failure does. The ending gets `SettledAsFailed`, with whether a cancellation was pending.
- Several endings of one worker compose, in order, in one transaction.
- Both takes, for an ending and for a settlement, compare the job's whole contract: worker, version and codec versions.
- A try waits for the job's row within the storage deadline. This replaces "without waiting" in [ADR-0021](0021-declare-the-settlement-of-abandoned-jobs-on-the-worker.md).
- Three guards on the server end what Grind has given up, each for its own failure:
  - The **connection check** (`client_connection_check_interval`) is for a connection that Grind closed, by killing a try or giving up a statement. It is on every session of the pool.
  - The **keepalives** (`tcp_keepalives_*` and `tcp_user_timeout`) are for a host that vanished and closed nothing. They are on every session too. `grind.new` lists the values.
  - The **transaction limit** (`transaction_timeout`) is for a try on a server that sees neither. Every transaction of a try ends one second after the try is killed, also a second one that records a declined decision. A stricter limit of the host stays.
- A start refuses a session where the connection check is off or the schema is not Grind's, before it migrates or runs anything. It looks at one session of the shared pool and one opened as for renewing leases. It accepts every interval but 0, because another value is the owner's choice. It checks a connection of its own for the renewals: a consumer's pool opens later, and its restart must not depend on the database.
- No guard proves a rollback. A statement that ends before the server notices still commits, so the outcome of a claim, a take or an acknowledgement that Grind gave up stays unknown until it is read back. A try that was killed before Grind let it send `COMMIT` failed, and one that was killed later is unknown.
- Grind requires PostgreSQL 17 or later, for the transaction limit, and checks it at start. Its connection parameters replace the application's own values of the same name.
- No ending runs when a person ends the job, by cancelling one that waits or through `grind/admin`. `admin.end_answered_in` ends a job with its stored answer in the operator's transaction, when no node can run its ending.
- `acknowledged` and `resolved` say `Executing` while the answer waits, also when a receipt proves it. `[grind, job, ended]` says that the job is over. `[grind, diagnostic, unrunnable_jobs]` reports answers that a node cannot end, and jobs due for a settlement that the node registers only under other codec versions.
- There is no migration and no schema change.
- This replaces [ADR-0025](0025-write-with-a-jobs-ending-in-its-acknowledgement.md), except for the conditions the function runs under: `READ COMMITTED` pinned by the first statement, the application's `search_path`, the check that the transaction is still Grind's, the storage deadline, and the job's row locked before the application's.

## Rationale

- A handler's answer is known once. ADR-0025 committed it together with the application's rows, so a refused row threw the answer away, and after one to two leases the work ran again. With replays allowed, a row that is always refused ran the handler once per replay. A stored answer cannot be lost that way.
- `executing` already means "not over" to every reader. A state of its own would break each caller that matches on the states, and need a migration.
- One statement that stores and one that ends leave no second place that could apply the cancellation rule or name a final state differently.
- The attempt is there when its answer is stored, holds a slot and has nothing else to do. With the settler alone, one process per node ran every ending: 2,000 discarded jobs with concurrency 10 took 11 seconds on one node, and one function that hung delayed the endings and settlements of the whole queue. In the attempt the same 2,000 took about 2 seconds, against 1.5 with ADR-0025, where the write was part of the acknowledgement.
- The take and the try share one connection. With two checkouts, a pool without a free connection could stop between them, and the job waited a lease although nobody refused it: with a deadline of 1.5 seconds, 10 slots and 6 connections, 7 to 14 of 50 endings that take a second were still waiting after 22 seconds. Now all 50 end in 9.
- A take that read the queue just before another node's take locks that row for a moment and then leaves it. A try that skipped the locked row gave up without an event, and the job waited for a whole lease although nobody refused it. With three nodes that happened to 61 and 91 of 2,000 jobs.
- Killing a try ends only the client. With a deadline of 1.5 seconds and a statement of 8, the job's row stayed locked for 8 seconds, and a `COMMIT` with a deferred trigger of 30 seconds ended the job 27 seconds after its try. A claim that nobody waited for committed too, and left the job `executing` with nobody running it. With the check the row was free after 2.6 seconds, and nothing of it committed. The check alone is enough while the server can see the connection, so it also covers the statements outside a try.
- A host that vanished closes nothing, so the check sees a connection. With the network cut and statements of 45 seconds, an acknowledgement and a claim kept their rows for 45 seconds, and the claim committed for a node that was gone. With the keepalives the rows were free after 11 seconds and nothing committed. `tcp_user_timeout` is for a server that is sending a result: `transaction_timeout` does not end that, and a try stuck there held its row for 48 seconds, against 11.
- `transaction_timeout` replaces a `statement_timeout` and a `lock_timeout` for a try: it counts the whole transaction, so a function cannot pass it with many short statements, and it covers the deferred triggers of `COMMIT`. PostgreSQL switches it off before it writes the commit. Nothing limits a wait for the disk or for a synchronous standby after that. The commit is then on the server's own disk or on its way there, so an unknown commit is the true report. A function can only switch it off, not extend it. PostgreSQL ignores a new value while an old one counts, so a longer limit of the host is switched off first.
- The limit does not come before the kill. The server then closes the connection, and without TLS pgo 0.20 crashes the process of a connection closed that way. Its supervisor allows five crashes in ten seconds. Eight tries that ended so restarted every connection of the pool: a transaction of the application was lost, and 8 of the next 20 queries failed. With the kill first there was no crash.
- `idle_in_transaction_session_timeout` stays on the pool. The other transactions of Grind, such as an admission or an acknowledgement, have no transaction limit. A client that lives and stops in the middle of one would leave its locks in place, and so would a vanished host behind a pooler that ignores the keepalives.
- The function's own process has no link to its caller. The function may start linked processes, and a crash of one must end that try and not the settler, which serves the other jobs of the queue.

## Trade-offs

- A failure of a worker without an ending costs one more statement in its transaction. In three rounds of 10,000 jobs the difference was smaller than the noise.
- The rows of an ending commit shortly after the answer, not with it. Until then the job is `executing`, which is true.
- A slot is taken until the first try of the ending is over. A function that hangs holds it, and one connection, for the storage deadline and one second. A wait for a free connection adds at most one deadline.
- A pooler that ignores the connection parameters removes the check and the keepalives. A statement outside a try then has no guard, and neither has a try whose function switched the limit off, which its documentation forbids. A start notices the missing check, but not missing keepalives, older sessions of the pooler, or transaction mode. Through PgBouncer 1.25.2 in session mode the guards held with the settings on the role and on the pooler's own connections, which the README gives. With the parameters only ignored, a killed try kept its row. Transaction mode does not work, because Grind sets its schema for a session.
- A network outage from about 7 seconds can cost the pool its connections, and the statements and transactions that run on them, also the application's. With a statement running, outages up to 6.6 seconds did no harm, and one of 7.6 seconds ended the session. The application sees no error at once. pog gives up at its own limit, 5 seconds by default for a query and always for a whole transaction, and reports `QueryTimeout`. A statement or a `COMMIT` that finished during the outage may have committed.
- A lease can be shorter than the 11 seconds, because its minimum is four storage deadlines. A vanished host can then still hold a job's row when the lease ends. The job is then recovered when PostgreSQL ends that session, not when the lease ends, because two nodes cannot hold the row at once. The worker's abandonment policy then decides: `ReplayAfterLeaseExpiry` runs the handler again, also when the first run had finished and only its acknowledgement was lost. `HoldUncertain`, the default, holds the job uncertain. The default lease is 30 seconds.
- A server whose system lacks one of the TCP options logs a line for each connection and goes on without it. A Unix socket ignores them.
- The answers of settlements and refused tries still run one at a time per queue and node.
- An ending that always refuses keeps its job `executing` until the function is fixed or an operator ends the job. There is no limit after which the job turns `uncertain`: that would ask an operator for a decision that already exists.
- A node that registers the worker without the ending ends the jobs it runs or settles without the application's rows. Grind does not check this. `worker.with_ending` documents the choice when adding an ending.
- A function that sends `COMMIT` keeps the writes before it while the job does not end, and the next try writes them again. The function's documentation forbids it.
- Every consumer that polls on its own runs a settler, for the report on jobs nobody settles or ends.
- While the whole database is down nothing can be stored. The attempt keeps its answer in memory and repeats the acknowledgement, as before.

## Alternatives

- **Run the ending for every way a job ends.** Rejected for now: a caller that cancels, a submit-only node and an operator do not know whether the worker has an ending, so that fact would have to be stored. A flag on the job set at its claim closes none of the paths fully, needs a schema version, and would make a cancelled job wait for a node with its unique key taken.
- **The settler as the only one that runs endings.** Built first and rejected: its slot was free one step sooner, but a burst ran in one process and one hanging function held up the queue.
- **A `CHECK` constraint on a stored answer.** Not adopted: it needs the same migration, and would make each new cause one.
- **Read the cause back into `cancelled` when it is unknown.** Rejected: it would end a job with an answer nobody gave.
- **Causes without data and accessors beside them,** as in ADR-0025. Rejected: which accessor holds something depended on the cause, a rule every caller had to remember. A new cause breaks a match either way.

## Evidence

- `test/grind/ending/stored_answer_test.gleam` drives a running queue: for each failing cause a refused row leaves the answer waiting, a later try ends the job with its row, and the handler ran once. It also covers a settlement's answer, an unknown cause, a node without the ending, a lost reply, a later cancellation and the operator's command. All 19 tests failed before this decision was built.
- `test/grind/ending/ending_test.gleam` runs one try at a time: each cause with its data, each failure of the function, and lost commit replies.
- `test/grind/ending/settler_test.gleam` covers composed endings, the events, the report, `admin.settle_due` and `testing.drain`. It checks that a job ends with the same row whether its answer waited or not. It runs slow tries with each of the two guards switched off, and a slow claim and a slow take.
