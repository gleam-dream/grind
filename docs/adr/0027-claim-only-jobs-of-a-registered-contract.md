# Claim only jobs of a registered contract

<a id="adr-0027"></a>

## Decision

- A contract is one value: worker ID, worker version, input and output codec versions, and the error codec version, which may be missing. A job stores the contract that it was admitted under. A node registers one contract for each of its workers.
- A claim takes only due jobs whose whole contract the node registers. A missing error codec version equals only a missing one.
- Every other job stays queued. It keeps its unique key, spends no attempt and can be cancelled as any waiting job.
- Once a minute the settler of a queue reports the due jobs that match no contract of its node, as `[grind, diagnostic, unrunnable_jobs]` with the work `Unclaimed`. It looks at the first 1,000 due jobs of the queue.
- No claim writes `contract_mismatch` any more. The state stays readable for the rows that have it. There is no migration.

## Rationale

- What a job needs is on its row, and what a node can run is fixed when it starts. So the node can tell before it claims.
- That no node can run a job is not knowable by one node. In a rolling deploy, old and new nodes work side by side. A node of the old version used to end the jobs of the new one, which could have run them.
- Grind already left a job alone when only its worker version was unknown. A codec version is the same kind of fact.
- The old order claimed first and compared afterwards, so it needed a second write to end the job, and an event for when that write failed. Both are gone.

## Trade-offs

- A job that no node can run waits for ever, and a caller that waits for its result waits too. Before a codec version is removed from the code, its jobs have to finish or be cancelled.
- Each claim passes over such jobs. On PostgreSQL 17, the search for the next ten jobs takes about 0.02 ms when none is in front, 1.5 ms with 10,000 in front, 17 ms with 100,000 and 260 ms with 1,000,000. A node that registers twenty contracts needs 3, 32 and 400 ms. An unknown worker version already had this kind of cost.
- PostgreSQL must not estimate how many jobs match. It multiplies the shares of the five columns, although one version usually implies the others, so it expected almost no job, dropped the ordered index and sorted the whole backlog. The search then took 30 to 40 ms with 100,000 due jobs and 400 to 500 ms with 1,000,000. The comparison stands inside a `CASE`, which PostgreSQL does not look into. With `=` and `IS NULL` in place of `IS NOT DISTINCT FROM`, one worker is fast, but twenty workers that each have their own versions are not.
- The event is normal during a deploy. Two services that register different workers on one queue report each other's jobs at all times.
- The event does not find every such job. Jobs behind 1,000 other due jobs are not named, and a queue without a consumer has no settler and reports nothing.
- A waiting job keeps its unique key, so a new submission with the same key gets the waiting job and nothing runs. The caller cancels it with the handle in that answer. A job whose handle is lost is cancelled through `grind.bind` with a stand-in worker of the same contract.

## Alternatives

- **End the job in the claim's own statement.** Rejected: it removes the second write, but one node still ends another node's job.
- **Compare with `=`.** Rejected: a worker without an error codec stores `NULL`, which equals nothing, so it would never get a job.

## Evidence

- `test/grind/queue/contract_test.gleam`: a node of the old codec version leaves the job of the new one, which then runs it; each part of the contract counts, also a missing error codec on one side; and the event names the first waiting job with its contract while the queue goes on with the others.
- `test/grind/queue/claim_plan_test.gleam`: a claim of ten jobs from 20,000 reads a bounded number of blocks, for a worker with and without an error codec and for twenty workers with their own versions.
