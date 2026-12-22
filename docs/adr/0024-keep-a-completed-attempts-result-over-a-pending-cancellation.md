# Keep a completed attempt's result over a pending cancellation

<a id="adr-0024"></a>

## Decision

- When a cancellation is pending and the handler's acknowledgement wins with a live fence, an attempt that ran to its end keeps its result. A returned success commits `succeeded` with its output. A returned result Grind refuses, such as an output or error its codec cannot encode or a payload PostgreSQL rejects, commits `runtime_failed` with its description. The pending intent is cleared, so a later `cancel` returns `AlreadyFinished` with that state and the job's outcome is the committed result.
- Every other non-uncertain result keeps cancellation precedence and commits `cancelled` with the reason `cancelled by caller`: a retryable failure, a snooze, a terminal business failure, a discard, and the handler's own cancellation. A retryable failure or a snooze schedules no further attempt.
- An explicit Uncertain response and a held abandonment keep the rule of ADR-0012: the evidence and the cancellation intent are retained.
- This replaces the rule that cancellation intent committed first wins every non-uncertain acknowledgement, which ADR-0012 left unchanged. No public type, schema version or migration changes; `CancellationRequested`'s documentation states the new rule.

## Rationale

- Cancellation is cooperative intent. It cannot undo an effect the handler already performed. A handler that returns its output has done the work; committing `cancelled` discarded that output and told the caller the work did not complete, so a caller that requested cancellation could not learn that the effect happened, and a runtime that maps Grind outcomes to done, failed or uncertain recorded a performed effect as not done.
- A refused result follows a handler that ran to its end and may have performed its effect. `runtime_failed` records a defect an operator has to see; hiding it as `cancelled` loses the diagnosis.
- A retry, snooze, business failure or discard reports that the work did not complete as a success. Ending it `cancelled` honours the request without misreporting a performed effect, and a retry or snooze under a pending cancellation would start work the caller asked to stop.
- Today's API already expresses the result: `cancel` answered `CancellationRequested` when the request was recorded, and the committed outcome, read through the read functions or a repeated `cancel`, shows whether cancellation took effect.

## Alternatives

- **Keep cancellation precedence for every non-uncertain result.** Rejected: it misreports performed work and loses its output.
- **Commit `uncertain` for a success under pending cancellation.** Rejected: the effect is known, not unknown; an operator would have to confirm what the handler already reported.
- **Let a business failure win as well.** Not adopted: it reports that the work failed, not that an effect completed, and `cancelled` already tells the caller the work did not complete. The result-carrying states are the ones whose loss misreports work.
- **A new outcome or cancel result naming a lost cancellation.** Not adopted: the committed outcome already answers whether cancellation took effect, and a new variant would break callers for no information they lack.
- **Treat a runtime failure on input the handler never received as cancelled.** Not adopted: one rule per committed state is simpler, and an undecodable input is a contract defect an operator must see whichever request is pending.

## Evidence

- Before this decision `src/grind/internal/attempt/acknowledgement.gleam` wrote `state = 'cancelled'`, `output = NULL` and `failure_description = 'cancelled by caller'` for a `succeeded` or `runtime_failed` proposal whenever `cancel_requested_at` was set. Tests of a success and of a refused output failed against that code with `Ok(Cancelled)` in place of `Ok(Succeeded)` and `Ok(RuntimeFailed)`, and passed after it; a test of a retryable failure passed before and after. `test/grind/facade/cancellation_test.gleam` now covers all three, and `postgres_cancel_running_worker_success_wins_on_ack_test` in `test/grind/queue/cancellation_test.gleam` covers the acknowledgement receipt.
