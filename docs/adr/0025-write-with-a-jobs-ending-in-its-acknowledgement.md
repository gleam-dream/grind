# Write with a job's ending in its acknowledgement

<a id="adr-0025"></a>

## Decision

- A worker may declare an ending with `worker.with_ending`: a function of an open transaction and the ending job that writes the application's rows, or returns an error to refuse. The ending job is an opaque `grind/ended` value read through accessors, among them the handler's own reason beside the description the job stores; `testing.ended` builds one for a test.
- Grind calls it when an attempt's acknowledgement ends the job without success: `discarded`, `cancelled`, `business_failed` and `runtime_failed`. It does not call it for a success, a retry, a snooze or an uncertain result, for an input the worker cannot decode, or where no attempt acknowledges the ending: a cancellation of a job that is not running, a settlement and an operator's resolution.
- The function runs in the acknowledgement transaction, between the job's fenced update and the insert of the receipt. The update's returned state decides whether it runs and what it is told, so a pending cancellation that replaced the handler's result is seen as `Cancelled`.
- The function runs under the conditions of a settlement: a managed checkout of the main pool, `READ COMMITTED`, the application's `search_path`, and a process linked to the attempt and bounded by the storage deadline plus one second. The transaction pins its isolation with its first statement, because a pooler can drop the startup parameter that pins the session. Grind then checks that the transaction is still the one it opened and scopes it to its own schema again. A declared settlement makes the same checks.
- A refusal, a crash, a hang, a replaced transaction and a storage error after the function started roll the transaction back with an error of their own. The attempt repeats the same acknowledgement on its usual schedule and never runs the handler for it. Each failure is reported as `[grind, diagnostic, ending_failed]` with its kind and without the function's reason.
- An acknowledgement that cannot call the function sends the statements it sent before and starts no process.
- The handler's process returns the function with its own input and error bound. The attempt decodes neither.
- There is no migration and no schema change.

## Rationale

- A handler that wrote "set aside" in its own transaction and then returned `Discarded` could crash between the two, and the job ran again for a row already set aside. Some endings are decided after the handler returned: the last attempt, a declined retry, the snooze limit, a cancellation that wins and a refused output. The handler cannot write for those.
- The fenced update comes first, so an attempt that lost its lease changes no row and never calls the function. It also fixes the lock order: the job's row, then the application's.
- The receipt comes last, so it exists only if the function's writes committed. A retry after a lost commit reply finds the receipt first and does not call the function again.
- An acknowledgement refused with a data exception is replaced once by a runtime failure, because the exception normally names the handler's output. A data exception of the function's own SQL says nothing about the output, so every error after the function starts has its own variant and never reaches that rule.
- The attempt process answers its supervisor and holds the result, so a function that hangs must not hold it. A linked process ends with the attempt: a shutdown or a queue crash leaves both writes or neither.
- The stored description mixes in Grind's words at the snooze limit and for a refused result, and a pending cancellation replaces it. An application that records why a job ended needs the handler's text, so it is passed separately.
- An error can encode to JSON that its codec does not decode. Read back from the stored text, it would have to look absent, or refuse the ending until the attempt is lost. The handler's own value is passed, so such a job ends as it does without an ending function, and the case cannot arise.

## Trade-offs

- The function may run more than once for one ending, and only its writes on the transaction are safe to repeat.
- A refusal that lasts one to two leases loses the attempt. The job is then abandoned: replay runs the handler again, and `HoldUncertain` holds it `uncertain` although its result was known. Keeping the result longer would need the ending to be stored before it is applied, which is a new job state and a migration.
- A function that sends `COMMIT` commits the ending with the writes before it and without a receipt. Grind detects it and reports a failure, but cannot undo it. The function's documentation forbids it.
- The function, with what it captures and the handler's input, is copied from the handler's process to the attempt when the handler returns.

## Alternatives

- **Call it for a success as well.** Not adopted: a handler that succeeded can write its rows itself and be safe to repeat, and no user of Grind has asked for it. It can be added later.
- **Let the handler return its writes with its response.** Rejected: it covers only the endings the handler decides, not the ones decided after it returned.
- **A borrowed transaction the handler acknowledges in.** Rejected: a handler could then commit its ending and still return, time out or crash, and each of those would need a rule for which one counts.
- **An event after the commit.** Rejected: an event can be lost, which is the double write again.
- **The stored state beside an optional cause.** Rejected: the cause exists for one state only, a rule every caller would have to remember. One closed cause names each way a job can end, as `grind/abandoned` does.
- **A cause whose variants carry the reason.** Rejected: a variant that gains a field, or a new variant, breaks every caller that matches on it. Accessors on the opaque type can be added freely.

## Evidence

- `test/grind/ending/ending_test.gleam` drives the acknowledgement: each ending commits with its write; a refusal, a crash, a hang and a replaced transaction change nothing and then commit; a lost commit reply applies the write once; a data exception keeps the job's result; a stale attempt never calls the function; and a worker without an ending sends the same five statements and starts no process.
- `test/grind/ending/consumer_test.gleam` drives a queue: a refused ending does not run the handler again, a lasting refusal is replayed and then held `uncertain`, a job submitted from an ending commits once with it, and a shutdown or a queue crash during the function leaves both writes or neither.
- `test/grind/queue/copy_cost_test.gleam` bounds what the attempt keeps while the handler runs and what the handler's process hands back.
