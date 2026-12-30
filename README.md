[![NPM Package](https://img.shields.io/npm/v/qdone.svg)](https://www.npmjs.com/package/qdone)
[![Build](https://github.com/suredone/qdone/actions/workflows/build.yaml/badge.svg)](https://github.com/suredone/qdone/actions/workflows/build.yaml)
[![Standard - JavaScript Style Guide](https://img.shields.io/badge/code_style-standard-brightgreen.svg)](https://standardjs.com)

# qdone

Command line job queue for SQS

## Features

  - Enqueue and run any command line job with parameters
  - Creates SQS queues (and failed job queues) on demand
  - Minimizes SQS API calls
  - Workers can listen to multiple queues, including wildcards
  - Efficient batch enqueing of large numbers of jobs
  - Dynamic visibility timeout for long running jobs
  - Dynamic removal of idle queues

qdone was inspired, in part, by experiences with [RQ](http://python-rq.org) in production.

## Installing

    npm install -g qdone

If you're project is CommonJS, then you have to do a deep import of `qdone/commonjs`:

```javascript
// Node CommonJS
const { enqueue } = require('qdone/commonjs')
```

If your project is ESM, you can import directly:

```javascript
// Node ESM
import { enqueue } from 'qdone'
````

## Examples

Enqueue a job and run it:

```bash
# Command line
$ qdone enqueue myQueue "echo hello world"
Enqueued job 030252de-8a3c-42c6-9278-c5a268660384

$ qdone worker myQueue
...
Looking for work on myQueue (https://sqs.us-east-1ld...)
  Found job a23c71b3-b148-47b1-bfbb-f5dbb344ef97
  Executing job command: nice echo hello world
  SUCCESS
  stdout: hello world
```

```javascript
// Node ESM
import { enqueue } from 'qdone'
await enqueue('myQueue', 'echo hello world')

// Node CommonJS
const { enqueue } = require('qdone/commonjs')
enqueue('myQueue', 'echo hello world').then(console.log).catch(console.error)
```

Queues are automatically created when you use them:

```bash
$ qdone enqueue myNewQueue "echo nice to meet you"
Creating fail queue myNewQueue_failed
Creating queue myNewQueue
Enqueued job d0077713-11e1-4de6-8f26-49ad51e008b9
```

Notice that qdone also created a failed queue. More on that later.

To queue many jobs at once, put a queue name and command on each line of
stdin or a file:

```bash
# Command line
$ qdone enqueue-batch -  # use stdin
queue_0 echo hi
queue_1 echo hi
queue_2 echo hi
queue_3 echo hi
queue_4 echo hi
queue_5 echo hi
queue_6 echo hi
queue_7 echo hi
queue_8 echo hi
queue_9 echo hi
^D
Enqueued job 14fe4e30-bd4f-4415-b902-8df29cb73066 request 1
Enqueued job 60e31392-9810-4770-bfad-6a8f44114287 request 2
Enqueued job 0f26806c-2030-4d9a-94d5-b8d4b7a89115 request 3
Enqueued job 330c3d93-0364-431a-961b-5ace83066e55 request 4
Enqueued job ef64ab68-889d-4214-9ba5-af70d84565e7 request 5
Enqueued job 0fece491-6092-4ad2-b77a-27ccb0bd8e36 request 6
Enqueued job f053b027-3f4a-4e6e-8bb5-729dc8ecafa7 request 7
Enqueued job 5f11b69e-ede1-4ea2-8a60-c994adf2c5a0 request 8
Enqueued job 5079a10a-b13c-4b31-9722-8c1d3b146c28 request 9
Enqueued job 5dfe1008-9a1e-41df-b3bc-614ec5f34660 request 10
Enqueued 10 jobs
```

```javascript
// Node ESM
import { enqueueBatch } from 'qdone'
await enqueueBatch(
  [
    { queue: 'queue_1', command: 'echo hi' },
    { queue: 'queue_2', command: 'echo hi' },
    { queue: 'queue_3', command: 'echo hi' },
    { queue: 'queue_4', command: 'echo hi' },
    { queue: 'queue_5', command: 'echo hi' },
    { queue: 'queue_6', command: 'echo hi' },
    { queue: 'queue_7', command: 'echo hi' },
    { queue: 'queue_8', command: 'echo hi' },
    { queue: 'queue_9', command: 'echo hi' }
  ]
)
```

If you are using the same queue, requests to SQS will be batched:

```bash
# Command line
$ qdone enqueue-batch -  # use stdin
queue_one echo hi
queue_one echo hi
queue_one echo hi
queue_one echo hi
queue_two echo hi
queue_two echo hi
queue_two echo hi
queue_two echo hi
^D
Enqueued job fb2fa6d1... request 1   # one
Enqueued job 85bfbe92... request 1   # request
Enqueued job cea6d180... request 1   # for queue_one
Enqueued job 9050fd34... request 1   #
Enqueued job 4e729c18... request 2      # another
Enqueued job 6dac2e4d... request 2      # request
Enqueued job 0252ae4b... request 2      # for queue_two
Enqueued job 95567365... request 2      #
Enqueued 8 jobs
```

```javascript
// Node ESM
import { enqueueBatch } from 'qdone'
await enqueueBatch(
  [
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' },
    { queue: 'queue_one', command: 'echo hi' }
  ]
)
```

### Accepted send notifications

To refresh discovery sooner, subscribe locally with Node's `diagnostics_channel`.
A successful transport response can publish one `qdone:accepted` event containing
the queue URL for immediate messages, and one `qdone:delayed` event containing
`{ queueUrl, delays }` for positive per-message delays in seconds. Keep URLs within
the application. Subscribers must catch their own errors and bound asynchronous
work. QDone does not wait for observers or contact an external cache for them.

Only uncontradicted successful entries with broker message IDs are included.
A partial batch can notify before the call rejects. A local duplicate does not
publish. A missing hint must leave regular discovery in place. An accepted send
does not establish a new FIFO delivery, visibility, or a completed operation.

For a worker that closes shared clients on callback exit, pass
`{ waitForSiblings: true }` to `enqueueBatch`. A failed queue lookup or flush
then waits for already-started siblings to settle before rejecting with the
first error. This does not cancel or replay sibling sends. Calls without the
option keep the usual fail-fast response.

### Failed jobs

A command fails if it finishes with a non-zero exit code:

```bash
$ qdone enqueue myQueue "false"
Enqueued job 0e5957de-1e13-4633-a2ed-d3b424aa53fb;

$ qdone worker myQueue
...
Looking for work on myQueue (https://sqs.us-east-1....)
  Found job 0e5957de-1e13-4633-a2ed-d3b424aa53fb
  Executing job command: nice false
  FAILED
  code  : 1
  error : Error: Command failed: nice false
```

The failed command will be placed on the failed queue.

To retry failed jobs, wait 30 seconds, then listen to the corresponding
failed queue:

```bash
$ qdone worker myQueue_failed --include-failed
...
Looking for work on myQueue_failed (https://sqs.us-east-1.../qdone_myQueue_failed)
  Found job 0e5957de-1e13-4633-a2ed-d3b424aa53fb
  Executing job command: nice false
  FAILED
  code  : 1
  error : Error: Command failed: nice false
```

It failed again. It will go back on the failed queue.

In production you will either want to set alarms on the failed queue to make
sure that it doesn't grow to large, or set all your failed queues to drain to
a failed job queue after some number of attempts, which you also check.

### Listening to multiple queues

It's nice sometimes to listen to a set of queues matching a prefix:

```bash
$ qdone worker 'test*'  # use single quotes to keep shell from globbing
...
Listening to queues (in this order):
  test - https://sqs.us-east-1.../qdone_test
  test1 - https://sqs.us-east-1.../qdone_test1
  test2 - https://sqs.us-east-1.../qdone_test2
  test3 - https://sqs.us-east-1.../qdone_test3
  test4 - https://sqs.us-east-1.../qdone_test4
  test5 - https://sqs.us-east-1.../qdone_test5
  test6 - https://sqs.us-east-1.../qdone_test6
  test7 - https://sqs.us-east-1.../qdone_test7
  test8 - https://sqs.us-east-1.../qdone_test8
  test9 - https://sqs.us-east-1.../qdone_test9

Looking for work on test (https://sqs.us-east-1.../qdone_test)
  Found job 2486f4b5-57ef-4290-987c-7b1140409cc6
...
Looking for work on test1 (https://sqs.us-east-1.../qdone_test1)
  Found job 0252ae4b-89c4-4426-8ad5-b1480bfdb3a2
...
```

The worker will listen to each queue for the `--wait-time` period, then start
over from the beginning.

### Optional active-only wake hints

A publisher sharing the worker's Redis cache may replace an empty observation
after a confirmed send. At `<cachePrefix>cheap-idle-check:<queueURL>`, store
`{"idle":false,"exists":true,"wakeId":"<unique ID>"}` for 30 seconds. The next
normal discovery can select that queue, even during a successful-empty cooldown.
Reusing an ID does not repeatedly cancel the cooldown. Receive-error backoff
still applies.

For confirmed per-message timers on standard queues, wrap that whole cache key
in braces and append `:due`. Use a Redis sorted set with one member per due
Unix second, scored by that same second. Set a nonempty string at that sorted
set key plus `:pending` in the same atomic write. Derive the deadline from
Redis TIME after acceptance, rounding up, and expire both keys after the
longest delay plus rounding and 150 seconds of grace. Use a prefix without
braces for Redis Cluster. The worker promotes elapsed seconds to one shared
wake, discarding hints at least 150 seconds old.

Scheduling and message custody stay with SQS. Missing or evicted hints fall
back to ordinary discovery. A worker checks the timer marker with the existing
idle read. Only marked queues need an extra script, with a bounded wait.
No publisher is required and the worker does not shorten the polling interval.

### Long running jobs

Workers prevent others from processing their job by automatically extending the
default SQS visibility timeout (30 seconds) as long as the job is still
running. You can see this when running a long job:

```bash
# Command line
$ qdone enqueue test "sleep 35"
Enqueued job d8e8927f-5e42-48ae-a1a8-b91e42700942

$ qdone worker test --kill-after 300
...
  Found job d8e8927f-5e42-48ae-a1a8-b91e42700942
  Executing job command: nice sleep 35
  Ran for 15.009 seconds, requesting another 60 seconds
  SUCCESS
...
```

```javascript
// Node ESM
import { enqueue } from 'qdone'
await enqueue('test', 'sleep 25', { killAfter: 300 })
```

The SQS API call to extend this timeout (`ChangeMessageVisibility`) is called
at the halfway point before the message becomes visible again. The timeout
doubles every subsequent call but never exceeds `--kill-after`.

### Concurrent visibility renewals

The concurrent `processMessages()` consumer starts with the 120-second receive
visibility policy. A successful visibility change schedules the next renewal
halfway through its acknowledged duration, measured from request submission.
Failed or ambiguous replies leave the last confirmation in place and make the
receipt eligible for background retry after ten seconds. Unsent entries remain
eligible.

Background renewals use up to four concurrent requests with ten entries each.
A receipt has one pending visibility request across background renewal, callback
clamping and inline restoration. A held renewal still allows the executor to
acknowledge completed jobs. SQS expiry and redelivery remain possible while
requests are stalled or their outcomes are uncertain.

### Concurrent consumer receipt loss

The concurrent `processMessages()` consumer skips a callback which has not entered
when SQS affirmatively returns `ReceiptHandleIsInvalid` or `MessageNotInflight`
for that delivery's visibility request. This includes an outstanding visibility
clamp before callback entry. A skipped delivery is removed from local admission
and counted in `jobsSkipped`, without an ACK or external dedup-key release.
`RECEIPT_LOST_BEFORE_CALLBACK` respects the existing logging options and excludes
the receipt handle and payload. A scheduler `MESSAGE_PROCESSING_START` can precede
the visibility reply; it does not establish callback entry.

Already-entered callbacks retain PID, inline execution and shutdown custody.
Transient or ambiguous failures do not trigger this fence. Valid FIFO siblings
continue in the existing order within their received batch; a new receipt for a
skipped message is independently admissible. SQS retention/redrive and application
reconciliation still govern recovery, without a durable cross-receipt effect-order
or exactly-once guarantee. This fence does not establish a confirmed lease when
no error is returned. This callback fence applies only to the concurrent consumer.

### Committed FIFO predecessors

For dedicated concurrent `processMessages()` FIFO consumers, set `fifo: true`
so explicit queue names keep the `.fifo` suffix. Also pass an async
`strictFifo({ queueName, messageId, messageGroupId, payload })` function. This
is an application contract. The application must atomically check the current
worker generation and committed predecessors, and reserve the operation before
saying it is ready. Use a stable operation key and sequence from the workload
across ordinary, retry and dead-letter queues. Broker delivery IDs can change.

* Return `{ status: 'ready', commit }` for an eligible operation. The callback
  runs once on this attempt. QDone then awaits `commit(callbackResult)`. Return
  exactly `true` only after the effect is durably confirmed.
* Return `{ status: 'completed' }` only for a verified prior effect. QDone may
  delete this delivery without invoking the callback.
* Return `{ status: 'blocked' }` for gaps, conflicting ownership or uncertainty.
  Missing decisions, failed claims, callback exceptions and unconfirmed commits
  also stop this group. Unresolved receipts remain undeleted for normal recovery.
  Unrelated groups can continue. A lost delete reply can still lead to redelivery.

QDone serializes overlapping batches per queue and group within one executor.
`heldReceipts` counts locally withheld entries, including followers. Failed
callbacks and lost receipts have separate existing counters. `reconciledEffects`
counts verified completions skipped before delete. Neither counter proves deletion.
Bound both hooks and make effects idempotent. The application must fence stale
owners and reconcile interrupted claims, unknown outcomes and permanently missing
predecessors, including a failure between claim and callback entry. Shutdown waits
for these hooks. QDone never advances a durable sequence or replays a message.

Before enabling, drain or fence every incompatible consumer of these workflows,
including old binaries and the legacy worker. Keep the same fence during rollback.
There is no CLI activation. Standard queues and FIFO workloads without this option
keep their usual behavior, including continued FIFO callbacks after a failure.

### Dynamically removing queues

If you have workers listening on a dynamic number of queues, then any idle queues will negatively impact how quickly jobs can be dequeued and/or increase the number of unecessary API calls. You can discover which queues are idle using the `idle-queues` command:

```bash
$ qdone idle-queues 'test*' --idle-for 60 > idle-queues.txt
Resolving queues: test*
  done

Checking queues (in this order):
  test - https://sqs.us-east-1.../qdone_test
  test2 - https://sqs.us-east-1.../qdone_test2

Queue test2 has been idle for the last 60 minutes.
Queue test has been idle for the last 60 minutes.
Queue test_failed has been idle for the last 60 minutes.
Queue test2_failed has been idle for the last 60 minutes.
Used 6 SQS and 28 CloudWatch API calls.

$ cat idle-queues.txt
test
test2
```

Accurate discovery of idle queues cannot be done through the SQS API alone, and requires the use of the more-expensive CloudWatch API (at the time of this writing, ~$0.40/1M calls for SQS API and ~$10/1M calls on CloudWatch). The `idle-queues` command attempts to make as few CloudWatch API calls as possible, exiting as soon as it discovers evidence of messages in the queue during the idle period.

You can use the `--delete` option to actually remove a queue if it has been idle:

```bash
$ qdone idle-queues 'test*' --idle-for 60 --delete > deleted-queues.txt
...
Deleted test
Deleted test_failed
Deleted test2
Deleted test2_failed
Idle queue sets: 0 vetoed, 0 partial deletions.
Used 16 SQS and 28 CloudWatch API calls.

$ cat deleted-queues.txt
test
test2
```

Before deleting any member of an idle set, QDone bypasses the cache and rechecks the failed, dead and main queues in that order. If membership changes, a count is nonzero or missing, or a read fails, it skips the whole set. An idle failed or dead queue whose parent was already absent is still eligible. Overlapping suffixes and sets that share a sibling are skipped during deletion. The list on stdout uses the parent name once per set.

QDone reports vetoes and partial deletions on stderr. A failed deletion stops that set and fails the command after the other sets finish. Run discovery again to see which queues remain. The check is not atomic. [Queue counts can lag](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_GetQueueAttributes.html), and [a concurrent send may succeed during deletion and still be lost](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteQueue.html). Only use `--delete` where producers cannot race cleanup or the work is recoverable.

Because of the higher cost of CloudWatch API calls, you may wish plan your deletion schedule accordingly. For example, at the time of this writing, running the above command (two idle queues, 28 CloudWatch calls) every 10 minutes would cost around $1.20/month. However, if most of the queues are actively used, the number of CloudWatch calls needed goes down. On one of my setups, there are around 60 queues with a dozen queues idle over a two-hour period, and this translates to about 200 CloudWatch API calls every 10 minutes or $8/month.


### FIFO Queues


The `equeue` and `enqueue-batch` commands can create FIFO queues with limited features controlled by the `--fifo` and `--group-id <string>` options.

Using the `--fifo` option with `enqueue` or `enqueue-batch`:

- Causes any new queues to be created as FIFO queues
- Causes the `.fifo` suffix to be appended to any queue names that do not explicitly have them
- Causes failed queues to take the form `${name}_failed.fifo`

Using the `--group-id` option with `enqueue` or `enqueue-batch` implies that:

- Any commands with the same `--group-id` will be worked on in the order they were received by SQS (see [FIFO docs](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues.html)).
- If you don't set `--group-id` it defaults to a unique id per call to `qdone`, so this means messages sent by `enqueue-batch` will always be processed within the batch in the order you sent them.
- If you want each message in a batch to have a unique group id (i.e. they don't need to be processed in order, but need to be delivered exactly once) then use the `--group-id-per-message` option with `enqueue-batch`.

Enqueue limitations:

- There is NO option to set group id per-message in `enqueue-batch`. Adding this feature in the future will change the format of the batch input file.
- There is NO support right now for Content Deduplication, however a Unique Message Deduplication ID is generated for each command, so retry-able errors should not result in duplicate messages.


Using the `--fifo` option with `worker`:

- Causes the `.fifo` suffix to be appended to any queue names that do not explicitly have them
- Causes the worker to only listen to queues with a `.fifo` suffix when wildcard names are specified (e.g. `test_*` or `*`)

Worker limitations:

- Failed queues are still only included if `--include-failed` is set.
- Regardless of how many workers you have, FIFO commands with the same `--group-id` will only be executed by one worker at a time.
- There is NO support right now for only-once processing using the Receive Request Attempt ID


### External deduplication and batch acceptance

`enqueueBatch()` returns `{ numFlushed, results }` only when the whole input was accepted or suppressed by deduplication. An incomplete or malformed broker response rejects with `EnqueueAcceptanceError`. Its `outcomes` identify original input indexes as string `Id` values. Statuses are `accepted`, `deduplicated`, `rejected`, `unknown`, `notAttempted` and `legacyDeduplicated`. Its `numFlushed` and `results` retain only positively confirmed results, including confirmed duplicates. A `protocolFailure` means the response could not be reconciled with the submitted IDs. Unexpected exceptions can include a `failure` with the stage and a safe diagnostic code. The arrays remain directly accessible on the error, but are omitted from default JSON and console diagnostics because deduplication IDs can contain command fragments. A caller retry can still duplicate work when external deduplication is off or a reservation has expired.

With `externalDedup`, `dedupProtocol` (CLI `--dedup-protocol`, environment `QDONE_DEDUP_PROTOCOL`) defaults to `legacy`. A legacy numeric duplicate retains the historical suppression behavior and is identified by `Deduplicated: 'legacy'`. Numeric entries cannot establish that a broker accepted a message. The `owner-v1` protocol reserves an expiring generation in the same Redis namespace and returns the actual original `MessageId` for a confirmed duplicate. A pending, malformed or legacy numeric owner is an unknown outcome. An uncertain send retains the reservation until expiry. A positive SQS response remains accepted if Redis confirmation is unavailable or the ownership has already ended. Such results can include `DeduplicationConfirmation` with `unavailable` or `not-current`.

A shared external deduplication key means the inputs are interchangeable across queues and groups. The first batch to claim the key wins, which can differ from the first input in a multi-queue call. Include the queue and group in the key when they require independent processing or ordering. Treat a legacy suppression as unconfirmed wherever a broker receipt is required. Never replay from a count or a key lifetime alone.

Adopt the compatibility release with the default before enabling `owner-v1`. Inventory every producer and consumer that shares the Redis namespace and verify that older, incompatible processes have drained. This includes scheduled and CLI producers, API processes and workers. Only then enable the owner protocol through reviewed producer configuration. Pre-existing numeric keys remain unknown to owner-mode producers until expiry or separate authorized recovery. Once owner-tagged messages exist, roll back by disabling new owner creation and retaining the compatible package. Those messages can outlive a Redis key and can return from failed or dead queues.

Each physical batch uses one `sendRetries` attempt limit (including its first send) for both request errors and individual failures. After a complete response with one SDK attempt, only explicit `SenderFault: false` rejections are eligible for exponential backoff. The producer reuses the original entries, including IDs, attributes and FIFO groups. It records positive rows before retrying, so a later failure still exposes the accepted prefix. Ambiguous replies and sender errors do not authorize a retry. FIFO groups with a terminal failure or a later acceptance behind an earlier rejection cannot safely retry that subset. Independent groups can still recover.

After a sibling fails, a legacy batch already holding numeric reservations finishes its independent sends. Only legacy FIFO claims in the same effective group wait for their predecessor. This can cost up to ten consecutive Redis round trips for a single group. It keeps an unresolved claim from reserving its followers. Anonymous reservations cannot safely be released or verified. A rejected or uncertain legacy claim can suppress caller retries until expiry even after a definite throttling error previously retried by the producer. Account for this limitation before rolling out to legacy external-deduplication writers.

The producer reuses a prepared FIFO deduplication ID within its bounded whole-request retries. These require a definite single-attempt rejection. Both external protocols stop preparing and sending the batch if claim preparation consumed the full reservation window. Any numeric reservations still in Redis expire naturally. Under external deduplication, a resend also requires the same pending owner and time remaining on its original reservation after backoff. Redis verification and broker submission are separate operations. No automatic resend is available for numeric legacy keys. SQS deduplication has a five-minute window and standard queues do not provide that protection. Redis ownership controls admission and cleanup. Application side effects still require their own retry and idempotency policy.

To exercise the producer and cleanup against a disposable local Redis Unix socket, install the worktree dependencies and run `node test/fixtures/nativeProducerOwnership.mjs` with `redis-server` on PATH. Pass a package root and `cjs` to exercise the installed CommonJS build. The fixture uses synthetic SQS acknowledgements and starts and removes its own Redis server.

## Production Logging

The output examples in this readme assume you are running qdone from an interactive shell. However, if the shell is non-interactive (technically if stderr is not a tty) then qdone will automatically use the `--quiet` option and will log failures to stdout as one JSON object per line the following format:

```javascript
{
  "event": "JOB_FAILED",
  "timestamp": "2017-06-25T20:21:19.744Z",
  "job": "0252ae4b-89c4-4426-8ad5-b1480bfdb3a2",
  "command": "python /opt/myapp/jobs/reticulate_splines.py 42",
  "exitCode": "1",
  "killSignal": "SIGTERM",
  "stderr": "...",
  "stdout": "reticulating splines...",
  "errorMessage": "You can't kill me using SIGTERM, muwahahahahaha! Oh wait..."
}
```

Each field in the above JSON except `event` and `timestamp` is optional and only appears when it contains data. Note that log events other than `JOB_FAILED` may be added in the future. Also note that warnings and errors not in the above JSON format will appear on stderr.

### Concurrent worker delete results

For `processMessages`, commit the business effect or assign durable recovery before the callback resolves.
A successful callback makes the message eligible for deletion. A missing or ambiguous delete can still lead to
redelivery. Use durable operation identity to avoid repeating completed effects and reconcile uncertain writes.

The optional asynchronous `onDeleteResult({ queueName, messageId, delivery, status })` option receives one
result per attempted receipt. The delivery fingerprint is the first 32 hex characters of SHA-256 over the
receipt handle. Keep application identifiers private. A single matching success is `confirmed`, a single
explicit error is `rejected`, and missing, conflicting or lost results are `unknown`. An SDK retry can
conceal success on an earlier attempt. Even a confirmed delete only describes the handle presented.
The handler runs after the SQS response and cannot veto a delete. Bound its latency and resolve only after
recording the outcome. Handler failure is reported at shutdown without retrying any business operation.

`getShutdownStatus()` adds counts across all `processMessages` registrations and reports the
longest running age. Shutdown starts all drains together and closes shared clients after every
registration settles. Prefer one call with a queue list if using `forceTerminateActiveJobs()`,
which still targets only the most recent executor. Status includes `pendingDeletes` through
settlement and cleanup, plus cumulative
`confirmedDeletes`, `rejectedDeletes`, `unknownDeletes` and `deleteHandoffFailures`. Count pending
deletes separately from tracked jobs, which can leave the indexes while another pass still awaits a reply.
A drained worker can have historical rejected or unknown deletes. Inspect those outcomes separately.

### Queue-specific concurrent receives

Pass these options to `processMessages`. Names include the full prefix and any FIFO suffix.

- `singleMessageReceiveQueues` is a Set of exact names that should receive only one message at a time.
  A later receive may still run while an earlier batch executes.
- `isSingleMessageFastPollQueue(name)` returns a boolean synchronously. A true result limits the
  receive to one message and caps its wait at five seconds, preserving a shorter wait including
  explicit `waitTime: 0`. A failed, asynchronous or invalid selector skips that queue for the pass.
  Short polls can increase requests and cost. Leave this unset for ordinary long polling.
- An idle consumer with positive residual capacity can reserve one slot even if rounding would
  give it zero. The exception does not apply while a job or receive is outstanding or any resource
  factor blocks admission.

For a bounded shutdown on selected queues, pass `pendingReceiveDrain` with a `queues` Set,
a positive integer `timeoutMs` and a synchronous `allowed()` that must return true both at
shutdown and when the poll resolves. This takes precedence over a general drain flag and is
incompatible with managed intake. Other pending receives are cancelled immediately. The
deadline applies only to pending receives. Started jobs still drain normally.

`getShutdownStatus().cancelledReceives` counts local cancellations including late responses
declined by policy. SQS may have accepted a receive even if the client stopped waiting. Such
messages remain subject to visibility expiry and redelivery. Use idempotent handlers.

### Serial command visibility

The serial worker keeps renewing visibility during an orderly shutdown while the command runs.
It cancels local maintenance when the child finishes. A request already sent may still take effect.
Renewal uses whole seconds and accounts for the time since the receive request, with five seconds
reserved at the [SQS visibility ceiling](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/best-practices-processing-messages-timely-manner.html).
Use resumable operations for work that can exceed the broker's limit.

If an active renewal reports `ReceiptHandleIsInvalid` or `MessageNotInflight`, the child continues.
The worker reports `SERIAL_RECEIPT_LOST` unless logging is disabled. It skips delete and deduplication
cleanup for a known stale receipt. A changed delivery identity also blocks cleanup. The serial API
includes an `unsettledReceipts` count on these outcomes, separately from command successes and failures.
A transient error alone does not prove permanent loss. Keep external effects idempotent and reconcile
uncertain results before repeating them. The absence of an alert cannot prove exclusive ownership.

### Closing receive intake

For a planned stop, set `drainPendingReceives: true` on the concurrent consumer
or use `qdone worker --drain-pending-receives`. A successful late poll still runs
its callback or serial command and follows the usual acknowledgment path. Budget
for the long poll, the work and final maintenance. The default cancellation
behavior remains available without managed intake. `--drain` alone means exit
when no work remains.

A supervisor can start a worker closed and pause or resume it. For
`processMessages` and the serial `listen` API, pass a cheap synchronous
`receivePermit()` returning exactly `true` only while the worker has permission.
Throws, promises and all other results close intake. Check local state refreshed
outside the receive loop. The serial API reports `paused: true` when blocked.
Do not conclude the queue is empty. Both engines check before a new receive and
again inside every SDK transport attempt. Managed intake also drains pending
receives on shutdown. A new permission cannot undo shutdown. Discovery and
maintenance are separate from receiving.

For the CLI, supply `--receive-permit-file /run/example/worker-1.json`, one
private local path per worker. Each launch emits a fresh `workerId` in a
`RECEIVE_PERMIT_REQUIRED` JSON event on stderr. The supervisor must verify the
launch, then atomically replace the file with a JSON record like this one,
using the actual ID and a short absolute expiry in Unix **milliseconds**.

```json
{"workerId":"<launch ID>","sequence":1,"accepting":true,"expiresAt":1800000000000}
```

Use a strictly higher nonnegative safe integer sequence for every renewal,
pause (`accepting: false`) and resume. An observed grant for another launch
supersedes an admitted worker permanently. QDone never writes or clears the
record. Keep the file under 1 KiB in a trusted supervisor-owned directory on
local storage with read-only access for the worker. A missing, unreadable,
malformed or expired grant stops new polls. Restart requires a fresh grant.

The supervisor owns authorization, expiry, ordering of writes and recovery.
Closing intake cannot cancel a request handed to the transport. Let outstanding
work finish and verify settlement or durable recovery before retiring a worker.
A missing response, forced termination or failed acknowledgment can still lead
to redelivery. Make effects idempotent and track their durable outcome separately.

## Worker Shutdown Behavior

Send a SIGTERM or SIGINT to qdone and it will exit successfully after any running jobs complete. A second SIGTERM or SIGINT will immediately kill the entire process group, including any running jobs.

Interactive shells and init frameworks like systemd signal the entire process group by default, so jobs may exit prematurely after receiving the group signal.

To get around this problem in systemd, use `KillMode=mixed` to keep the job from hearing the signal sent to qdone (but still allow systemd to send a SIGKILL to the child if it runs past `TimeoutStopSec`).

Here is an example systemd service that runs a qdone worker that allows jobs to run for up to an hour. Calls to `systemctl stop|restart` will block until any running job is safely finished:

```ini
[Unit]
Description=qdone long-running job example
AssertPathExists=/usr/bin/qdone

[Service]
Type=simple
Restart=always
RestartSec=30
TimeoutStopSec=3600
KillMode=mixed
ExecStart=/usr/bin/qdone worker long-running-job-queue --kill-after 3600

[Install]
WantedBy=multi-user.target
```

## SQS API Call Complexity

| Context | Calls | Details |
| -- | -- | -- |
| `qdone enqueue` |  2&nbsp;[+3] | One call to resolve the queue name, one call to enqueue the command, three extra calls if the queue does not exist yet. |
| `qdone enqueue-batch` |  **q**&nbsp;+&nbsp;ceil(**c**/10)&nbsp;+&nbsp;3**n** | **q**: number of unique queue names in the batch <br/> **c**: number of commands in the batch  <br/> **n**: number of queues that do not exist yet |
| `qdone worker` (while listening, per listen round) |  <nobr>**n** + (1&nbsp;per&nbsp;**n**&times;**w**)</nobr> | **w**: `--wait-time` in seconds <br /> **n**: number of queues  |
| `qdone worker` (while listening with `--active-only`, per round) |  <nobr>**2n** + (1&nbsp;per&nbsp;**a**&times;**w**)</nobr> | **w**: `--wait-time` in seconds <br /> **a**: number of **active** queues  |
| `qdone worker` (while job running) |  <nobr>log(**t**/30)&nbsp;+&nbsp;1</nobr> | **t**: total job run time in seconds |

## AWS Authentication

You must provide **ONE** of:

- On AWS instances, the instance may have an IAM role that allows the appropriate SQS calls. No further configuration necessary.
- A credentials file (~/.aws/credentials) containing a [default] section with appropriate keys.
- Both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY as environment variables

Example IAM policy allowing qdone to use queues with its prefix in any region:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Action": [
                "sqs:GetQueueAttributes",
                "sqs:GetQueueUrl",
                "sqs:SendMessage",
                "sqs:ReceiveMessage",
                "sqs:DeleteMessage",
                "sqs:CreateQueue",
                "sqs:ChangeMessageVisibility",
                "sqs:TagQueue"
            ],
            "Effect": "Allow",
            "Resource": "arn:aws:sqs:*:YOUR_ACCOUNT_ID:qdone_*"
        },
        {
            "Action": [
                "sqs:ListQueues"
            ],
            "Effect": "Allow",
            "Resource": "arn:aws:sqs:*:YOUR_ACCOUNT_ID"
        }
    ]
}
```

For the `idle-queues` subcommand, you must add the following permission (and as of this writing, it is
not possible to narrow the scope):

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Action": ["cloudwatch:GetMetricStatistics"],
            "Effect": "Allow",
            "Resource": "*"
        }
    ]
}
```


## Command Line Usage

    usage: qdone [options] <command>

Commands

    enqueue         Enqueue a single command
    enqueue-batch   Enqueue multiple commands from stdin or a file
    worker          Execute work on one or more queues
    idle-queues     Write a list of idle queues to stdout
    monitor         Monitor multiple queues at once

Global Options

    --prefix string              Prefix to place at the front of each SQS queue name [default: qdone_]
    --fail-suffix string         Suffix to append to each queue to generate fail queue name [default: _failed]
    --region string              AWS region for Queues [default: us-east-1]
    -q, --quiet                  Turn on production logging. Automatically set if stderr is not a tty.
    -v, --verbose                Turn on verbose output. Automatically set if stderr is a tty.
    -V, --version                Show version number
    --cache-uri string           URL to caching cluster: redis://, rediss://, redis-cluster:// or rediss-cluster://.
    --cache-prefix string        Prefix for all keys in cache. [default: qdone:]
    --cache-ttl-seconds number   Number of seconds to cache GetQueueAttributes calls. [default: 10]
    --help                       Print full help message.
    --sentry-dsn string          Optional Sentry DSN to track unhandled errors.

### Enqueue Usage

    usage: qdone enqueue [options] <queue> <command>
    usage: qdone enqueue-batch [options] <file...>

`<file...>` can be one ore more filenames or - for stdin

Options

    -f, --fifo                          Create new queues as FIFOs
    -g, --group-id string               FIFO Group ID to use for all messages enqueued in current command.
                                        Defaults to a string unique to this invocation.
    --group-id-per-message              Use a unique Group ID for every message, even messages in the same
                                        batch.
    --deduplication-id string           A Message Deduplication ID to give SQS when sending a message. Use
                                        this option if you are managing retries outside of qdone, and make
                                        sure the ID is the same for each retry in the deduplication window.
                                        Defaults to a string unique to this invocation.
    --message-retention-period number   Number of seconds to retain jobs (up to 14 days). [default: 1209600]
    -d, --delay number                  Delays delivery of each message by the given number of seconds
                                        (up to 900 seconds, or 15 minutes). Defaults to immediate delivery
                                        (no delay).
    --dlq                               Send messages from the failed queue to a DLQ.
    --dql-suffix string                 Suffix to append to each queue to generate DLQ name [default: _dead]
    --dql-after string                  Drives message to the DLQ after this many failures in the failed
                                        queue. [default: 3]
    --tag string[]                      Adds an AWS tag to queue creation. Use the format Key=Value. Can
                                        specify multiple times.
    --prefix string                     Prefix to place at the front of each SQS queue name [default: qdone_]
    --fail-suffix string                Suffix to append to each queue to generate fail queue name
                                        [default: _failed]
    --region string                     AWS region for Queues [default: us-east-1]
    -q, --quiet                         Turn on production logging. Automatically set if stderr is not a tty.
    -v, --verbose                       Turn on verbose output. Automatically set if stderr is a tty.
    -V, --version                       Show version number
    --cache-uri string                  URL to caching cluster: redis://, rediss://, redis-cluster:// or rediss-cluster://.
    --cache-prefix string               Prefix for all keys in cache. [default: qdone:]
    --cache-ttl-seconds number          Number of seconds to cache GetQueueAttributes calls. [default: 10]
    --help                              Print full help message.
    --sentry-dsn string                 Optional Sentry DSN to track unhandled errors.

### Worker Usage

    usage: qdone worker [options] <queue...>

`<queue...>` one or more queue names to listen on for jobs

If a queue name ends with the * (wildcard) character, worker will listen on all queues that match the name up-to the wildcard. Place arguments like this inside quotes to keep the shell from globbing local files.

  Options:

    -k, --kill-after number   Kill job after this many seconds [default: 30]
    -w, --wait-time number    Listen at most this long on each queue [default: 20]
    --include-failed          When using '*' do not ignore fail queues.
    --include-dead            Allow processing dead queues, including explicitly named queues.
    --active-only             Listen only to queues with pending messages.
    --batch-limit number      Maximum messages per SQS receive, 1 to 10 [default: 10]
    --empty-receive-backoff-seconds number
                              Cap on the wait after an empty receive, 1 to 120 seconds. Receive
                              errors keep the escalating backoff.
    --receive-permit-file     Path to a local supervisor grant for this launch
    --drain-pending-receives  On shutdown, wait for in-flight receives and run the jobs they return
                              instead of cancelling them.
    --drain                   Run until no more work is found and quit. NOTE: if used with
                             --wait-time 0, this option will not drain queues.
    --prefix string           Prefix to place at the front of each SQS queue name [default: qdone_]
    --fail-suffix string      Suffix to append to each queue to generate fail queue name [default: _failed]
    --region string           AWS region for Queues [default: us-east-1]
    -q, --quiet               Turn on production logging. Automatically set if stderr is not a tty.
    -v, --verbose             Turn on verbose output. Automatically set if stderr is a tty.
    -V, --version             Show version number
    --help                    Print full help message.

### Idle queues usage

    usage: qdone idle-queues [options] <queue...>

  Options:

    -o, --idle-for number   Minutes of inactivity after which a queue is considered
                            idle. [default: 60]
    --delete                Delete the queue if it is idle along with its corresponding
                            fail queue and dlq.
    --prefix string         Prefix to place at the front of each SQS queue name [default: qdone_]
    --fail-suffix string    Suffix to append to each queue to generate fail queue name [default: _failed]
    --region string         AWS region for Queues [default: us-east-1]
    -q, --quiet             Turn on production logging. Automatically set if stderr is not a tty.
    -v, --verbose           Turn on verbose output. Automatically set if stderr is a tty.
    -V, --version           Show version number
    --help                  Print full help message.