# Changelog

v2.5.1 (January 2027)
-----------------------

- Enqueue diagnostics identify SQS `QueueDeletedRecently` errors without including
  the service message. Retry behavior and per-entry outcomes are unchanged.

v2.5.0 (December 2026)
-----------------------

- Batch producers retain per-input outcomes and retry only explicit server rejections
  within the send budget. A recovered subset keeps its original entry IDs. Incomplete
  or contradictory replies reject without replaying accepted entries.
- External deduplication still creates numeric reservations by default. These can
  suppress work without proving broker acceptance. They cannot authorize automatic
  retries, including after throttling. Review the expiry and recovery policy before
  adopting. The optional owner protocol requires compatible producers and workers
  across the entire namespace. See the rollout and rollback guidance in the README.
- Idle queue cleanup rechecks the full queue family and pending work before deletion.
  A concurrent send can still race deletion. Mixed wildcard discovery now excludes
  failed FIFO queues unless requested.

v2.4.1 (December 2026)
-----------------------

- Workers using Redis Cluster can now exit after a late topology reply during
  shutdown. The cache still refreshes the cluster slot map once a minute.

v2.4.0 (December 2026)
-----------------------

- Both worker engines can stop intake while finishing outstanding receives. Local
  receive permits are optional. Concurrent workers also support per-queue batch,
  polling and shutdown policies. Existing polling and concurrency limits remain.
- Active-only discovery recognizes immediate and delayed wake hints. Producers can
  observe accepted entries via `diagnostics_channel` and optionally wait for
  sibling batch sends on failure. Broker delays and normal discovery still apply.
- Concurrent workers track each batch delete through settlement, report ambiguous
  outcomes separately and retain deduplication keys unless deletion is confirmed.
  Shutdown reports cover all registrations. The optional `strictFifo` contract
  requires an application that durably checks predecessors and commits effects.
- Serial workers stop extending visibility when the command finishes and skip
  deletion after known receipt loss. Failed or unconfirmed work can redeliver.
- The npm package includes the registry-backed shrinkwrap and both module formats.

v2.3.0 (October 2026)
-----------------------

The behaviour SureDone's production fleet has run as a local patch on 2.2.x, now upstream. Minor version because
five behaviours change for existing users; each is listed below.

### Features

- **Shutdown phases and embedder controls** (consumer, jobExecutor) — `requestShutdown()` is idempotent and returns
  one shared promise; the phase moves `running` → `draining` → `stopped`. New exports `getShutdownStatus()` (phase,
  listeners, receives, active/waiting/running jobs) and `forceTerminateActiveJobs()` (SIGTERM then SIGKILL for every
  registered job, with a per-job signal report). `processMessages()` called after a shutdown returns the shutdown
  promise. `registerPid(pid, { processGroup })` lets a callback opt a whole process group into termination.
- **`--drain-pending-receives`** (`QDONE_DRAIN_PENDING_RECEIVES=true`) — on shutdown, wait for in-flight receives
  and run the jobs they return instead of cancelling them, so a message returned during shutdown is not left to
  redrive after its visibility timeout. Off by default.
- **`--batch-limit`** (`QDONE_BATCH_LIMIT`, 1–10, default 10) — messages per receive, bounded by the jobs the
  consumer can still admit.
- **`--empty-receive-backoff-seconds`** (`QDONE_EMPTY_RECEIVE_BACKOFF_SECONDS`, 1–120) — cap on the icehouse wait
  after a successful empty receive. Receive and execute errors keep the escalating backoff.
- **Separate SQS maintenance client** — deletes and visibility extensions use their own sockets (16) instead of
  queueing behind up to 50 long-poll receives. `shutdownSQSClient()` closes both clients after accepted work drains.
- **Kill tuning options** — `forceKillDelayMs`, `forceSignalTimeoutMs`, `killProcessGroup`, `killTree` are accepted
  as API options (dependency injection for embedders and tests).
- **`--include-dead`** for `qdone worker` and `qdone check`.

### Bug fixes

- A rejected visibility extension keeps execution custody of the running job and retries on a bounded schedule
  instead of dropping the job (`FAILED_TO_EXTEND_JOB`); a late failure never overwrites a newer visibility update.
- `dedupSuccessfullyProcessed()` opens the cache client only for messages that carry a dedup id, so consumers
  without `--cache-uri` no longer throw from the post-delete step.
- `AbortError` and `TimeoutError` raised during shutdown no longer print `RECEIVE_ERROR`.
- The cache URI is redacted wherever options reach Sentry: `enqueue`/`enqueueBatch` extras and the CLI's
  `withSentry` context. Previously a `--cache-uri` with a password reached Sentry verbatim when a command threw.

### Behaviour changes (read before upgrading)

1. `qdone worker '*'` and `qdone check '*'` **skip dead queues** (`--dlq-suffix`) unless `--include-dead` is given,
   as they already skipped failed queues.
2. A job callback that resolves **after** its process was killed by `--kill-after` is now treated as failed.
3. **Waiting FIFO jobs count against `--max-concurrent-jobs`**, so FIFO consumers admit fewer receives.
4. `requestShutdown()` **closes the shared SQS and Redis clients for the rest of the process**; `getSQSClient()` and
   `getCacheClient()` throw afterwards. Embedders that need a fresh client after a shutdown use `resetCache()` /
   a new process.
5. `externalDedup` precedence: an explicit `externalDedup: false` now overrides `QDONE_EXTERNAL_DEDUP=true`.

v2.2.8 (October 2026)
-----------------------

### Features

- **TLS cache URIs: `rediss://` and `rediss-cluster://`** — The `--cache-uri` option (and `QDONE_CACHE_URI`) now accepts TLS schemes alongside `redis://` and `redis-cluster://`. A cluster URI hands its seed node, URI password and TLS flag to the ioredis Cluster client and connects to the node names the cluster announces instead of resolving them first, so ElastiCache certificates verify. Every caller of the global `qdone` binary (`idle-queues`, `monitor`, workers with `--external-dedup`) works against a cache cluster that requires in-transit encryption.

v2.2.7 (July 2026)
-----------------------

### Bug Fixes

- **Release consumer receive accounting on every path; add SQS client timeouts** ([#115](https://github.com/suredone/qdone/pull/115)) — A `ReceiveMessage` failure in `consumer.js` leaked its concurrency accounting: `maxReturnCount` and the `listeningQrls` entry were only released on the success path, and non-`QueueDoesNotExist` errors were rethrown out of a fire-and-forget `listen()` call as unhandled rejections. Enough leaked receives pin `allowedJobs` to 0 and mark every queue as already-polled, so the worker stops receiving from all queues while the process still looks healthy. Reserves accounting up front and releases it in a `finally`, backs the queue off through the icehouse and logs (`RECEIVE_ERROR`) instead of rethrowing, adds explicit `connectionTimeout`/`requestTimeout` to the shared SQS client so a silently-dropped socket can't leave a receive pending forever, and hardens `jobExecutor.js` maintenance so a single failed visibility/delete batch call no longer aborts the run for the remaining queues. Observed in production 2026-07-22 as a synchronized five-host silent receive death following a routine idle-queue GC burst. Closes [#114](https://github.com/suredone/qdone/issues/114).

v2.2.6 (March 2026)
-----------------------

### Bug Fixes

- **Allow inline jobs to opt out of kill-after enforcement** ([#111](https://github.com/suredone/qdone/pull/111)) — Jobs that execute inline (without spawning a child process) were incorrectly subject to `--kill-after` visibility timeout capping. This adds a callback path for inline jobs to signal that kill-after should not apply, while preserving PID-based enforcement for true child-process jobs. Centralizes the enforcement decision via `shouldEnforceKillAfter` and hardens inline registration.

v2.2.5 (March 2026)
-----------------------

### Bug Fixes

- **Implement `--kill-after` enforcement in consumer/jobExecutor path** ([#110](https://github.com/suredone/qdone/pull/110)) — The `--kill-after` flag was silently ignored in the production `consumer.js`/`jobExecutor.js` code path since the v2 rewrite. Only the legacy `worker.js` path had a working implementation, meaning runaway child processes could run indefinitely. This adds visibility timeout capping (messages route to the failed queue when the deadline passes), a `registerPid()` API for callbacks to opt in to process termination (SIGTERM → SIGKILL), and execution-start-based timing so FIFO serial jobs aren't penalized for queue wait time. Includes PID validation, graceful shutdown support (`.unref()`), and 8 unit tests. Closes [#109](https://github.com/suredone/qdone/issues/109).

v2.2.4 (March 2026)
-----------------------

### Bug Fixes

- **Exclude dead/failed queues from AgeOfOldestMessage calculation** ([#106](https://github.com/suredone/qdone/pull/106)) — Dead (`_dead`) and failed (`_failed`) queue messages age indefinitely by design, polluting the `ApproximateAgeOfOldestMessage` metric when monitoring wildcard patterns like `bulk_channel_*.fifo`. The monitor now filters them out of the age computation while still including them in depth/count metrics. When a pattern itself targets dead/failed queues (e.g. `*_failed.fifo`), the filter is skipped. Also adds `--dlq-suffix` to the `monitor` CLI command. Closes [#105](https://github.com/suredone/qdone/issues/105).

v2.2.3 (March 2026)
-----------------------

### Bug Fixes

- **Fix dedup EXPIREAT receiving milliseconds instead of seconds** ([#103](https://github.com/suredone/qdone/pull/103)) — `EXPIREAT` expects Unix timestamps in seconds, but was being passed milliseconds from `Date.now()`, causing dedup keys to expire far in the future. Now correctly converts to seconds. Includes regression tests for ms/s unit mismatches.

### Maintenance

- **Consolidate dependabot security updates** ([#104](https://github.com/suredone/qdone/pull/104)) — Bump minimatch 3.1.2→3.1.5 (ReDoS fix), ajv 6.12.6→6.14.0 (CVE fix), and normalize pnpm-lock.yaml transitive deps for AWS SDK.

v2.2.2 (February 2026)
-----------------------

### Bug Fixes

- **Fix `dlq: true` default unreachable via API** ([#98](https://github.com/suredone/qdone/pull/98)) — `getOptionsWithDefaults()` used `||` to resolve `options.dlq`, which conflates `undefined` (option not passed) with explicit `false`, making the default `dlq: true` unreachable for any caller that doesn't explicitly pass it. Dynamically created queues got a fail queue but no dead queue. Switched to nullish coalescing (`??`) so `undefined` falls through to the default while explicit `false` is preserved. Fixes [#97](https://github.com/suredone/qdone/issues/97).

v2.2.1 (February 2026)
-----------------------

### Bug Fixes

- **Fix monitor crash: `ApproximateAgeOfOldestMessage` is not a valid SQS attribute** ([#94](https://github.com/suredone/qdone/pull/94)) — `ApproximateAgeOfOldestMessage` is only available as a CloudWatch metric, not via the SQS `GetQueueAttributes` API. The monitor command now fetches it from CloudWatch using `GetMetricStatisticsCommand`, matching the pattern used by `idle-queues`. Only contributing queues (those with messages) are queried to minimize CloudWatch API costs.

v2.2.0 (February 2026)
-----------------------

### New Features

- **Expose SQS message attributes to job subprocesses** ([#86](https://github.com/suredone/qdone/pull/86)) — Worker now passes SQS message attributes (e.g. `ApproximateReceiveCount`, `SentTimestamp`, custom attributes) as environment variables to child processes.
- **Add `ApproximateAgeOfOldestMessage` to monitor command** ([#85](https://github.com/suredone/qdone/pull/85)) — The `monitor` command now includes queue age metrics alongside message counts.

### Bug Fixes

- **Fix FIFO serial-execution using wrong SQS attribute name** ([#88](https://github.com/suredone/qdone/pull/88)) — FIFO serial execution was setting the wrong attribute, preventing single-concurrency group processing from working correctly.
- **Fix `validateMessageOptions` rejecting per-message `delay` option** ([#90](https://github.com/suredone/qdone/pull/90)) — The `delay` option was incorrectly rejected when passed as a per-message option in `enqueue-batch`.
- **Fix dedup tests failing without local Redis** ([#91](https://github.com/suredone/qdone/pull/91)) — `test/dedup.test.js` now uses ioredis-mock consistently, and patches ZADD GT/LT flag support missing from ioredis-mock 8.x.

### Maintenance

- Move `ioredis-mock` and `standard` to devDependencies ([#89](https://github.com/suredone/qdone/pull/89))
- Fix lint warnings (unused imports, padded block)

v2.1.1 (February 2026)
-----------------------

### Bug Fixes

- **Fix missing CommonJS build in 2.1.0 package** — The 2.1.0 release was published without the `commonjs/` build artifacts, causing `require('qdone/commonjs')` to fail with `Cannot find module`. This patch re-includes the full CJS build.

v2.1.0 (February 2026)
-----------------------

First stable v2 release. v2 has been running in production since late 2022 across 56 alpha releases.

### Bug Fixes

- **Fix QueueDoesNotExist cache invalidation for `sendMessage`** ([#70](https://github.com/suredone/qdone/pull/70)) — When SQS returns `QueueDoesNotExist` (e.g. after `idle-queues --delete` removes a queue), qdone now invalidates the stale in-memory QRL cache, recreates the queue, and retries. Previously the stale URL was retried until backoff exhaustion.
- **Fix QueueDoesNotExist cache invalidation for `sendMessageBatch`** ([#70](https://github.com/suredone/qdone/pull/70)) — Same fix applied to the batch enqueue path.
- **Fix `check` command destructuring bug** ([#71](https://github.com/suredone/qdone/pull/71)) — `checkFailQueue` and `checkQueue` were incorrectly destructuring params.
- **Add `check` to CLI help text** ([#71](https://github.com/suredone/qdone/pull/71)) — The `check` subcommand was functional but missing from `qdone --help`.

v2.0.x-alpha (2022–2026)
-------------------------

Major rewrite of qdone. All releases published under the `next` npm tag.

### Breaking Changes

- Migrated from AWS SDK v2 to AWS SDK v3 (`@aws-sdk/client-sqs`, `@aws-sdk/client-cloudwatch`)
- Converted to ES modules (`"type": "module"` in package.json). CommonJS consumers must import from `qdone/commonjs`.
- Node.js >= 16 required

### New Features

- **Scheduler system** — New `SystemMonitor`, `QueueManager`, and `JobExecutor` architecture for managing workers at scale
- **`monitor` command** ([#67](https://github.com/suredone/qdone/pull/67)) — Monitor multiple queues at once with prefix/suffix validation and FIFO support
- **`check` command** ([#62](https://github.com/suredone/qdone/pull/62)) — Verify queue configuration matches expected attributes
- **DLQ support** — Dead letter queues with `--dlq`, `--dlq-suffix`, and `--dlq-after` options
- **External deduplication** ([#61](https://github.com/suredone/qdone/pull/61), [#64](https://github.com/suredone/qdone/pull/64)) — Redis-backed dedup with return of deduplication IDs to callers
- **`--delay` option** — Delay delivery of messages by up to 900 seconds
- **`--tag` option** — Add AWS tags to queues at creation time
- **`--archive` flag** — Drain jobs to stdout
- **`--fail-delay` option** — Delay on the entire fail queue
- **Environment variable configuration** — All options configurable via env vars
- **Sentry integration** — `--sentry-dsn` option for error tracking
- **Memory control** — Configurable memory limits for workers

### Improvements

- Idle queue deletion improvements ([#66](https://github.com/suredone/qdone/pull/66)) — Including DLQ cleanup and orphan deletion
- QRL cache and load calculation fixes ([#68](https://github.com/suredone/qdone/pull/68))
- Faster worker ramp-up, allow multiple jobs from the same queue
- Improved batch message handling and shared buffer fixes

v.1.7.0
-------

### New Features

#### Added `--deduplication-id` option for enqueue ([#40](https://github.com/suredone/qdone/issues/40))

`qdone` has always set a deduplication id (using a UUID v1) when sending enqueue calls, but it looks like the aws sdk does not have adequate retry defaults set. This option lets a qdone user retry enqueue operations. For more information please see the [AWS docs for Message Deduplication ID](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/using-messagededuplicationid-property.html).

### Under the hood

- Updated aws-sdk.
- Updated locked dependencies.

v.1.6.0
-------

### New Features

#### Caching for SQS `GetQueueAttributes` calls ([#41](https://github.com/suredone/qdone/issues/41))

After switching our infrastructure to `--active-only` on jobs that have a large number of dynamic queues, we noticed that spend a lot of money on GetQueueAttributes calls. However the state of the active queues is very cacheable, especially if queues tend to have large backlogs, as ours do.

We added the following options to the `idle-queues`, and `worker` commands to be used in conjunction with `--active-only`:

- `--cache-url` that takes a `redis://...` or a `redis-cluster://` url [no default]
- `--cache-ttl-seconds` that takes a number of seconds [default `10`]
- `--cache-prefix` that defines a cache key prefix [default `qdone:`]

The presence of the `--cache-url` option will cause the worker to cache `GetQueueAttributes` for each queue for the specified ttl.


v.1.5.0
-------

### New Features

#### Added `--group-id-per-message` option for `enqueue-batch` ([#33](https://github.com/suredone/qdone/issues/33))

This option creates a new Group ID for every message in a batch, for when you want exactly once delivery, but don't care about message order.

### Bug Fixes

- Fixed ([#35](https://github.com/suredone/qdone/issues/35)) by making `idle-queues` pairing behavior work for FIFO queues as well as normal queues.


v.1.4.0
-------

### Bug Fixes

- Fixed ([#25](https://github.com/suredone/qdone/issues/25)) bug on Linux in `worker` where child processes were not getting killed after `--kill-after` timer was reached.


v.1.3.0
-------

### New Features

#### FIFO Option ([#18](https://github.com/suredone/qdone/issues/18))

Added a `--fifo` and `--group-id <string>` option to `equeue` and `enqueue-batch`
- Causes any new queues to be created as FIFO queues
- Causes the `.fifo` suffix to be appended to any queue names that do not explicitly have them
- Causes failed queues to take the form `${name}_failed.fifo`
- Any commands with the same `--group-id` will be worked on in the order they were received by SQS (see [FIFO docs](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues.html))
- If you don't set `--group-id` it defaults to a unique id per call to `qdone`, so this means messages sent by `enqueue-batch` will always be ordered as you sent them.
- There is NO option to set group id per-message in `enqueue-batch`. Adding this feature in the future will change the format of the batch input file.
- There is NO support right now for Content Deduplication, however a Unique Message Deduplication ID is generated for each command, so retry-able errors should not result in duplicate messages.

Added a `--fifo` option to `worker`
- Causes the `.fifo` suffix to be appended to any queue names that do not explicitly have them
- When wildcard names are specified (e.g. `test_*` or `*`), worker only listens to queues with a `.fifo` suffix.
- Failed queues are still only included if `--include-failed` is set.
- Regardless of how many workers you have, FIFO commands with the same `--group-id` will only be executed by one worker at a time.
- There is NO support right now for only-once processing using the Receive Request Attempt ID

#### Only Listen To Active Queues with `--active-only`

We encountered an occasional production problem where aggressively deleting idle queues can cause the loss of a message that was sent between the idle check and the delete operation. We were using `qdone idle-queues --delete --idle-for 10`, which is much more aggressive than the default of 60 minutes.

To address this, we are adding an alternate mode of operation to the worker with the new `--active-only` flag for use with wildcard (`*`) queues that does a cheap SQS API call to check whether a queue currently has waiting messages. If so, it's put into the list of queues for the current listening round. This should have the net effect of reducing the number of queues workers have to listen to (similarly to aggresive usage of `qdone idle-queues --delete`) without exposing messages to the delete race condition. For cases where idle queues still must be deleted, we recommend using a longer timeout.

### Bug Fixes

- Fixed ([#29](https://github.com/suredone/qdone/issues/29)) bug in `enqueue-batch` where SQS batches where command lines added up to > 256kb would not be split correctly and loop

### Under the hood

- Increased test coverage related to ([#29](https://github.com/suredone/qdone/issues/29))
- Added test coverage for ([#18](https://github.com/suredone/qdone/issues/18))
- Updated command line args libraries


v1.2.0 (January 5, 2018)
---------------------------

### Bug Fixes

- [#22](https://github.com/suredone/qdone/issues/22) fixes exception deleting failed queues in paired mode when fail queue does not exist


v1.1.0 (December 25, 2017)
-----------------------------

### New Features

- Add experimental support for using exports in node. Exports various functions from enqueue and worker for use from node. Doesn't change the public facing interface (which is command line only).


v1.0.0 (August 8, 2017)
--------------------------

### New Features

- There is a new command called [`idle-queues`](https://github.com/suredone/qdone#idle-queues-usage) which can identify queues that have had no activity for a specified period of time, and delete them, if desired.
- Qdone's `worker` now [allows a child process to finish running](https://github.com/suredone/qdone#shutdown-behavior) before shutting down in response to a `SIGTERM` or `SIGINT`.
- Queues are now always resolved, and the `--always-resolve` option has been removed.
- Output to non TTYs is less chatty by default, but you can get the previous behavior by using `--verbose`, or silence output in a TTY by using `--quiet`.
