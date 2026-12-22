# ReactiveCQRS 1.0.11 review

**Recommendation — retain F403–F406 and close the handover gaps before release.** The most consequential risk is that a subscriber can end a forced switch displaying older state than the projection has already delivered. Start with a deterministic test of that interleaving.

Reviewed `67def0c2..1677ddb5`, covering the implementation in `4d5e1898` and version change in `1677ddb5`. This is a static review of source and tests. The scenarios below are proposed reproductions. No tests or benchmarks were run for this review. Source line numbers refer to `1677ddb5`.

See the [improvement plan](IMPROVEMENT-PLAN.md), [implementation plan](IMPLEMENTATION-PLAN.md) and [issue archive](KNOWN-ISSUES-ARCHIVE.md). The priorities below apply to this review only.

## What to keep

| Change | Assessment |
|---|---|
| F403 — large outboxes | Keep the oldest and newest windows and the incremental walk through the middle. Fixing the upper event ID at the start of each walk lets it finish under continuous writes. Measure how often visited rows actually get a retry. |
| F404 — stalled rebuilds | Keep the bounded executor, aggregate-specific diagnostics and increasing timeout. Verify that a blocked database operation eventually releases its worker. |
| F405 — refused deletion sweeps | Keep the distinction between an outstanding cleanup problem and a failed build. Verify that operators can still discover the risk while the affected model serves reads during a long replacement. |
| F406 — projection switches | Keep the subscription transfer and per-bus drain. The normal path gives the predecessor time to finish committed work. Forced takeover needs a separate ordering guarantee. |

The owner confirmed that no earlier cluster deployment exists. Protocol changes can target a single version across all nodes. Keep serialization coverage for messages that cross nodes.

## Release findings

### 1. Forced takeover can deliver stale state last

**High priority · F406** · [Buffer and stop logic](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L163) · [Supervisor removal deadline](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala#L1157)

The normal path waits for predecessor termination. When the deadline expires or the buffer reaches 10,000 updates, `endHandover` sends `StopPushing` and immediately calls `pushHeld`. Sending the stop request leaves a window in which the predecessor can still push.

1. The predecessor has an update for version 101 queued ahead of the stop request.
2. The successor reaches a limit and flushes through version 105.
3. The predecessor resumes and sends version 101 before processing the stop request.

The subscriber can finish at 101. Duplicate delivery is already documented, but the [F406 archive entry](KNOWN-ISSUES-ARCHIVE.md) also promises that the newest update arrives last.

**Test first.** In `SubscribablePushSpec`, hold the predecessor behind a barrier with an older update queued. Trigger the deadline and buffer limit in separate cases. Release the predecessor after the successor begins takeover. Observe the listener's complete sequence. The existing timeout scenario sends the late update after takeover, which misses work already queued ahead of the stop.

**Recommendation.** Acknowledge that the predecessor has stopped producing pushes before a cooperative flush. An acknowledgement alone cannot order messages already in flight from two different senders to a remote listener. If newest-last ordering is required across nodes, use a single ordered delivery path or a generation check at the receiver. For an unresponsive predecessor, bound the wait and explicitly signal that a refresh is needed if ordering cannot be guaranteed.

**Acceptance.** Cover local and remote listeners, a stalled predecessor and two consecutive replacements. The listener must either retain the newest state or receive an explicit resynchronization signal within a bounded time.

### 2. A pending renewal can receive no answer

**High priority · F406 / F133** · [Transfer processing](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L147) · [Renewal handling](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L300)

Before the snapshot arrives, the successor records unknown renewals as subscription ID and listener pairs. If the subscription expired on the predecessor, the snapshot omits it. Processing the snapshot sets `received` to true. The fallback in `pushHeld` then skips the unresolved renewal. The listener can miss updates until it renews again.

**Test first.** Use the delayed transfer fixture in `SubscribablePushSpec`. Renew an absent ID, then complete a successful transfer of unrelated subscriptions. Expect one `ProjectionSubscriptionsCancelled` for the missing ID without issuing another renewal. Repeat with an ID owned by a different listener and with a valid subscription recreated locally before transfer.

**Recommendation.** Reconcile pending pairs against the final live subscriptions after merging the snapshot. Renew matching owners, notify unmatched requesters and clear resolved entries. Respect explicit cancellations and avoid duplicate notifications. A foreign renewal must never extend the owner's lease.

### 3. Transferred subscriptions bypass the capacity limit

**Medium priority · F406 / F216** · [Transfer path](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L147) · [Normal admission](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L220) · [Shared insertion](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L252)

The successor accepts new registrations before receiving the snapshot. Only normal registration checks `MaxSubscriptions`. Transferring 100,000 distinct subscriptions after accepting 5,000 new ones leaves 105,000 live entries. Pending renewal and cancellation sets also have no explicit size limit during the transfer window.

**Test first.** Fill the predecessor to the limit, delay transfer and accept one distinct subscription on the successor. Verify the cap, the rejected listener's notification and replacement of an existing ID at capacity. A small injectable test limit would keep this test inexpensive.

**Recommendation.** Centralize admission before modifying any subscription index or listener watch. Preserve already acknowledged registrations, choose a deterministic overflow policy and notify every rejected listener. Bound pending requests with an explicit recovery response. Never silently discard a cancellation that would allow a transferred subscription to reappear.

## Recovery and performance follow-up

### 4. A timeout can leave every restore worker occupied

**Medium priority · F404 · conditional on driver behavior** · [Executor](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala#L194) · [Read and cancellation](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala#L529)

`Future.cancel(true)` requests interruption. A JDBC operation that ignores it can retain the worker and connection. With one reader, the next request can time out in the queue before it starts. With several readers, the same condition requires all slots to be occupied. The default wait can grow from 2 to 128 minutes per attempt.

**Test first.** In `ProjectionBuilderSpec`, occupy all slots with reads that ignore interrupts until a test latch opens. Record which attempts actually start. Verify bounded thread count, accurate status during starvation and successful progress after release. Release the latch in cleanup.

**Recommendation.** Audit effective connection acquisition, statement and socket timeouts on the actual restore path. Exercise a stalled database call in an isolated integration test. Distinguish time spent queued from time spent reading so an aggregate that never started is not blamed for a slow query. Keep the fixed pool to avoid accumulating abandoned workers.

### 5. Outbox tracking may create allocation pressure

**Medium priority · F403 · unmeasured hypothesis** · [Poller tracking](../core/src/main/scala/io/reactivecqrs/core/delivery/OutboxPollerActor.scala#L112) · [PostgreSQL walk](../core/src/main/scala/io/reactivecqrs/core/eventstore/PostgresEventStoreState.scala#L970)

Each successful poll combines `passedBy` and `memory`, removes IDs returned by the current read and filters the remainder by retry age. The default end windows can include 150,000 aggregates before the middle walk. Retained history also depends on retry duration and turnover. Source inspection alone does not establish a regression.

**Benchmark before changing the implementation.**

1. Compare `67def0c2` and `1677ddb5` on the same isolated PostgreSQL snapshot, JVM, heap and poll settings. Avoid imports and unrelated database workloads. Warm up and repeat each case at least three times.
2. Seed 200,000, 500,000 and 1,000,000 distinct waiting aggregates. Include a skewed case with many rows per aggregate. Keep the oldest subscriber unavailable and mark recoverable deliveries in the middle.
3. Run a static backlog and a fixed-rate stream of new writes. Observe at least one full walk and one retry retention interval. Record the actual elapsed time and offered rate.
4. Report allocation per poll, retained heap, GC pauses, poll p50/p95, database read time, rows scanned, republications per second and time until each marked aggregate is republished. Count markers still waiting at the end. A cursor passing an ID does not prove that the retry budget admitted it.
5. If map maintenance dominates, evaluate incremental expiry and removal against the same workload. Preserve retry spacing and verify that oldest, middle and newest deliveries all progress.

## Suggested execution order

1. Reproduce findings 1–3 separately before changing production code. Keep each failing test with its fix.
2. Run `SubscribablePushSpec`, `ProjectionsSpec`, `EventsBusActorSpec` and `ClusterSerializationSpec`. Extend serialization coverage for any new wire messages. On this Windows host use `-J-Djdk.net.unixdomain.tmpdir=C:/tmp` with sbt for cluster suites.
3. Verify F404 with `ProjectionBuilderSpec` and F405 with `OperationsSpec` and `ProjectionsSpec`. Check the status while a replacement is deliberately held and after it switches.
4. Run `OutboxPollerActorSpec` and `PostgresEventStoreStateSpec`, then record the benchmark comparison. Keep correctness results separate from timing results.
5. Run the full suite on the final revision. For user-visible changes, update the English and Polish books, changelog and known issues in the same commit.
