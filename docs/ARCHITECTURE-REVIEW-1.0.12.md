# ReactiveCQRS architecture and latency review

Reviewed `969bb16b` (1.0.12). This is a source review. No new benchmarks, production profiles or test runs were performed. Priorities reflect how much work shares a queue, the strength of the evidence and the risk of changing behavior.

**Start by isolating query wait and removing incidental database work from query routing.** Next, make version lookup independent of listener parallelism. Both changes can be explored within the current ownership and delivery model. Defer distributed projection writers until one node's measured capacity requires them.

## What the measurements establish

The [1.0.10 handoff](HANDOFF-2026-12-22.md#verification-and-post-import-results) recorded two five-minute post-import runs at 1,000 commands/s and 100 queries/s with four projections. Warm projection p95 was 7.39–9.42 ms. During rebuild, query p99 for the projection being rebuilt was 123.27 and 433.60 ms, compared with 19.51 and 32.99 ms for commands. Warmup also showed a query spike. The retirement samples were too small for a useful p99.

These are different metrics and phases. They justify investigating query tails first. They cannot attribute the delay to a specific actor, establish a rebuild regression, or serve as current 1.0.12 measurements. Repeat on this revision with a no-rebuild control and quiet database.

## Where work waits

| Path | Serial work and possible waits |
|---|---|
| Command | Command bus → aggregate owner → event transaction → publication enqueue → optional snapshot → reply. A slow snapshot also holds the next command for this owner. |
| Live projection | Node event bus → projection mailbox → per-key version check → listener and version commit → acknowledgement. A slow projection can accumulate delivery work even after the command has returned. |
| Managed query | Singleton proxy in cluster mode → supervisor → active projection → pending grouped work → query handler. Database acquisition can occur at multiple stages. |
| Rebuild | Builder → concurrent restores → ordered page assembly → projection application. A replacement has its own actor but competes for dispatcher, database and machine capacity. |

## 1. Query routing and administrative work share a queue

**First change to prototype.** The [supervisor](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala#L958) forwards reads. During a build, [GetBuilds](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala#L1020) also calls [saved](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala#L1044), which calls `registry.builds` synchronously and selects one build. A slow registry read can hold subsequent queries before they reach the serving projection. The exception fallback only helps after the call completes. [Switching](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala#L1097) also waits for history recording after the durable switch.

Keep the authoritative switch serialized. For observational status, first check whether the builder's existing progress report contains the required durable position. Otherwise share one in-flight refresh per projection and return the last confirmed position with its age, or provide an explicit fresh-status request if the contract requires it. Ignore late replies for a previous build. Keep cleanup and purge decisions on authoritative state.

**Isolate it.** Stall only `registry.builds` during a replacement. Send `GetBuilds` followed by a normal query with an otherwise idle active projection. Compare status polling off, normal and aggressive. Record supervisor arrival-to-forward time and registry calls per second. The query should complete while the diagnostic read remains blocked.

## 2. A query can pay for writes before its timer starts

[ProjectionActor.receive](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L444) flushes grouped work before dispatching a query. [flushGroup](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L1248) drains until both collections are empty. Completing one key may make more work due. Its transaction size limit does not bound total time spent in that actor turn. The [query timer](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L465) starts afterward and stops when the handler returns, even for asynchronous replies.

This explains how a fast handler metric can coexist with slow client responses. It does not establish how often this occurs. Instrument entry before flushing, flush duration, groups and keys committed, handler time and end-to-end response time. Measure mailbox wait separately. Use correlated spans and local elapsed times across nodes. Avoid subtracting percentiles.

Preserve the visibility of earlier deliveries. Do not simply prioritize queries ahead of writes. If flush time dominates, compare smaller transaction groups and count total transactions per turn. If independent database reads dominate, pilot an opt-in reader for immutable, build-specific queries only. Require minimum-version checks, safe retirement of in-use tables and resolution of F308 before sharing a mutable cache. Avoid adding another actor to every query by default.

## 3. One parallelism setting changes two separate optimizations

[Grouping](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L1223) requires the absence of a worker pool. With more than one worker, [drain](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L824) looks up a single version before [submitting listener work](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L902). A cache miss can therefore hold the actor while workers are free. The parallel path also loses cross-key transaction grouping. A warm cache avoids many reads, so assuming one SQL query per event would overstate the cost.

**Simplify the policy.** Keep one per-key ordering and gap check. Collect ready keys and reuse the existing bulk version loader in either execution mode. Then select serial grouped commits or bounded independent worker transactions. Keep non-transactional side effects isolated. Introduce no extra grouping timer. The existing live grouping delay is opt-in.

**Measure.** Compare serial grouped, serial ungrouped and 2, 4, 8 and 16 workers with the same database pool. Test cold and warm caches, one hot aggregate and dispersed keys. Report SQL calls per 1,000 updates, worker queue wait, pool wait, commit count and event-to-visible p95/p99. Validate retry isolation, per-key order, after-commit notifications and final replay equivalence. First compare configurations available today. Prototype bulk loading only if misses are material.

## 4. Snapshot maintenance extends command latency

[AggregateOwner](../core/src/main/scala/io/reactivecqrs/core/aggregate/AggregateOwner.scala#L592) invokes [snapshotIfDue](../core/src/main/scala/io/reactivecqrs/core/aggregate/AggregateOwner.scala#L941) before finishing the command. [PostgreSQL snapshot storage](../core/src/main/scala/io/reactivecqrs/core/eventstore/PostgresEventStoreState.scala#L339) serializes state and acquires a connection for a guarded write that can wait for a row lock. This applies only to snapshot-enabled aggregates crossing their configured interval.

Compare boundary and ordinary commands separately by state size. Include the next command for the same key. Rare boundaries can disappear even from p99. First tune the interval against restore cost. If the reply is the problem, evaluate replying after durable commit and publication enqueue, before best-effort snapshot work. That still occupies the owner. Only if owner throughput also suffers, consider bounded coalescing of immutable snapshots. Preserve generation, deletion and monotonic-version checks and verify recovery after a crash between reply and snapshot.

## 5. Push filters scale with candidates, including rejected ones

[pushUpdate](../core/src/main/scala/io/reactivecqrs/core/projection/SubscribableProjectionActor.scala#L362) invokes every eligible filter of a type on the projection actor. A type shared by 10,000 listeners at 100 pushes/s implies up to one million predicate calls/s before accounting for delivery. This is an illustrative workload. Slow application filters can delay unrelated queries and writes.

Count candidates, matches and elapsed filter time by projection and type. For large, selective audiences, add an optional exact routing key such as tenant or entity ID plus a fallback bucket for arbitrary predicates. Retain the filter as the final check. Update indexes through the same admission and removal operations used by cancellation, expiry, listener termination and transfer. Compare sparse and broadcast workloads. Avoid a future or actor per listener.

## 6. Rebuild concurrency is spread over several independent pools

The [dispatcher configuration](../core/src/main/resources/reference.conf#L17), [projection workers](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala#L348) and [builder readers](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala#L193) are separate. Each parallel projection instance owns a pool. Old and replacement instances can overlap. A builder defaults to four readers and [queues up to 32 tasks](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala#L527) at that setting. It consumes futures in input order. A slow first result can delay page assembly even when later results are ready. The window bounds speculation and preserves deterministic order.

Start with a per-node capacity worksheet showing active and replacement instances, concurrent builders, pool sizes, measured connection occupancy and available PostgreSQL capacity across nodes. Thread count alone does not determine connection demand. Compare 1, 2 and 4 readers under fixed live traffic, including one long history near the beginning of a page. Measure time waiting for the front result, completed bytes waiting, page retries and live query tails. Prefer limiting concurrent builds or readers over increasing every pool. Keep ordered emission unless measured stalls justify a more complex scheduler.

## 7. Separate responsibilities without adding message hops

The strongest maintainability concern is the number of interacting states inside a single actor. The [supervisor](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala#L464) coordinates serving, initial build, replacement, bus registration, repair, deletion recovery and retirement. The first build can be both active and building. A naive split into independent actors would add races around this special case.

Extract ordinary Scala state and transition functions within the existing owner. Start with build lifecycle states for initial build, serving and replacement. Keep independent repair and retirement state separate. Represent required effects explicitly and leave actor sends, timers and database calls at the boundary. Test restart, stale reply, failed switch and overlapping retirement transitions before moving code. Apply the same approach to projection batch selection. Expect easier reasoning and testing. Claim a speedup only after measurement.

In a cluster, [singleton placement](../core/src/main/scala/io/reactivecqrs/core/cluster/Singletons.scala#L10) concentrates singletons on the oldest eligible node. A role can isolate this workload but does not partition it. Compare CPU, allocation, mailbox delay and database wait on that node versus command nodes. If it saturates independently of PostgreSQL, consider placement by whole projection before partitioning a writer. Preserve durable outbox recovery, bus acknowledgements, version guards and ownership checks.

## Validation order

1. Establish the 1.0.12 baseline with and without rebuild. Repeat the historical fixed arrival rates on an isolated database, then increase load until backlog grows. Report offered and completed rates, errors, sample counts and time to drain. Keep burst tests separate.
2. Measure supervisor wait, pre-query flush, connection acquisition, SQL and reply latency. Run the delayed registry test. Address the dominant measured contributor first.
3. Run the worker and rebuild matrices separately. Change one concurrency dimension at a time. Include snapshot boundaries and high-fan-out subscriptions only where enabled.
4. Compare at least three matched runs per candidate. Reject changes that improve throughput by silently increasing lag, skipping notifications or weakening consistency. Verify final documents and subscription versions against replay and check the outbox drains.
5. Continue the [improvement plan](IMPROVEMENT-PLAN.md) using these measurements. Keep structural refactors separate from scheduling changes so regressions are attributable.
