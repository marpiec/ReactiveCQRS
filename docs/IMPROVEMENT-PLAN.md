# ReactiveCQRS 1.0.9 improvement plan

**Review draft · 21 December 2026 · base commit `6b388ca8`**

This plan covers all findings from the correctness, runtime, rebuild and architecture reviews. The first release decision is whether the two reproduced defects are safe to ship after upgrade testing. The next decision is whether each SQL optimization earns its place independently. Larger changes to cluster coordination, scheduling and projection partitioning have separate acceptance criteria.

## Current state

- **Implemented locally** — C1, C2, C3 (confirmed adds; fault tests on several nodes outstanding), C4, P1 and P2. Regression tests reproduced data loss, stale state, a startup failure on duplicate claims and unavailability on context rebuild failure. The performance work includes a fixed-arrival benchmark and tests for rollback and cache consistency.
- **Baseline complete** — measured live events, live state replacement and managed builds after those fixes, before performance changes. Results appear below.
- **Proposed** — the other improvements remain separate. See [measurements and limitations](perf/projection-updates-1.0.9.md) for before-and-after results.

## Priority and dependencies

| Order | Work | Why now | Depends on |
|---|---|---|---|
| 1 | C1–C2 · Validate the two fixes | Prevent table loss and stale read models | Existing regression tests |
| 2 | C3–C4 · Reliable cluster handover and rollback | Avoid silent missed updates during a deployment | Durable build identity |
| 3 | M1 · Repeatable measurements | Separate command response, projection freshness and query availability | Baseline captured |
| 4 | P1–P2 · Full replacement and subscription batching | Remove repeated SQL from existing applications | M1 and independent correctness tests |
| 5 | P3–P5 · Listener folding, live concurrency and failure handling | Reduce repeated writes without changing listener semantics | M1, then measure against P1–P2 |
| 6 | B1–B5 · Bound rebuilds, optimize reads and isolate cleanup | Keep production responsive during upgrades | C1–C2 and M1 |
| 7 | D1–D3 · Outbox, transport and command path | Preserve throughput under failure and across nodes | M1 and cluster fault tests |
| 8 | A1 · Partition a projection only if still necessary | Remove a measured single-writer ceiling | All lower-risk options measured first |

C3–C4 are independent of implementing P1–P2. They should be resolved before claiming uninterrupted rolling upgrades. The order above expresses risk and dependencies, not a requirement to bundle every change in one release.

## Baseline and evidence

The 21 December baseline used JDK 25, local PostgreSQL, the forked 2 GiB benchmark JVM and a fresh schema per workload. Eight concurrent callers issued one command at a time across 800 counters. After warmup, each workload ran seven bursts of 2,400 commands. The table shows medians of the seven burst percentiles. Projection delay runs from submission to the serving listener's after-commit callback. It excludes query, network and UI time. **These closed-loop bursts measure queue buildup, not an individual event's processing cost.** Use the fixed-rate measurements below to compare P1 and P2.

| Current library | Command p95 | Projection p95 | Projection p99 | SQL executions per burst, median |
|---|---:|---:|---:|---:|
| Event listener, one read and mutation per increment | 1.48 ms | 554.24 ms | 563.56 ms | 9,676 |
| State listener, complete document replacement | 1.42 ms | 574.88 ms | 582.94 ms | 9,677 |

Each burst executed 2,400 event appends, 2,400 document reads, 2,400 document writes and 2,400 subscription updates. The remaining calls include outbox cleanup and measurement queries. ScalikeJDBC counts executions at the client. A JDBC batch may execute many row operations and a stored procedure may run additional SQL internally.

| Managed rebuild, 1,000 counters × 20 events, four restoration threads | Warm runs in ms | Median |
|---|---|---:|
| Events, folded per counter during replay | 423, 400, 419, 417 | 418 ms |
| State, no snapshots | 920, 943, 842, 885 | 902.5 ms |

The event benchmark folds historical increments during replay and applies live increments individually. The state build inserts new documents, so it is a useful control for P1. The local baseline files are `target/PerfEvents.scala`, `target/PerfState.scala` and `target/before.log`. They are temporary and can disappear on a clean build. Preserve the drivers and results before cleaning.

Earlier experiments support the hypotheses below. They used different runs and must stay separate from the final before-and-after results.

- Folding 19 increments and a creation into one insert per counter reduced document SQL from 39,000 to 1,000 and improved median rebuild time about 9.3×. Live p95 fell from 410 to 18.5 ms on eight hot keys. With 800 keys there was no consistent gain.
- A direct replacement experiment reduced state p95 from 529 to 376 ms. It bypassed the production cache implementation.
- For 3,000 existing subscription rows, JDBC batches were 4.0× faster at 100 rows per transaction and 8.2× at 1,000 in an isolated SQL test. A deliberately stale row rolled back the group. These ratios apply only to that SQL operation.
- Four live workers reduced event p95 from 420 to 233 ms in separate JVMs. Four state restorers achieved about 1.84× the throughput of one in the earlier state experiment. Both results depend on database capacity and workload.

## Correctness and recovery

### C1. Enforce one owner per physical table or sequence

**Implemented locally.** [ProjectionRegistry.scala](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionRegistry.scala) · F353, F354 and F203.

A new build could drop a populated relation because PostgreSQL treats unquoted ASCII identifiers differing only by case as the same object. Even identical spellings allowed two owners to claim it and one to drop it on retirement.

F361 normalizes new names and serializes claims by physical name. It checks all owners before cleanup even without a unique index. Repeating the same owner's claim is safe. A conflict names both projections and build numbers. Retirement preserves relations claimed by other builds. Orphan cleanup holds a registry lock while waiting up to two seconds for the relation lock, briefly blocking new registrations.

**Upgrade review.** Legacy duplicates trigger a warning during schema initialization. Ownership checks stay active and startup retries index creation on the next run. Only conflicting claims are refused. To investigate a warning, use the following optional read-only query. Verify the actual owners before repairing metadata.

```sql
SELECT lower(object_name COLLATE "C") AS physical_name,
       array_agg(format('%s build %s (%s)', name, build, object_name)) AS claims
FROM projection_build_objects
GROUP BY 1
HAVING count(*) > 1;
```

Test concurrent first claims, repeated same-owner claims, a table versus a sequence, startup with conflicting legacy rows, orphan cleanup racing a claim and retiring the losing build. Verify the original data survives. Check schema search paths and lock wait times. Test mixed old/new binaries before rolling out the unique index because older code uses conflict-ignore semantics. If coexistence is unsafe, coordinate the upgrade and keep cleanup disabled or suspended through the transition. The existing `dropOrphans` flag alone does not disable fresh-build cleanup.

### C2. Invalidate incompatible unfinished builds

**Implemented locally, F362.** [Projections.scala](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala) · D63.

Reconciliation compares event versions. A new interpretation of an unchanged event can leave a document stale forever after a mid-build upgrade. Compare recorded context versions for state-consuming listeners before resuming. Abandon the incompatible build, reserve its objects until the instance stops and rebuild from the beginning. Keep a distinct active instance available. Clear the first build's active and building pointers atomically when abandoning it.

The reproduced test now returns the new title. A failed context rebuild leaves a separate active build serving and logs the failure for the next startup. Without a usable active build the supervisor retries, reporting the cause. Extend testing to a partially completed shadow build, crash between abandonment and replacement, missing context metadata and rolling downgrade.

### C3. Confirm subscription changes on every live bus

**Implemented locally, F364; fault tests outstanding.** The bus answers `SubscriptionsAdded`; the supervisor tracks confirmation per instance and bus, resends every `restartAfter`, and holds the build's slot, the removal of replaced instances and the switch until every bus confirmed or ended. No build identity or generation is carried: an add is idempotent and names its instances, and a stale answer names instances that are gone. Old nodes are not handled, as no cluster is deployed. Not done: the tests with dropped, delayed and duplicate messages on two and three nodes, a singleton handover and a healed partition listed below; a bus whose own question (`GetSubscriptionRequests`) loses its answer was not examined.

Original proposal: [EventsBusActor.scala](../core/src/main/scala/io/reactivecqrs/core/eventbus/EventsBusActor.scala) and the projection supervisor.

A lost remote add can leave a bus unaware of the replacement while the old subscriber is removed. Later events can be acknowledged without updating that projection. A lost removal reply can keep the retired instance alive.

Use idempotent installation and removal messages carrying a build identity and generation. Track acknowledgement per bus, retry with bounded backoff, ignore stale responses and re-register on bus replacement. Establish coverage before the final reconciliation and keep the old subscriber until the replacement is confirmed. Define join, departure and unreachable-member behavior without silently declaring success on timeout. Preserve the outbox when coverage is uncertain. Add serializer compatibility tests and a mixed-version rollout strategy before enforcing new messages. Extend `FramesOf100Spec`. The singleton may be on the oldest node. Continue speaking the existing protocol until every required participant supports confirmation, or defer the switch and report why.

Test two and three nodes with dropped, delayed and duplicate messages, singleton handover, a bus joining during reconciliation and a partition healing after switch. For a final event followed by no later traffic, compare the live document with a clean replay and verify outbox retention until safe.

### C4. Persist rollback catch-up

**Implemented locally, F363, F311 and F313.** The obligation is the line `catch-up` of the projection's pending targets, written before the abandon is committed and removed when the catch-up ends or another build switches in. A permanent delete leaves the subscription rows that are behind the aggregate's last version, and the catch-up first clears the aggregates the store no longer has (`clearForRebuild`). A purge is refused while a catch-up is owed or runs, and chunks skip purged aggregates. Four regression tests failed without the fixes.

Still open: the line is not tied to a build number (it applies to whichever build is active), a node of 1.0.8 or older drops it when it saves targeted rebuilds, and a projection without `clearForRebuild` only gets a warning.

Crash after abandonment, midway through catch-up and before clearing the marker. Verify quiet aggregates recover without another command. Retry must be idempotent. Include concurrent targeted repairs and a second rollback.

## Measurement and live updates

### M1. Make end-to-end measurements reproducible

Run [ProjectionUpdates](../bench/src/main/scala/io/reactivecqrs/bench/ProjectionUpdates.scala) with fixed arrivals at 2,000 and 4,000 commands per second. Submit without waiting for replies. Report scheduler lateness and command and commit percentiles separately. Extend these short samples with sustained load and query, push and retirement timings before making production predictions.

Expose low-cardinality metrics for actor queue delay, events and keys per transaction, version reads and writes, retries, batch fallback, pool waits, outbox age and build phase duration. Include the time from switch to complete retirement. Avoid aggregate IDs, users or document contents in metric labels.

### P1. Skip the old document read on complete replacement

**Implemented locally.** [PostgresDocumentStore.scala](../core/src/main/scala/io/reactivecqrs/core/documentstore/PostgresDocumentStore.scala) · F16 and F21.

A full replacement compares the incoming JSONB in the UPDATE on a cache miss. Equal values reuse the existing stored body, which avoids rewriting large TOAST values. An equal cache hit still uses a version-checked fast path. Every successful overwrite increments the row version, including identical content. Missing rows, cache publication and read-modify-write locking retain their contracts.

Regression tests cover the missing preliminary read, stale cache, unchanged content, missing keys and version increments. The benchmark includes changed and unchanged 128 KiB documents and measures WAL. Check cache hit rates and production document distributions separately.

**Acceptance.** In the no-cache state workload, remove 2,400 preliminary SELECTs per burst. Compare p95, p99, command throughput and stored document versions. The event read-modify-write workload is a control.

### P2. Batch subscription writes inside the listener transaction

**Implemented locally, D100.** [ProjectionActor.scala](../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala) and [SubscriptionsState.scala](../core/src/main/scala/io/reactivecqrs/core/projection/SubscriptionsState.scala) · D61, F18, F77 and F115.

For groups of at least eight distinct existing keys, the PostgreSQL store executes an UPDATE from a VALUES list, up to 1,000 changes per statement. Apply listeners in order before advancing the group. Sort keys and explicitly order the row locks in the query. This reduces subscription lock inversions but cannot prevent deadlocks in host listener SQL. Smaller groups, inserts, dependent moves and nontransactional listeners keep the sequential path. Custom stores implementing the base trait retain per-key advancement. Listeners should not depend on observing another key's intermediate subscription row in the same transaction.

Bind the original subscriber, kind, aggregate and expected version for every row. Require exactly one affected row per update. Unknown or failed row counts must roll back the entire listener transaction. Invalidate uncertain cache entries, preserve the transaction-local version overlay and publish cache changes only after commit. Keep recovery through the existing per-key path after rollback. Never acknowledge a rolled-back group.

Test a stale middle row, conflicting writers, duplicate keys, mixed kinds, inserts followed by updates, listener exceptions, deferred side effects, stale cache eviction and rollback of actual document writes. Verify memory and custom implementations, parallel workers and fresh and resumed builds.

**Acceptance.** Reduce JDBC executions for eligible groups while preserving row counts, version ordering, acknowledgements and retry behavior. Report actual group sizes and end-to-end results separately from the isolated SQL experiment. An update-only first stage should not be credited with faster insert-only rebuilds.

### P3. Fold suitable document changes once per batch

The current counter listener writes once per event. Offer an opt-in example or helper that loads one document, folds events in version order and persists the final value. Start with high-reuse host projections. Preserve intermediate observations, cross-document dependencies, delete/recreate boundaries, pushes and revision semantics wherever required. No transparent global coalescing.

Test random chunk boundaries, replay versus live equality, duplicate delivery, retries and undo. Compare eight hot keys with 800 dispersed keys. Confirm actual host listeners can use the optimization before projecting any Neula savings.

### P4. Tune parallelism by workload

Parallel workers serialize work per subscription key but disable grouped version reads and grouped transactions. Profile one, two, four and eight workers under cold and warm caches. Keep listeners thread-safe and test shared document conflicts. Consider bounded scheduling with bulk version loads and groups of independent keys. Track total worker threads across both active and replacement instances. Do not raise defaults from one short test.

### P5. Limit retry amplification

A group failure can trigger immediate one-by-one execution of every member. Distinguish a transient database outage from a deterministic bad listener. Back off bounded transactional groups during outages and isolate deterministic failures by splitting when safe. Preserve per-key ordering, failure records and after-commit effects. Test one poison event in a large group, exhausted connections and recovery without a retry storm.

## Rebuild architecture

### B1. Budget retained aggregate states

State-only chunk items can carry a large root while reporting zero event bytes. Bound retained states across current pages, pending long reads, ready chunks and in-flight work. Track shared references carefully. Prefer a low-cost size estimate plus a count cap over serializing every root just to measure it. Allow a single oversized item to make progress with a visible warning. Test large state-only and mixed listeners under a fixed heap and record peak live memory, GC pauses and throughput.

### B2. Eliminate redundant point reads

The state probe executed 1,000 generation/type reads, 1,000 history reads and 1,000 post-read squash checks for 1,000 listed aggregates. [AggregateRestorer.scala](../core/src/main/scala/io/reactivecqrs/core/aggregate/AggregateRestorer.scala) and [PostgresEventStoreState.scala](../core/src/main/scala/io/reactivecqrs/core/eventstore/PostgresEventStoreState.scala) are the starting points.

Create a build-specific path that reuses validated listing metadata or checks it in bulk. Preserve owner checks, historical type safety, snapshots, duplicate chains and undo. Batch post-read squash validation only when it preserves D51 under concurrent changes. For short event histories, evaluate bounded multi-aggregate reads ordered by aggregate ID and version with listed upper bounds. Preserve missing-version detection, metadata and byte limits. Profile the window query for large events before changing it.

Test sparse and dense histories, concurrent squash, permanent deletion, rewrite, missing events and long duplicate chains. Compare SQL plans, rows scanned, time, memory and exact replay output.

### B3. Replace slowest-worker barriers with bounded ordered reads

[ProjectionBuilder.scala](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala) waits for every restore in a group before submitting the next group. One large history can idle the remaining workers. Use a bounded queue and emit in the required order. Checkpoint only a contiguous applied prefix. Enforce query timeouts and cancellation. Test one slow aggregate among many small ones, failed reads, restart and stable listener-type ordering. Implement B1 before allowing more completed work to accumulate.

### B4. Share a resource budget across replay paths

Full build slots are local to a runtime. Targeted builds and rollback catch-up start directly. Account for all three and reserve pool and dispatcher capacity for commands and active projections. Give small repairs fair access. Start with observable local limits, then decide whether the deployment needs cluster-wide coordination. Throttle using sustained connection waits, oldest event age and command p99. Test one, two and four concurrent builds with sustained live writes and queries.

### B5. Move retirement off the query supervisor

The supervisor loops over subscription deletes, drops relations and checks orphans while queries wait. F217 and F305 remain relevant even with 10,000-row transactions. Use a durable cleanup worker, bounded lock waits and keyset progress. Fence cleanup by immutable build identity and recheck ownership before destructive work. Avoid rescanning deleted rows and avoid long cache-wide locks. Test a read lock held on the retired table, worker restart, reused names and simultaneous upgrades. Measure query p99 through retirement, time to reclaim space and vacuum impact.

## Delivery, command path and longer-term architecture

### D1. Make outbox recovery fair and observable

F122 and F260 are closed. Their fixes bound tracked aggregates and include a newest sample alongside the oldest. See the [archived mechanisms](KNOWN-ISSUES-ARCHIVE.md) before redesigning the poller. F300 remains open. A timed-out scan can overlap its replacement. Grouping still scans the backlog and a saturated newest sample can leave middle rows waiting. The shared delete executor also has an unbounded queue.

Measure real oldest age, sampled versus actual backlog, scan duration, pending deletion depth and query cancellation. Compare a rotating cursor with a compact per-aggregate retry queue. Bound pending deletion work without losing durable outbox coverage. Test a stopped subscriber, a healthy subscriber with a lost middle delivery, a blocked delete and an hour of backlog followed by sustained writes. Require eventual delivery for every eligible aggregate and bounded recovery work.

### D2. Reduce remote serialization and charge every part

[EventsBusActor.scala](../core/src/main/scala/io/reactivecqrs/core/eventbus/EventsBusActor.scala) measures remote states on its single thread before transport serializes them again. Multipart state-plus-events messages charge one state at admission and send it repeatedly. Profile F331, compute the cost of all parts before admission and pace large deliveries without starving individual oversized items. Consider reusing immutable encodings only where the serializer and actor references permit it. Use events-only listeners where state is unnecessary.

Test realistic message sizes, a state near the frame limit, gaps, re-publication, slow remote subscribers and old frame compatibility. Record bus CPU, serialization calls, bytes actually sent and per-subscriber queue growth.

### D3. Measure owner restore, snapshots and contention

Separate cold restores, warm commands, due snapshots, owner eviction and shared-owner generation checks. Benchmark representative histories with and without snapshots. Compare local and sharded ownership under concurrent commands and node movement. Preserve the optimistic store guard and generation checks. Change snapshot intervals, owner lifetime or routing only with measured improvements to tail latency and memory.

### A1. Partition projection writers only after profiling

If a singleton remains saturated after P1–P5, prototype partitioning by an independent document ownership key. A single aggregate ID is insufficient when different aggregates update the same document. Preserve ordering, version checks, failure recovery, coordinated cutover and push subscriptions. Require a demonstrated throughput ceiling and a partition-safe host projection before committing to this architecture.

## Verification and release

1. Preserve and rerun the same drivers on the baseline, P1 alone, then P1 plus P2. Use the event workload to isolate subscription savings. If results interact, run P2 alone as well. Alternate order across fresh JVMs to control warmup and machine drift.
2. Check each resulting document, persisted subscription version, failure count and drained outbox. Compare a live model with a fresh replay. Report failed and excluded samples. Count database rows separately from JDBC executions.
3. Run focused regression suites and the core, testdomain and examples suites sequentially. Check compilation warnings, schema initialization on a populated database and restart after interruption.
4. Add sustained load and two-node failover before making production capacity claims. Include realistic documents, indexes, network latency, key skew, cache ratios and query traffic. Report p50/p95/p99, throughput, backlog, heap, GC, pool wait, WAL and lock time.
5. Keep changes independently reversible. Revert a performance path if it compromises atomicity or correctness, or simply transfers unacceptable cost to reads, WAL or other workloads. For C1, review old binary compatibility before rollback. Never automatically discard duplicate ownership rows or remove the ownership index as part of a routine rollback.

## Decisions for review

- Preserve legacy metadata and warn on ambiguity. Reject conflicting claims without blocking schema initialization. Test mixed binaries on a restored database.
- Keep the server-side comparison for P1 under review on hosts with large unchanged documents.
- Start P2 with existing distinct keys. Add batched inserts after proving uniqueness, conflict handling and driver row-count semantics.
- Keep host-specific folding opt-in and defer distributed writers until a remaining bottleneck is demonstrated.

Related material includes the [review guide](REVIEW-GUIDE.md), [architecture](ARCHITECTURE.md), [known issues](KNOWN-ISSUES.md), [archive](KNOWN-ISSUES-ARCHIVE.md) and [scaling measurements](SCALING.md).
