# ReactiveCQRS review and engineering handoff

22 December 2026 · Reviewed master at `67def0c2` against `2e5218bb`. The follow-up changes described below are local work on top of that commit, alongside separate edits already underway for 1.0.10. Preserve the existing working tree.

## Assessment

The six commits dated 21–22 December follow the original improvement plan. See the [revised plan](IMPROVEMENT-PLAN.md), [issue register](KNOWN-ISSUES.md), [archive](KNOWN-ISSUES-ARCHIVE.md) and [review guide](REVIEW-GUIDE.md). The user confirmed that no cluster has yet been deployed. All first-deployment nodes will use the current protocol. No legacy cluster support is needed.

| Commit | Scope and relation to the plan |
|---|---|
| 01cb90b7, 31fdc32c, d4e9fc6e, 6b388ca8 | F352 restore failure handling, 1.0.9 version, F353–F360 cleanup and startup work, then the review guide. F354 introduced the case-sensitive ownership problem subsequently addressed in C1. |
| 1d15cd7b | C1–C4 and P1–P2. Physical ownership, incompatible unfinished builds, confirmation of bus subscriptions, durable rollback recovery, document replacement and checked subscription updates. Includes test isolation and benchmark work. |
| 67def0c2 | Extends recovery and fault handling, adds operator visibility, isolates dispatchers, changes remote delivery and implements much of M1, B1–B5 and D1. Original D2 maps largely to A3/A4. C8 covers part of P5. Host integration, deployment checks and several acceptance measurements remain. |

## Follow-up changes and remaining checks

1. **Deleted documents after rollback.** [Projections.scala](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala) now keeps the catch-up marker after a refused deletion sweep. Surviving aggregates still reconcile. Purge stays blocked and the operator sees `ReplacementRequired`. Run `RebuildProjection` and verify the switch. Until then old documents can still be visible. The regression scenario restarts the supervisor, checks the marker and replaces the projection.
2. **Cluster handover.** [ClusterProcesses](../examples/src/test/scala/io/reactivecqrs/examples/e2/ClusterProcesses.scala) passed with an orderly leave and with an abrupt loss of the oldest of three independent JVMs. A command at handover was the final write. Both surviving nodes observed version 3 and a drained outbox. The two-second application query can return empty before the replacement poller starts. The test retries only the query. Exercise non-seed failure, partitions, healing and reference delivery during squash on separate hosts next.
3. **Rebuild liveness and memory.** [ProjectionBuilder](../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala) has a bounded initial bulk read window, ordered consumption, per-result timeout, interruption and page retry. Verify driver-level deadlines separately for non-interruptible reads, listing and continuation reads. Concurrent large roots may overshoot the estimated page size. Preserve B2 generation, squash, type and undo invariants.
4. **Outbox fairness.** [readOutbox](../core/src/main/scala/io/reactivecqrs/core/eventstore/PostgresEventStoreState.scala) keeps the oldest sample and alternates the extra sample between newest and forward keyset reads. A fixed endpoint permits wraparound despite continuous writes. The poller retains one previous poll for retry timing. A restart resets the cursor. Measure per-key delay with a saturated retry budget and frequent restarts.
5. **Further coverage.** Crash C2 between abandonment and replacement and verify service from a separate active build. For D100 test over 1,000 keys with a late conflict, parallel writers, cache eviction and after-commit effects. Confirm no writes or acknowledgements escape rollback. Keep live creates, repeated keys and small groups sequential. All-new replay groups now have [batched inserts and late-conflict coverage](perf/postgres-speed-1.0.12.md).

## Results and limits

- [Projection report](perf/projection-updates-1.0.9.md) and [samples](perf/projection-updates-1.0.9.csv). In the original short open-loop comparison at 4,000/s, state commit p95 fell from 250.13 to 36.99 ms and event p95 from 190.60 to 130.96 ms. P1 removed 2,400 preliminary reads. P2 cut subscription statements to about 42–64. Large unchanged payloads still cost serialization. The event result at 2,000/s was noisy. The original 554 ms burst measured backlog.
- [208 build timings](perf/projection-rebuilds-1.0.9.csv). The initial 21% event regression disappeared after warmup and reversed execution order. Warm medians were 361 → 354 ms and 338 → 341.5 ms. The checked driver required 2,000 inserts and zero relevant updates per build. No production fix was justified. The exact historical timing cause is unknown.
- [Sustained report](perf/sustained-1.0.9.md). S1 reduced WAL per command by roughly 5–6%. Repeated p95 values varied beyond the plan's 10% criterion. Repeat on controlled hardware before attributing latency gains. Separate new-table settings from upgrades to existing tables.
- Latest follow-up verification passed **932 tests** across core (499), testdomain (323) and examples (110). The local log is `target/follow-up-full.log`. New tests reproduced a lost middle delivery, a duplicated retry on sample rotation, a stalled reader and premature completion after refused deletion. The earlier ephemeral test's three original SQL writes could not be attributed. CommonSpec now awaits shutdown and the assertion captures SQL prefixes and threads.
- See [local recovery and load validation](perf/recovery-1.0.10.md). Production cluster deployment has not started. The tests use disposable schemas. No host configuration or Neula data was changed.

## Neula listener review

Source inspection of the sibling `neula-server-2.0` checkout identified two distinct profiles. No representative workload trace or dedicated host performance fixture was available for timing these listeners.

- `BusinessEntityProjection.scala` uses 16 parallel workers. `BusinessEntitySearchView.businessEntityUpdated` examines a batch, makes one insert, update or deletion, and invalidates the report cache. Benchmark its custom SQL, cache refill races and write contention by key. Folding again at the framework level is unlikely to remove the main write.
- `FlowEngine.scala` selects parallelism from configuration. Its flow listener uses `noDBSession`, filters materialized events and dispatches commands per event. Measure fan-out, command latency and duplicate handling under retry. A grouped database version update cannot make those external effects atomic. Keep those semantics unchanged.
- Capture redacted distributions of event sizes, history lengths, key skew and per-listener time on an authorized host. Replay on a disposable database with external effects isolated. Compare 1, 2, 4, 8 and 16 workers before changing defaults.

## Remaining roadmap

- **M1, S1, A6, B4/B5** — repeat sustained load on three nodes with realistic documents, skew, query traffic and live rebuilds. Measure heap, GC, pool wait, WAL, queue age, p99 during locked projection tables and five-million-row retirement. Check the host pool against the new dispatchers and restore workers (64 connections at defaults). Test fairness across full builds and repairs, including cluster-wide capacity if placement changes.
- **O1–O5** — verify host wiring of Operations on every node, problem codes and playbooks in both languages, update preview and history on a restored copy. Distinguish pending recovery, failed cleanup and completed switches. Neula integration is outside this repository.
- **A2–A5, D3** — test role placement and failover, the node-loss poll on a real network, local versus sharded owners, snapshot costs and reference delivery thresholds. Measure remote bytes, serialization CPU, database rereads and command p99. Require evidence before lowering thresholds or distributing singletons.
- **P3–P5** — opt-in folding only where intermediate effects are unnecessary. Compare one grouped writer with 2/4/8 workers and bulk version reads. Parallel listeners currently miss P2. Verify poison-event isolation versus outage backoff, ordering and side effects.
- **A7, A8, A1** — resolve F308 before adding concurrent cached readers. Consider bus partitioning only after profiling saturation. Multiple writers require independent document ownership and proven ordering, replay, recovery and cutover. Review F238 and the F346 policy decision separately.

## Reproduction and change discipline

Use JDK 25, sbt 1.11.7, a dedicated local PostgreSQL test database and an existing writable C:/tmp on this machine. Check the [review guide](REVIEW-GUIDE.md) for setup. Run the suites sequentially, then run isolated benchmarks separately using the commands in the linked reports.

```powershell
git log --oneline 2e5218bb..67def0c2
git diff --stat 2e5218bb 67def0c2
sbt -J-Djdk.net.unixdomain.tmpdir=C:/tmp "api/test" "testkit/test" "core/test" "testdomain/test" "examples/test" "bench/test"
sbt -J-Djdk.net.unixdomain.tmpdir=C:/tmp "set examples / Test / run / fork := true" "examples/Test/runMain io.reactivecqrs.examples.e2.ClusterProcesses" "examples/Test/runMain io.reactivecqrs.examples.e2.ClusterProcesses loss"
```

Start fixes with a failing test. Exercise PostgreSQL and memory store contracts. Update both book languages, changelog and issue records with user-visible changes. Check current numbering before allocating IDs. Preserve independent rollback paths and never discard ambiguous ownership records automatically.
