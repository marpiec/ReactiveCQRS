# PostgreSQL replay and command performance on 1.0.12

The largest improvement was in version-bounded state restoration. A 1,000-counter state rebuild went from 745 to 223.5 ms. At 5,000 counters with four readers the gain was smaller, 946 to 708 ms. The measurements do not support a 10× overall speedup.

## Review of 23/12/2026

The changes were measured again on the developer's computer (Windows, JDK 25, PostgreSQL 18, other programs running), 1.0.12 against `6f6f489c`:

| Measure | 1.0.12 | `6f6f489c` |
|---|---:|---:|
| Rebuild from state, statistics up to date, two runs, ms | 335.5 / 323 | 276 / 243 |
| Rebuild from state, without `ANALYZE`, two runs, ms | 347 / 654.5 | 270 / 249 |
| Rebuild from events, statistics up to date, two runs, ms | 344.5 / 291 | 241 / 240 |
| Rebuild from events, without `ANALYZE`, two runs, ms | 343.5 / 311.5 | 270 / 231 |
| Commands/s with two projections, four runs | 7,590 / 7,185 / 7,510 / 7,506 | 7,840 / 7,498 / 6,474 / 5,787 |

- **Expect about a fifth to a quarter, not a factor of three.** The large gain below appears where PostgreSQL has no good statistics of a freshly filled store. With them, the old query found its events through an index too.
- **The scalar binding for single events was removed.** It showed no gain here, and it was a second path through the write of every command. The last command runs were noisy, so they show no slowdown either.
- **The tools were removed** from the code: the query and transaction traces, their scripts and the `serial-first-page` and `ramp-readers` settings. Check out `6f6f489c` to reproduce the runs that use them.

## Changes retained

- [PostgresEventStoreState](../../core/src/main/scala/io/reactivecqrs/core/eventstore/PostgresEventStoreState.scala) uses one upper bound on the event version. The requested version applies to the aggregate itself. Each inherited history still ends at its recorded base version. This gives PostgreSQL an indexable range instead of two OR branches.
- [ProjectionActor](../../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala) groups creation of at least eight distinct transactional subscription keys when all are new and from replay. [PostgresSubscriptionsState](../../core/src/main/scala/io/reactivecqrs/core/projection/SubscriptionsState.scala) inserts at most 1,000 at once after listener work in the same transaction. A conflict aborts the transaction. Existing grouped updates are unchanged. Mixed groups, live creates, repeated keys and nontransactional listeners retain individual advancement. Custom stores inherit sequential advancement.

Tried and not kept: binding scalar parameters for commands with a single event (see [the review](#review-of-23122026)). No schema or durability setting changed.

## Experiments

Windows, JDK 25, local PostgreSQL 17, 512 MiB heap. Each launch used a fresh schema and JVM. The baseline uses the three production files above at c8aa11d8 and the same working-tree replay settings as the candidate, with gradual startup disabled. Raw logs and CSVs are local under target/speed-*. Run times are observations on this host. Controls varied even at the same settings.

[ProjectionRebuilds](../../bench/src/main/scala/io/reactivecqrs/bench/ProjectionRebuilds.scala) uses 1,000 counters with 20 events each and four readers. Each result is a median of eight builds after five warmups. The updated harness checks document values, subscription version counts and expected SQL counts. Its original 2,000-statement assertion rejected the first batched run. Only completed series are included.

| Variant | Event listener ms | State listener ms |
|---|---:|---:|
| Initial baseline | 246.5 | 734 |
| Single scan for byte-limited event reads, discarded | 245 | 737 |
| Batched subscription inserts | 186 | 711 |
| Batching plus lateral history lookup, two runs | — | 195 / 191.5 |
| Batching plus simpler CASE bound, two runs | — | 238 / 197 |
| Repeated original | 238 | 745 |
| Combined final | 224 | 223.5 |

The simpler predicate avoids a forced join strategy. The event listener improvement varied considerably. Total insert statements per build fell from 2,000 to 1,020 for event listeners and 1,001 for state listeners, including 1,000 document inserts in both.

The [Baseline](../../bench/src/main/scala/io/reactivecqrs/bench/Baseline.scala) restoreThreads scenario used 5,000 aggregates and 100,000 events without snapshots. One timed build per thread count follows a warmup. Candidate ran first.

| Readers | Original ms | Final ms |
|---:|---:|---:|
| 1 | 1,633 | 1,477 |
| 2 | 899 | 859 |
| 4 | 946 | 708 |
| 8 | 1,189 | 723 |

For commands, 16 callers each issued 1,000 increments on independent counters. A screening sequence with the CASE bound and batching held constant measured 7,812 / 8,423 commands/s with JDBC arrays before and after the scalar runs, and 8,772 / 9,094 with scalar binding. The final comparison below used original then combined code. Every scenario returned 16,000 successes.

| Measure | Original | Final |
|---|---:|---:|
| Commands/s with two projections | 7,831 | 8,573 |
| Events/s through projection catch-up | 4,366 | 4,429 |
| Commands/s without subscribers | 12,757 | 14,483 |

## Under live traffic

[Sustained](../../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala) used four targets, 20,000 keys and two minutes at 1,000 commands/s and 100 queries/s. Rebuild started at 72 s. All six runs passed the final counter checks with zero failures and 0 ms reported drain. The query trace was enabled without a transaction trace. Build p99 includes requests dispatched during the observed build, so faster runs cover fewer queries. Post p99 uses the next 1,000 requests.

| Run order | Build seconds original → final | Build p99 ms | Post p99 ms |
|---|---|---|---|
| Default, original first | 8.7 → 6.7 | 14.55 → 20.63 | 2.09 → 4.04 |
| Default, final first | 8.2 → 6.5 | 15.42 → 6.60 | 3.48 → 2.17 |
| Serial first page, one chunk, final first | 9.7 → 8.1 | 6.14 → 5.21 | 2.19 → 2.74 |

Rebuilds finished sooner in every pair. Query latency was mixed. The [earlier replay investigation](query-latency-1.0.12.md) covers the separate startup and overlap settings. No default was changed.

## Reproduction and tests

Use the [local database setup](README.md) and run each main class separately with the exported bench classpath. Repeat for each revision; the last two commands and the serial variant need `6f6f489c`. For the original insert-count assertion use the original ProjectionRebuilds source. Use distinct report names and trace paths.

```powershell
java -Xmx512m -cp $cp io.reactivecqrs.bench.ProjectionRebuilds events
java -Xmx512m -cp $cp io.reactivecqrs.bench.ProjectionRebuilds state
java -Xmx512m -cp $cp io.reactivecqrs.bench.Baseline speed-restore scenarios=restoreThreads rebuildAggregates=5000 rebuildEventsPerAggregate=20
java -Xmx512m -cp $cp io.reactivecqrs.bench.Baseline speed-commands scenarios=commands workers=16 commandsPerWorker=1000
java -Xmx512m "-Dbench.queryTrace=target/speed-run.csv" -cp $cp io.reactivecqrs.bench.Sustained minutes=2 keys=20000 rate=1000 queries=100 rebuild=1 probe=1 offset=12
py -B bench/replay_windows.py target/speed-run.csv
```

For the serial variant add `"-Dreactivecqrs.rebuild.serial-first-page=true"` before the class and `inflight=1` after it. Focused tests passed (152 core, 49 testdomain), including a 1,001-key conflict that rolls back the first insert group and listener writes, then retries successfully. The full suite was not run.
