# Projection updates on PostgreSQL · 1.0.9

[Improvement plan](../IMPROVEMENT-PLAN.md) · [Benchmark source](../../bench/src/main/scala/io/reactivecqrs/bench/ProjectionUpdates.scala)

## What changed

- **base** uses the original document and subscription paths from `6b388ca8`. All variants include the registry and context fixes.
- **P1** moves the uncached document equality check into PostgreSQL. A matching cached value still uses a version guard. Every successful overwrite advances the version.
- **P2** groups subscription advances for at least eight distinct existing keys in a transactional group. It locks matching rows in key order and checks the updated count. The listener still processes the group in delivery order.
- **both** combines P1 and P2. The events listener reads and modifies a counter, so it acts as a control for P1. The state listener replaces a complete counter.

## Fixed arrivals

At **4,000 commands/s**, state projection p95 fell from 250.13 to 36.99 ms (85% lower). P1 removed all 2,400 preliminary reads. P2 alone reduced subscription statements from 2,400 to a median of 49.5. Together they reduced them to 63.5 as a faster writer formed smaller groups. Event p95 fell from 190.60 to 130.96 ms (31% lower), with 41.5 subscription statements. Neither listener showed a comparable reduction in command latency.

At **2,000 commands/s**, the combined changes improved state p95 in both passes. Event p95 got worse in the first pass and better in the second. Even the event control with P1 alone, which does not call overwrite, varied widely. Treat the lower-rate event result as inconclusive. The eight-key minimum avoids the join for small groups after exploratory runs showed overhead when batching pairs. A sustained run on the host's document mix should guide further tuning.

Times are milliseconds from actual dispatch. Command p95 ends at the reply. Projection percentiles end at the listener's after-commit callback. Reads count document SELECTs. Updates count subscription UPDATE statements, including grouped statements. Counts are per 2,400 commands. The last two columns show how much the projection p95 varied between passes.

| Listener | Target/s | Variant | Command p95 | Projection p50 | p95 | p99 | Reads | Updates | Dispatch delay p99 | p95 pass 1 | p95 pass 2 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Events | 2000 | base | 1.385 | 4.115 | 22.67 | 29.785 | 2400 | 2400 | 3.755 | 7.2 | 46.18 |
| Events | 2000 | P1 | 1.59 | 5.59 | 25.18 | 32.255 | 2400 | 2400 | 5.39 | 12.48 | 32.05 |
| Events | 2000 | both | 1.615 | 6.065 | 16.12 | 22.98 | 2400 | 1266.5 | 6.23 | 14.02 | 17.67 |
| Events | 4000 | base | 1.61 | 154.005 | 190.6 | 195.7 | 2400 | 2400 | 6.875 | 190.57 | 190.63 |
| Events | 4000 | P1 | 1.645 | 181.66 | 264.815 | 272.875 | 2400 | 2400 | 3.615 | 167.24 | 320.36 |
| Events | 4000 | both | 1.675 | 97.415 | 130.96 | 136.57 | 2400 | 41.5 | 4.27 | 100.36 | 173.33 |
| State | 2000 | base | 1.4 | 5.525 | 22.715 | 32.485 | 2400 | 2400 | 4.59 | 19.06 | 26.37 |
| State | 2000 | P1 | 1.665 | 3.64 | 22.01 | 30.55 | 0 | 2400 | 2.055 | 23.46 | 8.99 |
| State | 2000 | P2 | 1.43 | 6.35 | 24.68 | 32.095 | 2400 | 1323 | 3.01 | 23.46 | 27.12 |
| State | 2000 | both | 1.565 | 3.67 | 9.455 | 15.455 | 0 | 2174 | 3.495 | 11.3 | 7.61 |
| State | 4000 | base | 2.34 | 173.52 | 250.13 | 258.355 | 2400 | 2400 | 8.08 | 229.83 | 270.43 |
| State | 4000 | P1 | 1.36 | 54.42 | 91.37 | 97.16 | 0 | 2400 | 2.085 | 63.65 | 110.99 |
| State | 4000 | P2 | 1.82 | 50.64 | 67.365 | 70.79 | 2400 | 49.5 | 3.31 | 81.2 | 53.53 |
| State | 4000 | both | 2.16 | 19.885 | 36.99 | 43.495 | 0 | 63.5 | 2.485 | 73.09 | 28.68 |

One local writer, 800 existing counters, 200-character event notes, disabled document cache, local PostgreSQL and a 40-connection pool on Windows with JDK 25. Each fresh JVM warmed up at 2,000/s, then ran three windows at 2,000/s and three at 4,000/s. The sender schedules requests independently of replies. Each window lasts about 1.2 or 0.6 seconds plus drain. Every window checks 2,400 observations, all 800 counter values, subscription versions and an empty outbox. State deliveries can cover multiple commands.

Each cell is the median of window statistics, including the two middle observations for six windows. Percentiles are per window. The first pass ran base → P1 → both and the second reversed that order. P2 alone ran twice afterwards for the state listener. The event path with both changes already isolates P2. See [all window samples](projection-updates-1.0.9.csv), including warmup (round 0). Short windows, scheduler jitter and asynchronous grouping limit precision. Dispatch delay measures how late the producer sent requests. The projection times include queueing and cannot establish sustained capacity or isolated SQL latency.

## Large replacements

For unchanged documents the median WAL stayed at about 17 KB for 100 replacements. The new path avoids fetching the old body but sends the incoming JSON for comparison. It took 127.5 ms with P1 and 148.5 ms with both changes versus 123 ms originally. Changed documents took 179–200 ms versus 222 ms with similar WAL. P1 and both execute identical code here, so their spread gives an indication of timing noise. Hosts dominated by large identical replacements should check this cost before rollout.

| Payload | Variant | ms per 100 commits | WAL bytes per 100 commits |
|---|---|---:|---:|
| Unchanged | base | 123 | 17020 |
| Unchanged | P1 | 127.5 | 17020 |
| Unchanged | both | 148.5 | 17020 |
| Changed | base | 222 | 14433168 |
| Changed | P1 | 179 | 14433176 |
| Changed | both | 200 | 14433164 |

Each variant ran two alternating unchanged/changed pairs per JVM, four observations per cell. Each operation commits individually. The seeded 128 KiB alphanumeric string is either identical or has an iteration number appended. WAL comes from the difference in PostgreSQL insert positions across the entire server and can include unrelated work. There is no subscription traffic in this test.

## Burst and rebuild controls

| Listener | Variant | Burst p95 (ms) | SQL calls per burst | Warm build (ms) |
|---|---|---:|---:|---:|
| event | base | 554.24 | 9676 | 418 |
| event | both | 466.81 | 7296 | 507.5 |
| state | base | 574.88 | 9677 | 902.5 |
| state | both | 211.43 | 4869 | 919 |

The original diagnostic driver ran eight synchronous senders with 100 keys each and 300 increments per sender. The median of seven bursts after warmup describes backlog. The 554 ms baseline includes time behind other commands. The build control restored 1,000 histories of 20 events with four threads, taking the median of four builds after the first. These insert-heavy runs showed **no rebuild speedup**. The event build took about 21% longer in this comparison. Repeat on longer histories before drawing a conclusion about build cost. These exploratory controls used separate local drivers and are excluded from the fixed-rate comparison.

## Rechecking the rebuild result

The initial 418 → 507.5 ms comparison sampled four builds after only one warmup in one JVM per version. It conflated early execution costs and changes between JVMs with the code change. To check this, we extended the same diagnostic to 13 builds per JVM and ran base → both → both → base. We then used [ProjectionRebuilds](../../bench/src/main/scala/io/reactivecqrs/bench/ProjectionRebuilds.scala) in the opposite order. It uses the same counter document for both listeners, verifies 1,000 values after each build and requires exactly 2,000 document and subscription inserts combined and zero updates to those tables. Each JVM uses a fresh schema. Both drivers poll for completion every 10 ms.

| Driver | Listener | Early base | Early both | Warm base | Warm both |
|---|---|---:|---:|---:|---:|
| Original extended | Events | 398 | 441.5 | 361 | 354 |
| Original extended | State | 827 | 871 | 762 | 756 |
| Checked | Events | 388 | 370.5 | 338 | 341.5 |
| Checked | State | 836 | 942 | 763 | 749 |

Medians in milliseconds across two JVMs per cell. Early covers iterations 1–4, warm covers 5–12. Iteration 0 is cold. [All 208 build durations](projection-rebuilds-1.0.9.csv) include the cold runs. The cutoff was selected after examining the extended diagnostic and fixed before running the second driver.

**The 21% event regression did not reproduce after warmup.** The two controls differ in direction (−1.9% and +1.0%). Both differences are smaller than the polling interval. Complete replacements and grouped subscription updates cannot account for a recurring per-row update cost here. These builds insert documents and initialize subscriptions. The sequential path still checks group eligibility, so small overhead is possible. This experiment does not identify a specific JIT, GC or PostgreSQL event in the original run.

Run each mode in a fresh JVM with the variant selection below.

```text
sbt "bench/runMain io.reactivecqrs.bench.ProjectionRebuilds events"
sbt "bench/runMain io.reactivecqrs.bench.ProjectionRebuilds state"
```

A separate base → both repeat of ProjectionUpdates after the tests gave median window p95 at 4,000/s of 191.86 → 63.86 ms for events and 176.40 → 17.09 ms for state. At 2,000/s the respective figures were 34.10 → 19.13 and 50.61 → 8.99 ms. For 100 large replacements the median was 127.5 → 129 ms unchanged and 209 → 187 ms changed. This single repeat is separate from the two-pass comparison above.

## Reproduce the main comparison

Use an isolated benchmark database configured as for the other [benchmarks](../../bench/). Run the same driver for every variant with a fresh JVM per mode.

```text
sbt "bench/runMain io.reactivecqrs.bench.ProjectionUpdates large"
sbt "bench/runMain io.reactivecqrs.bench.ProjectionUpdates events"
sbt "bench/runMain io.reactivecqrs.bench.ProjectionUpdates state"
```

For a separate benchmark checkout, keep the same driver and fixes. Select the original `PostgresDocumentStore.scala` to disable P1. Select the original `ProjectionActor.scala` and `SubscriptionsState.scala` together to disable P2. The reverse pass used these original classes compiled separately and placed first on the runtime classpath. Keep the same heap (2 GiB), database settings and machine between runs. Confirm identical state before comparing times.
