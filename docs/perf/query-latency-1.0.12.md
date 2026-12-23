# Query latency during rebuilds on ReactiveCQRS 1.0.12

> **What came of it (23/12/2026).** The [grouped update](#grouped-version-update-investigation-and-fix) is fixed (F411). The rest was an experiment and is not in the
> code: the traces and their scripts, and the settings `reactivecqrs.rebuild.serial-first-page` and `reactivecqrs.rebuild.ramp-readers`.
> To favour queries over the speed of a rebuild, set `BuilderSettings(restoreThreads = 1)`: in the runs below it gave a build p99 of 3.92 and 4.32 ms, near the best
> of the removed settings, with builds of about 10 seconds instead of 6 to 8. To repeat the measurements, check out `6f6f489c`.

See the [grouped update fix](#grouped-version-update-investigation-and-fix), [replay startup results](#query-latency-during-replay) and [reader ramp and replay overlap](#reader-ramp-and-replay-overlap).

## Experiment

The [architecture review](../ARCHITECTURE-REVIEW-1.0.12.md) raised three competing explanations for slow queries. A managed query could wait at the supervisor, wait behind projection updates, or spend time acquiring a database connection and reading a document. The existing handler metric starts after pending writes are flushed.

The [Sustained benchmark](../../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala) ran from `969bb16b` with local timing changes on Windows, JDK 25, local PostgreSQL, a fresh schema and JVM per run, a 512 MiB maximum heap and a pool limit of 64. Each two-minute run created 20,000 counters, then scheduled 1,000 increments and 100 queries per second. Four in five commands target the hottest 5% of keys. Queries rotate through four active projections, including the serving instance of the fourth while its replacement builds. Only the fourth is rebuilt.

The first minute warms up the system. For each rebuild, select queries dispatched from the rebuild request until the benchmark observes the new build as active. Match the control by query ordinal and target. Completion time does not select samples. The benchmark polls for the switch, so requests just before observed activation may already be handled by the successor. This window excludes the later retirement and recovery period.

## Matched windows

Times are milliseconds. Each control covers exactly the same query indices as its paired rebuild. Fourth p99 is for queries to the projection being replaced. The other columns include all four targets.

| Pair | Run | Queries | p50 | p95 | p99 | Fourth p99 | Over 50 ms |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | A control | 3,377 | 0.57 | 9.94 | 100.07 | 127.24 | 67 |
| 1 | B rebuild 33.6 s | 3,377 | 8.54 | 84.36 | 157.16 | 441.90 | 378 |
| 2 | D control | 2,767 | 0.64 | 4.92 | 28.85 | 70.77 | 18 |
| 2 | C rebuild 27.4 s | 2,767 | 2.12 | 584.72 | 678.29 | 710.42 | 567 |

### Where the slowest 1% spent time

Means in milliseconds for the same tail requests within each row. The three small dispatch, release and reply components are omitted here and retained in the trace.

| Run | Tail count | Route | Mailbox | Pre-query flush | Session entry | Document read |
|---|---:|---:|---:|---:|---:|---:|
| A | 34 | 0.19 | 99.05 | 28.62 | 0.009 | 0.37 |
| B | 34 | 51.65 | 282.84 | 24.25 | 0.005 | 0.64 |
| D | 28 | 0.39 | 59.34 | 14.24 | 0.009 | 0.45 |
| C | 28 | 16.33 | 641.12 | 40.95 | 0.006 | 0.47 |

**Routing was episodic.** In B, a fourth-projection query waited 276 ms before forwarding near rebuild start and another waited 210 ms near activation. The other three targets averaged about 1 ms of routing in their combined B tail. A supervisor delay is real, but these timestamps cannot attribute it to a particular registry call.

**The benchmark creates a burst.** The [sender](../../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala) sorts minute samples and queries the outbox before resuming the fixed schedule. The first minute-two query was 240, 127, 329 and 261 ms late in A, B, C and D respectively. Catch-up compresses sends and the rebuild request coincides with that boundary. Excluding the first 1,000 scheduled queries of each matched window gives p99 of 13.58 vs 89.97 ms in A/B and 10.58 vs 54.09 ms in D/C. Both pairs still show excess latency. This exclusion is a sensitivity check, not a way to remove every downstream effect of the burst.

**Completion of a switch does not establish recovery.** In B, every fourth-target sample in seconds 94–101 exceeded 200 ms. In C the largest observed fourth-target mailbox interval after warmup occurred at 101.3 s, about 14 s after the observed switch. These observations justify tracking queue recovery separately. They do not isolate retirement as the cause.

## Follow-up with the rebuild shifted 12 seconds

E and F each passed the counter and outbox checks. In 2,604 matched queries per run, p99 rose from 43.01 ms in E to 201.44 ms during the 26-second rebuild in F. Fourth-target p99 rose from 46.04 to 276.25 ms. Other Java workloads were active on this host. Repeat on an isolated machine before estimating a deployment penalty.

Of the 212.01 ms mean mailbox wait for F's slowest 27 queries, 93.97 ms overlapped earlier query turns (including their flushes), 65.44 ms explicit flushes and 52.31 ms other handlers. Only 0.29 ms fell outside recorded turns. Those queries then averaged another 30.51 ms flushing writes and 0.66 ms reading documents. The shift removed the simultaneous minute report as a necessary condition for high latency.

First measure write transaction duration and batch size across these turns, then compare fewer concurrent restore readers at the same offered rate. Retain the query visibility barrier. These measurements give little reason to raise the query connection limit or prioritize query SQL tuning.

## Repeat on the quieter Windows host

**The largest repeatable slowdown came after activation.** Across three matched pairs, all 495 queries exceeding 50 ms in the first 1,000 requests after observed activation went to the replacement target. None of the matched controls exceeded 50 ms. The replacement's median alone was 67–86 ms in these windows. The five-minute rebuild run's median of minute p99s (2.22 ms) hides this episode.

G–L used the compiled classes from `8a4c14bd`, JDK 25.0.4.1 and local PostgreSQL 17. The workload above used offset 12 throughout. Java process samples every ten seconds starting during G showed only the six sequential benchmark JVMs. Sampling cannot exclude brief competitors or other host activity. All six processes exited successfully with zero failures, final counter checks and outbox drain in 0–1 ms. Each two-minute run handled 120,000 increments and 12,000 queries, each five-minute run 300,000 and 30,000. All builds finished under load. Trace sums, nonnegative residuals and target order passed validation.

Each pair shows control → rebuild p99 in ms. The four numbered columns cover the build only. Post covers the next 1,000 scheduled queries including retirement, about ten seconds. The final column selects the fourth target within that same post window.

| Run order | Build seconds / matched queries | All | 0 state | 1 events | 2 view | 3 fourth | Post all | Post fourth |
|---|---|---|---|---|---|---|---|---|
| G then H, 2 min | 11.4 / 1,139 | 2.59 → 22.30 | 2.33 → 21.15 | 4.01 → 25.03 | 2.40 → 11.75 | 3.40 → 29.39 | 4.93 → 197.12 | 12.06 → 220.39 |
| I then J, 2 min | 9.7 / 971 | 1.71 → 8.63 | 1.54 → 5.80 | 1.90 → 8.63 | 0.99 → 8.37 | 1.85 → 12.35 | 2.59 → 170.47 | 4.15 → 202.24 |
| K then L, 5 min | 9.7 / 970 | 1.87 → 15.46 | 0.97 → 8.10 | 1.09 → 15.46 | 1.16 → 7.72 | 2.11 → 26.51 | 1.99 → 188.96 | 3.98 → 241.88 |

Only H had samples after skipping 1,000 build queries. The remaining 139 gave 3.64 → 3.71 ms p99, too few for a stable tail estimate. In successive post windows of 1,000 queries, counts above 50 ms were 187, 188, 159 and 100 in H (last window partial), 149 then 151 then zero in I, and 159, 119 then 130 in L with none in its remaining 12,830 queries. H ended before recovery could be confirmed.

Mean elapsed ms for the slowest 1% in each rebuild window. Earlier queries, explicit flushes, other turns and outside subdivide mailbox time. Own flush follows mailbox time.

| Window | n | Mailbox | Earlier queries | Explicit flushes | Other turns | Outside | Own flush | Read |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| H build | 12 | 21.21 | 0 | 21.16 | 0.02 | 0.03 | 7.01 | 1.06 |
| I build | 10 | 4.36 | 0 | 4.28 | 0.04 | 0.04 | 5.44 | 2.49 |
| L build | 10 | 12.72 | 0 | 12.68 | 0.01 | 0.03 | 8.75 | 0.32 |
| H post | 10 | 138.90 | 95.52 | 43.02 | 0.16 | 0.20 | 76.96 | 0.14 |
| I post | 10 | 162.31 | 75.40 | 86.72 | 0.09 | 0.11 | 34.23 | 0.12 |
| L post | 10 | 166.25 | 123.39 | 42.50 | 0.13 | 0.24 | 56.20 | 0.13 |

Mailbox or own flush dominated every post tail request. Mean routing stayed under 0.03 ms and acquisition under 0.005 ms there. Earlier query turns include their own write barriers. These timings locate the delay but cannot separate SQL execution, lock waits, commit, GC or scheduling inside a turn.

### Fourth-target writes and reader count

M (control), N (four restore readers) and O (two) repeated the two-minute workload in that order with transaction recording enabled. All passed. Recording retains samples on heap, so compare within this series. M is reused with each build's own boundaries. Query p99 and transaction p99 are in ms. The transaction columns cover fourth-target live work in the post window.

| Pair | Build seconds | Build query p99 | Post query p99 | Post transaction p99 | Mean batches per transaction | p99 batches |
|---|---:|---|---|---|---|---|
| M → N | 9.7 | 2.95 → 5.34 | 2.67 → 182.07 | 1.03 → 96.81 | 1.09 → 4.61 | 2 → 40 |
| M → O | 10.3 | 2.92 → 5.22 | 2.56 → 145.81 | 0.96 → 103.22 | 1.08 → 7.11 | 2 → 41 |

[ProjectionActor.runTogether](../../core/src/main/scala/io/reactivecqrs/core/projection/ProjectionActor.scala) emits duration and batch count consecutively on the same thread after successful grouped work. Duration includes the transaction wrapper. It excludes failed attempts and does not isolate listener SQL. The summary bins completions by elapsed time from load start, using the first build query, first post query and 1,001st post query as boundaries. The projection name can span both generations. Batch counts do not measure event versions.

In N and O, respectively, 294 of 2,140 and 325 of 1,384 live post transactions on the fourth target carried at least eight batches. **All 48 and 44 transactions over 50 ms were in that group.** Single-batch p99 was 0.66 and 0.72 ms. The other event listener's overall post transaction p99 stayed at 0.95 and 1.13 ms. Eight is where the grouped version update becomes eligible subject to other conditions. A backlog can itself increase group size, so this association cannot identify the responsible SQL path.

1. Prioritize the successor's live writes. Split elapsed time into listener document operations, version updates and commit. Record versions per group, actual update path and backlog at activation. Compare equally sized groups before and after the switch.
2. Then test a smaller live batch cap in a separate change. Measure query p99, recovery duration, freshness, throughput and drain together. Keep the pre-query visibility barrier and F308 constraints.
3. Keep the current reader default. Halving readers left a large post spike and extended this build. One observation per setting with a shared control cannot establish a benefit. Query pool expansion and read SQL tuning have little support here.


Focused checks passed on this host after retrying an sbt startup failure. ProjectionGroupsSpec and ProjectionDeliverySpec passed 58 tests combined, and ProjectionsSpec passed 64. The full suite was not run.

## Grouped version update investigation and fix

The old grouped update could scan every subscription for a new subscriber while PostgreSQL statistics still described only its predecessors. The [plan reproduction](../../bench/subscription_plan.sql) analyzes four subscribers with 20,000 rows each, inserts a fifth, and applies eight changes in a temporary table. On PostgreSQL 17 the original subscriber-only index scan returned 20,000 rows. The join discarded 159,992 candidate pairs. The [new query](../../core/src/main/scala/io/reactivecqrs/core/projection/SubscriptionsState.scala) sorts the input keys and locks each matching row through a lateral lookup using subscriber, kind and aggregate ID. It retains the expected-version predicate, affected-row check and rollback behavior. The fixture measured 66.594 → 0.135 ms, with eight single-row index probes. Cache state and timing vary. The plan demonstrates the mechanism in isolation. We did not capture plans inside the slow application transactions.

The live trace supports that explanation. In T, groups of exactly eight averaged 1.17 ms advancing versions before activation (5 samples) and 77.32 ms afterward (10 samples). The 57 post transactions over 50 ms averaged 95.44 ms advancing, 0.93 ms reading, 0.99 ms writing and 0.31 ms finishing. In U versus Y, mean advancement for eight-batch post transactions fell from 28.15 ms (194 groups) to 0.41 ms (19 groups). The queue changed the distribution of sizes. Comparing all transactions alone would obscure that difference.

### Cap sweep

All runs used four readers, offset 12, probes, both traces and the earlier workload. The cap applies to ordinary grouped transactions on the fourth projection. Bulk replay can exceed it. P–U used the original SQL, then V–Z and V0 used the fix. U and Y ran three minutes, the others two. Q only had about 1.5 seconds of load left after activation, so its post window is omitted. All twelve runs passed counter and outbox checks at the offered rate, with drain at most 1 ms. The post column covers the next 1,000 queries across all targets. The last column counts fourth-target queries over 50 ms from activation through the end of load, so observation lengths differ.

| Run | SQL | Cap | Build s | Build p99 ms | Post p99 ms | Fourth post p99 ms | Fourth slow to end |
|---|---|---:|---:|---:|---:|---:|---:|
| P | original | 100 | 9.5 | 32.57 | 2.10 | 1.75 | 2 |
| Q | original | 8 | 46.5 | 5.25 | — | — | — |
| R | original | 32 | 13.5 | 9.22 | 4307.83 | 4438.36 | 342 |
| S | original | 16 | 9.4 | 34.35 | 2.48 | 3.32 | 0 |
| T | original | 100 | 9.4 | 6.85 | 189.39 | 260.39 | 530 |
| U | original | 8 | 13.4 | 24.38 | 5842.72 | 5929.01 | 303 |
| V | fixed | 100 | 8.3 | 39.93 | 2.36 | 2.36 | 0 |
| W | fixed | 32 | 8.8 | 17.70 | 11.28 | 28.75 | 0 |
| X | fixed | 16 | 9.5 | 26.79 | 2.13 | 8.00 | 0 |
| Y | fixed | 8 | 9.0 | 14.41 | 1.76 | 2.36 | 0 |
| Z | fixed | 100 | 8.4 | 14.88 | 2.06 | 4.00 | 0 |

**Keep the default cap of 100.** The original problem was intermittent even at the same cap. The fixed series showed no sustained post-activation stalls. With few repetitions and sequential ordering, these data do not establish an optimal cap. The three continuously measured projections had median minute freshness p95s of 3.14–7.72 ms across fixed rebuild runs. Fourth-target freshness is not separately measured. Its last query above 50 ms is only a recovery indicator.

Both fixed default builds still exceeded the matching V0 control's 2.52 ms build-window p99. Post p99 was 2.91 ms in V0 for both matches. Mailbox wait and own flush dominated all nine slowest build queries in each fixed default run. Measuring write contention during replay remains worthwhile. Keep the visibility barrier.

After the fix, PostgresSubscriptionsStateSpec, ProjectionGroupsSpec and ProjectionDeliverySpec passed 74 tests combined. ProjectionsSpec passed 64. The full suite was not run.

### Reproduce the write investigation

Run `psql -X -v ON_ERROR_STOP=1 -f bench/subscription_plan.sql` against the benchmark database. The fixture rolls back both plans. Use the G–O launcher below with transaction tracing enabled on every run, four readers, the durations above and `"cap=$cap"` from the table. Use IDs p1 through z1 and v0 (control at cap 100). To reproduce the original series use the pre-fix grouped SQL shown in the fixture. Recompile between variants.

Run `py -B bench/write_profile.py target/query-y1.csv target/tx-y1.csv` for each complete window. The profile validates fourth-target live intervals, groups by exact batch size and path, and compares the ten seconds preceding the first observed post query with the next 1,000 queries. Completion time selects transactions. Both generations can contribute. Setup includes connection checkout and transaction entry. The document modify callback divides read from write, including application overhead. Advance is time inside the transaction outside listener callbacks, including version bookkeeping. Finish includes commit and callbacks. Due counts pending keys plus staged batches at transaction start, excluding messages still waiting in the mailbox. These are elapsed intervals, not server-side SQL timings.


## Query latency during replay

**The experiment: `reactivecqrs.rebuild.serial-first-page = true` in the host's application.conf (removed since).** This opt-in [builder setting](../../core/src/main/scala/io/reactivecqrs/core/rebuild/ProjectionBuilder.scala) allows one outstanding aggregate read at a time for the first nonempty bulk page. The usual parallel submission window resumes on the next page, including after a byte-limited page. The executor, replay order, commit behavior and query visibility barrier stay unchanged. A retry before progress keeps the limit. The setting is per actor system and also applies when resuming a bulk pass.

The default was off, for when rebuild speed matters more or early histories can be very slow. A slow first-page history will hold up the next read. A build fitting in one page loses all within-page parallelism. The setting does not bound the time a live query waits.

### Why test the first page?

In V and Z, 20 of 24 and 15 of 16 build queries above 10 ms fell in the first 100 scheduled requests. In V a live fourth-target transaction ending 276 ms after launch spent 19 ms reading and 21 ms writing documents. The first recorded bulk transaction started around 567 ms after launch. This suggested contention during initial reads. It does not isolate a particular CPU, database or JVM resource.

The following runs used the indexed SQL, default cap, 12-second offset, two minutes, both traces and the earlier workload. Exclude the interrupted session and runs overlapping a busy Java workload. The new series ran in order Q then reverse order R. The other Java process used about 53 CPU seconds across the nine runs including the control. This was a low-load host, without strict resource isolation.

| Readers | Page | Build seconds Q / R | Build p99 ms Q / R | First 100 p99 ms Q / R |
|---:|---:|---:|---:|---:|
| 4 | 1,000 | 6.0 / 8.3 | 3.49 / 47.81 | 3.82 / 77.37 |
| 4 | 100 | 8.4 / 9.8 | 6.52 / 10.81 | 8.84 / 26.89 |
| 2 | 1,000 | 9.1 / 8.6 | 8.85 / 4.57 | 7.07 / 4.56 |
| 1 | 1,000 | 10.4 / 10.3 | 4.32 / 3.92 | 5.10 / 4.41 |

One reader throughout produced the most consistent low p99 here, with longer builds. To limit that cost we tested serialization just for startup, with four readers and 1,000 aggregates per page. Each cell below shows default → serial first page, regardless of launch order. Build windows follow each run's own observed activation. First 100 compares equal query counts, about one second. The remaining windows differ in length.

| Pair and order | Build seconds | First 100 p99 ms | Remaining build p99 ms | Whole build p99 ms | Build queries over 10 ms | Next 1,000 p99 ms |
|---|---|---|---|---|---|---|
| A serial first | 9.1 → 10.9 | 61.77 → 7.74 | 5.32 → 12.31 | 30.61 → 11.44 | 22 → 11 | 1.72 → 4.47 |
| B default first | 9.0 → 8.9 | 13.81 → 5.30 | 6.83 → 5.80 | 9.61 → 5.80 | 8 → 2 | 3.37 → 1.79 |
| C serial first | 8.2 → 9.0 | 8.50 → 3.13 | 4.02 → 4.68 | 5.36 → 4.68 | 3 → 2 | 1.55 → 5.86 |

The median of the three run p99s fell from 9.61 to 5.80 ms. The shared no-rebuild control ctrlQ0 measured 1.56–1.62 ms across matched ordinals. Later replay and post-activation latency worsened in two pairs. Eleven fourth-target queries exceeded 50 ms after activation in plainB1, zero in the other five runs. These are small samples with variable baseline latency. All 15 runs passed counter checks, reported zero failures and drained in 0–1 ms.

### Repeat the startup comparison

Use the launcher below with `readers=4 page=1000 cap=100`, both traces and new run names. Add `"-Dreactivecqrs.rebuild.serial-first-page=true"` before the main class for stage runs only. Run stageA1, plainA1, plainB1, stageB1, stageC1, plainC1 and a control ctrlQ0. For multi-character names take the rebuild flag from `$id[-1]`. The Q/R sweep used base, page, low and one as prefixes in table order (e.g. baseQ1), without the serial flag. The page and reader options map to BuilderSettings.pageSize and restoreThreads.

```powershell
py -B bench/replay_windows.py target/query-plainA1.csv target/query-stageA1.csv
py -B bench/query_trace.py target/query-ctrlQ0.csv target/query-stageA1.csv
```


All 26 ProjectionBuilderSpec tests passed with the default. The multithreaded ordering scenario also passed in a separate JVM with the flag enabled, checking one concurrent first-page read and parallel reads later. The full repository suite was not run.

## Reader ramp and replay overlap

**For this workload the serial first page with one chunk in flight gave the lowest query latency.** It took `reactivecqrs.rebuild.serial-first-page = true` in application.conf and `BuilderSettings(chunksInFlight = 1)` on the builder, retaining four readers and a page size of 1,000. The default remains parallel startup and two chunks. With one chunk the builder waits for application of the preceding chunk before reading the next page. This costs some overlap between reads and writes.

The median of the three build-window p99s fell from 7.30 to 4.10 ms (44%). Median rebuild time rose from 8.3 to 9.8 seconds (18%). There were 3 queries above 10 ms in 2,913 build queries versus 29 in 2,477 at defaults. Using just the first 600 scheduled build queries in every run also favored this combination, with median p99 of 4.02 versus 9.33 ms. The post-activation median p99 over the next 1,000 queries was 2.58 versus 1.72 ms. No fourth-target query exceeded 50 ms after activation in any of these runs.

### Measurements

D and E used reverse orders. F repeated four selected settings after E. Entries list D / E / F, with a dash for an omitted confirmation. Startup is the first 100 build queries. Peak counts the most requests above 10 ms in any 100 consecutive build queries, so a burst shifted into later replay still counts.

| Startup policy | Chunks in flight | Build seconds | Build p99 ms | Startup p99 ms | Peak count |
|---|---:|---|---|---|---|
| Parallel | 2 | 8.4 / 8.3 / 8.1 | 6.87 / 7.30 / 17.38 | 14.49 / 7.30 / 34.11 | 3 / 3 / 15 |
| Serial first page | 2 | 8.9 / 9.0 / 9.5 | 4.84 / 4.57 / 9.60 | 4.70 / 3.61 / 6.02 | 2 / 1 / 5 |
| Gradual | 2 | 9.8 / 9.9 / — | 5.38 / 7.15 / — | 4.22 / 4.41 / — | 2 / 5 / — |
| Parallel | 1 | 8.9 / 9.0 / — | 5.28 / 11.99 / — | 5.28 / 36.98 / — | 1 / 10 / — |
| Serial first page | 1 | 9.8 / 9.6 / 9.8 | 3.44 / 5.09 / 4.10 | 4.03 / 5.97 / 3.98 | 0 / 1 / 0 |
| Gradual | 1 | 9.5 / 9.5 / 9.8 | 4.05 / 3.48 / 4.46 | 4.05 / 5.10 / 5.35 | 1 / 1 / 0 |

With four readers, gradual startup limits outstanding reads to one on the first nonempty page, then two on the second, then restores full parallelism and lookahead. At one chunk its median p99 was 4.05 ms, just 0.05 ms below the simpler serial-first-page setting. This small sample does not establish a reliable advantage for the experimental setting. At two chunks the worst rolling window in rampE1 began 786 queries into the build. Startup p99 alone misses that spike.

Both controls and all 16 rebuilds passed final counters, zero failures and 0 ms reported drain. Trace validation checked stage sums, actor overlap, 12,000 samples and matching target order. Matched control p99 ranged from 1.44–1.55 ms in D and 2.54–2.59 ms in E. F reuses E's control. Another Java process was present at low CPU use. These are local results with short windows, shared controls and variable background load. Defaults and query visibility semantics are unchanged.

### Reproduce the comparison

Use the preceding two-minute setup with both traces, JDK 25, 512 MiB heap, 20,000 keys, 1,000 commands/s, 100 queries/s, four targets, cap 100, offset 12 and a fresh schema and JVM per run. Use the G–O launcher below, taking the flag from `$id[-1]`. Pass `page=1000 readers=4 inflight=2` or `inflight=1` for names containing Solo. Set the JVM properties `-Dreactivecqrs.rebuild.serial-first-page=true` only for stage and `-Dreactivecqrs.rebuild.ramp-readers=true` only for ramp. Set both false for plain and ref, and the unused property false in each variant.

Run refD0, plainD1, stageD1, rampD1, stageSoloD1, rampSoloD1, plainSoloD1. Reverse that list for E, replacing D with E. Finish with stageSoloF1, plainF1, rampSoloF1, stageF1. Use replay_windows.py with the rebuild CSVs and query_trace.py with the corresponding control and each rebuild. Peak start is zero-based within the build, with a dash when no query exceeds 10 ms.

## Reading the trace

The trace is local to one JVM. Each sampled request uses a fresh message with a monotonic clock. The intervals add up to the original client latency, measured from just before launching the paired command through the query completion callback. Lateness relative to the intended send schedule is separate.

| CSV field | Interval |
|---|---|
| at, target, phase | Dispatch time relative to workload start in ns, target 0–3 (state, events, state plus events, fourth), phase 0 normal, 1 building, 2 retiring |
| dispatch | Paired command launch and query preparation |
| route | Query ask through the supervisor's forwarding point, including its queue and scheduling |
| mailbox | Forwarding through entry into the projection before its flush, including scheduling and handler selection |
| flush | Projection entry to query handler start, including pending grouped writes |
| acquire | Handler start through entry into the read-only session, including pool checkout and session setup |
| read | Uncached document lookup inside the session, including SQL, JDBC and decoding |
| release | End of lookup through leaving the read-only session |
| reply | Reply send through completion callback |
| total | Sum of the eight intervals in ns |

The follow-up records overlap with earlier turns of the same projection in a bounded ring. `priorQueries` includes those queries' own flushes. `priorFlushes` covers explicit `FlushGroup` messages. `priorOther` includes deliveries, control messages and any writes triggered inside those handlers. The balance is time outside recorded turns, including scheduling, actor infrastructure and overwritten samples. All are elapsed times. A handler can be blocked on a database operation or paused by the JVM. These fields subdivide mailbox time and must not be added to total latency.

The analysis script validates stage sums, target order and sample counts. It reports nearest-rank percentiles and averages the component durations of the same slowest 1% of queries, rounded up to whole requests. Component percentiles cannot be added to reconstruct end-to-end p99.

## Reproduce

Use the [benchmark database setup](README.md) on an isolated local database. From the repository root in PowerShell, compile once and launch each JVM sequentially. The classpath command below uses the Windows path separator.

```powershell
New-Item -ItemType Directory -Force target | Out-Null
sbt "bench/Compile/compile" "export bench/Compile/fullClasspath" *> target/query-compile.log
$cp = Get-Content target/query-compile.log | Where-Object { $_ -match 'bench.*classes;' } | Select-Object -Last 1
foreach ($id in 'a0','b1','c1','d0','e0','f1') {
  $flag = $id.Substring(1)
  $offset = if ($id -in 'e0','f1') { 12 } else { 0 }
  java -Xmx512m "-Dbench.queryTrace=target/query-$id.csv" "-Xlog:gc:file=target/query-$id.gc" -cp $cp io.reactivecqrs.bench.Sustained minutes=2 keys=20000 rate=1000 queries=100 "rebuild=$flag" probe=1 "offset=$offset" *> "target/query-$id.log"
  if ($LASTEXITCODE) { throw "Failed run $id" }
}
py bench/query_trace.py target/query-a0.csv target/query-b1.csv
py bench/query_trace.py target/query-d0.csv target/query-c1.csv
py bench/query_trace.py target/query-e0.csv target/query-f1.csv
```

The original A–D runs preceded the actor-turn breakdown. Reproduction with the current source collects that extra detail for every traced run. Omit the trace property for routine sustained runs. The CSV is written once after requests complete.

For G–O use the same exported classpath and fresh output names. Run from the repository root. G–L used the previous benchmark binary with its default four readers. The following uses the updated benchmark with equivalent settings.

```powershell
foreach ($id in 'g0','h1','i1','j0','k0','l1','m0','n1','o1') {
  $minutes = if ($id -in 'k0','l1') { 5 } else { 2 }
  $readers = if ($id -eq 'o1') { 2 } else { 4 }
  $extra = @()
  if ($id -in 'm0','n1','o1') { $extra = @("-Dbench.transactionTrace=target/tx-$id.csv") }
  java -Xmx512m @extra "-Dbench.queryTrace=target/query-$id.csv" "-Xlog:gc:file=target/query-$id.gc" -cp $cp io.reactivecqrs.bench.Sustained "minutes=$minutes" keys=20000 rate=1000 queries=100 "rebuild=$($id[1])" probe=1 offset=12 "readers=$readers" *> "target/query-$id.log"
  if ($LASTEXITCODE -or !(Select-String -Path "target/query-$id.log" -Pattern MEDIAN)) { throw "Failed run $id" }
}
foreach ($pair in 'g0h1','j0i1','k0l1','m0n1','m0o1') {
  py bench/query_trace.py "target/query-$($pair.Substring(0,2)).csv" "target/query-$($pair.Substring(2)).csv"
}
foreach ($id in 'n1','o1') {
  py -B bench/transaction_trace.py "target/query-$id.csv" target/tx-m0.csv "target/tx-$id.csv"
}
```
