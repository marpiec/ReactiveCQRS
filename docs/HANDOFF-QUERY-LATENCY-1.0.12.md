# ReactiveCQRS query latency handoff

**Resume on a quiet machine.** The user wants query instrumentation, matched rebuild and no-rebuild benchmarks, bottleneck identification and evidence-based proposals. The user paused the experiment to move environments. Preserve the current edits. No runtime optimization was attempted.

## What to transfer

Base is `969bb16b` on master, version 1.0.12. All work below is uncommitted. A fresh clone or plain `git diff` alone misses new files. Copy these paths over the same base, preserving directories.

- [Architecture review](ARCHITECTURE-REVIEW-1.0.12.md) from the previous turn and [partial benchmark report](perf/query-latency-1.0.12.md) with commands, definitions and A–D results. The [performance index](perf/README.md) links the report.
- [Sustained](../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala) and [Python analysis](../bench/query_trace.py). Python uses only the standard library.
- Under `core/src/main/scala/io/reactivecqrs/core/`, copy `projection/LocalQueryTrace.scala` (new), `projection/ProjectionActor.scala` and `rebuild/Projections.scala`. The two actor hooks timestamp forwarding and pre-flush entry for a single-use local trace message. Never compare monotonic timestamps across JVMs.
- Historical data lives in ignored `target/query-*.csv`, corresponding logs and GC files, plus `target/query-processes.txt`. Save those separately before reusing run names. Regenerate the classpath on the new machine.

## Update before pushing

F completed successfully. The [follow-up analysis](perf/query-latency-1.0.12.md#follow-up-with-the-rebuild-shifted-12-seconds) verified the actor-turn breakdown. All 58 focused core tests passed. Check the testdomain result separately. Use the pushed branch for transfer. The earlier archive covers A–E only.

## Original state at 15:05 local time on 22 December 2026

Both instrumentation revisions compiled. A, B, C, D and E each passed the harness checks for 120,000 increments, 12,000 queries, final counters and outbox drain. A–D used the original eight-stage trace. E and F use the additional actor-turn ring and a 12-second offset from minute reporting. E is the control. Its second-minute p99 of 42.89 ms is **not** a matched-window result.

F was running on the original machine when the user requested handoff. Session `95186` launched E and F. A watcher in session `51506` samples Java process CPU and starts focused tests after `target/query-f1.csv` appears. These sessions may be inaccessible after moving. Check for a successful `MEDIAN` line and no later exception in `target/query-f1.log`, then check `target/query-tests.log`. A CSV alone precedes the final fourth-projection validation. Do not claim F or the tests passed without checking. If the machine stopped, an isolated benchmark schema may remain. Do not remove unrelated schemas or terminate other Java processes.

## Evidence so far

The host was busy with other Java processes associated with Neula, with changing CPU consumption. The data identifies where requests waited. It cannot establish an isolated rebuild penalty. See the report for the matching method.

| Matched query p99 in ms | Control | Rebuild | Control after first 1,000 queries | Rebuild after first 1,000 queries |
|---|---:|---:|---:|---:|
| A vs B | 100.07 | 157.16 | 13.58 | 89.97 |
| D vs C | 28.85 | 678.29 | 10.58 | 54.09 |

- In B and C, mailbox wait dominated 61 of 62 slowest-one-percent queries combined. Mean mailbox times for these tails were 283 and 641 ms. Pre-query flush averaged 24 and 41 ms. Query session acquisition averaged under 0.01 ms and document reads under 1 ms. This leaves write-side database contention, actor scheduling and JVM pauses open.
- Supervisor routing spiked near rebuild start and activation in B. There is no per-registry-call evidence yet. Don't blame status polling solely from routing times.
- The sender sorts percentiles and reads outbox status at the minute boundary. The first minute-two query was 127–329 ms late across A–D. Catch-up creates a burst exactly when the original rebuild starts. C also showed severe fourth-target queuing well after activation. Measure recovery separately.
- Event-based targets 1 and 3 use read-modify-write with a no-op cache. State targets 0 and 2 generally overwrite. The event targets accounted for 317 of 378 queries over 50 ms in B and 441 of 567 in C. Different listener semantics and the fourth target's replacement confound this comparison.

## Next actions

1. Follow [the reproduction section](perf/query-latency-1.0.12.md#reproduce). Use JDK 25, local PostgreSQL configured for the benchmark, a fresh JVM and schema each time. Create `target` first on a clean checkout. On Windows the original launcher was `java -jar "C:/Program Files (x86)/sbt/bin/sbt-launch.jar"`. Avoid competing imports, Neula activity, compilation and tests during measurement.
2. Prefer **offset=12 on both members of every quiet pair**. Run at least two pairs in opposite orders, ideally three. Keep the four targets, 20,000 keys, 512 MiB heap, 1,000 commands/s and 100 queries/s. Start with two minutes and extend to five for confirmation. Confirm the whole rebuild fits inside the load interval. Keep noisy data separate.
3. Run `py bench/query_trace.py target/query-e0.csv target/query-f1.csv` for any completed follow-up. Supply `1000` as a third argument to skip 1,000 scheduled queries if the build window is long enough. Verify that prior-turn columns are populated and sum to no more than mailbox time. The breakdown had compiled but had not been analyzed at handoff.
4. If earlier flushes or delivery handlers dominate, measure transaction duration, versions per group and listener SQL before trying a smaller group or a lower rebuild reader count. If unaccounted time dominates, correlate dispatcher and GC pauses. If routing dominates, vary status polling alone and time registry calls. Preserve the pre-query write visibility barrier. Do not introduce a concurrent cache reader without resolving F308.
5. Run `sbt -J-Djdk.net.unixdomain.tmpdir=C:/tmp "core/testOnly *ProjectionGroupsSpec *ProjectionDeliverySpec" "testdomain/testOnly *ProjectionsSpec"` if tests are missing. Check both suites' summaries. The full suite has not been run for this instrumentation.
6. Update the report with quiet matched windows, per-target results, actor-turn breakdown, checks, limitations and prioritized proposals. The current task calls for proposals. Keep any later optimization in a separately measured change.
