# Query latency during rebuilds on ReactiveCQRS 1.0.12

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

The [analysis script](../../bench/query_trace.py) validates stage sums, target order and sample counts. It reports nearest-rank percentiles and averages the component durations of the same slowest 1% of queries, rounded up to whole requests. Component percentiles cannot be added to reconstruct end-to-end p99.

## Reproduce

Use the [benchmark database setup](README.md) on an isolated local database. From the repository root in PowerShell, compile once and launch each JVM sequentially. The classpath command below uses the Windows path separator.

```powershell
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
