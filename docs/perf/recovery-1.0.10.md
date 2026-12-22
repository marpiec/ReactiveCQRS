# Recovery and projection load validation · 1.0.10

22 December 2026 · Local changes on top of `67def0c2` · [Handoff](../REACTIVE-CQRS-HANDOFF.md)

## Correctness

The local sequential run passed 499 core, 323 testdomain and 110 examples tests. Four failures were reproduced before their respective fixes.

| Scenario | Failure mode | Passing check |
|---|---|---|
| Refused deletion sweep | Reconciliation finished and could clear the catch-up obligation even though deleted documents remained | The supervisor keeps the marker across restart, reports ReplacementRequired and clears it after a full replacement. Until then a host must treat the read model as incomplete. |
| Stalled bulk restore | The builder waited for a sleeping reader | A one-second test deadline interrupts it, retries the page and recovers every note. The production default is two minutes per ordered initial result. |
| Blocked outbox head and continuing appends | Neither end included a missed delivery in the middle | A forward cursor reaches it while the blocked head remains in the sample. The walk uses a fixed endpoint. |
| Rotating sample | A row returning after a one-poll absence was immediately republished again | Retaining the previous poll's retry history prevents the extra attempt. Latest status counts only current rows. |

The outbox test uses a three-row scan cap to force the boundary. It establishes sample coverage. A saturated delivery budget, continuous poller restarts or indefinitely unavailable subscribers can still delay actual delivery.

## Cluster handover

[ClusterProcesses](../../examples/src/test/scala/io/reactivecqrs/examples/e2/ClusterProcesses.scala) ran three local JVMs with independent actor systems and pools, loopback remoting, a shared PostgreSQL test schema and one code version. The first cluster deployment has no legacy protocol requirement.

- Orderly departure of the oldest node passed.
- Abrupt loss of the oldest node passed. The parent terminated only its own seed child. One application query initially missed the version during a preliminary run. Its two-second wait expires before a newly started poller's first ten-second delay. The final check polls for convergence within a bounded interval without sending another command.
- Both scenarios required both survivors to see version 3 and two cart items, and required the durable outbox to drain. The write was issued during handover. This is an eventual recovery test. It gives no two-second availability guarantee.

Docker's engine was unavailable and kubectl had no current context. Separate JVMs exercise process loss and TCP remoting on one host. No multi-host partition or Kubernetes deployment was exercised.

## Counters under load

[Sustained](../../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala) ran on Windows, JDK 25, local PostgreSQL, a fresh schema and a 512 MiB benchmark heap. The main runs lasted five minutes with 20,000 counters, 1,000 commands/s and 100 queries/s. Each issued 300,000 increments. Four in five target the hottest 5% of keys. Three projections measure freshness and a fourth is rebuilt two minutes into the run. The separate cluster check did not run concurrently.

The control issued queries to the three measured projections and finished the rebuild in 10.7 s. Its query p99 in the preceding, rebuild and following minutes was 3.64, 18.06 and 5.02 ms respectively. The earlier smaller smoke run (5,000 keys for three minutes) completed the rebuild in 3.1 s. The smaller run overlapped other local work. Neither control isolates the cost of retirement.

The three instrumented runs sent a quarter of queries to the serving instance of the fourth projection. Requests are grouped by their phase at dispatch. Building runs from the rebuild request to observing the accepted build number as active. Retirement ends when the old record disappears from the registry. Polling adds uncertainty to these boundaries. Normal includes startup and warmup. Command and query percentiles below are per phase, in milliseconds.

| Run | Phase | Commands | Command p99 | Queries | Query p99 | Queries to fourth | Fourth p99 |
|---|---|---:|---:|---:|---:|---:|---:|
| A | normal | 285674 | 10.26 | 28567 | 65.08 | 7142 | 92.07 |
| A | building | 14138 | 24.70 | 1414 | 104.88 | 353 | 126.15 |
| A | retiring | 188 | 4.78 | 19 | 13.66 | 5 | 13.66 |
| B | normal | 289351 | 78.26 | 28935 | 3937.12 | 7234 | 3766.99 |
| B | building | 10475 | 17.26 | 1048 | 107.93 | 262 | 121.83 |
| B | retiring | 174 | 3.84 | 17 | 7.27 | 4 | 1.10 |
| C | normal | 263568 | 44.30 | 26356 | 1249.06 | 6589 | 1198.33 |
| C | building | 34554 | 77.69 | 3456 | 1603.83 | 864 | 1537.65 |
| C | retiring | 1878 | 58.63 | 188 | 1749.15 | 47 | 474.49 |

All three completed with zero failures. Rebuilds took 14.0 s (A), 10.3 s (B) and 34.4 s (C). The observed retirement intervals in A and B included just 19 and 17 queries respectively. Their p99 values are effectively maxima. Do not rank implementations from these observations.

**Concurrent activity matters.** A separate Neula JVM started during B. In the last minute of B, query p99 reached 4,432.80 ms and dispatch lateness p99 reached 693.60 ms. The user reported a database dump import. The observed psql process started at 09:16:37, after B and before C began at 09:17:11. No Neula main JVM was seen in 29 checks during C. In C, per-minute dispatch lateness p99 stayed below 17 ms while query p99 reached 1,582.62 ms. PostgreSQL server-wide WAL rose from 691 MB in A to 7,771 MB in C. That measurement covers all server activity, so C's WAL per command cannot be attributed to ReactiveCQRS. The percentage of HOT updates on the benchmark subscriptions table fell from 99.9% to 50.1%. The observations are consistent with competing work. We did not isolate the cause. Treat B and C as correctness checks under contention and exclude them from latency baselines.

The instrumented driver checks all replies, outbox drain, aggregate totals for all three measured projections and each rebuilt counter including its creation event. Minute and phase outputs are preserved in [the run log](recovery-1.0.10.txt). Repeated runs on one development host cannot establish production capacity. Next measure sustained saturation, larger state roots and enough retired rows to capture a meaningful latency distribution.

## After the database import

On 22 December we repeated the instrumented workload in two fresh JVMs, D and E, with the same compiled classes as C. [Raw output for D and E](post-import-1.0.10.txt). Both passed the final state checks. In total 600,000 commands and 60,000 queries completed with zero failures. The outbox was empty at every minute boundary and drained in 1 ms at the end of each run.

| Metric | A | B · competing JVM | C · import | D · after | E · after |
|---|---:|---:|---:|---:|---:|
| Rebuild seconds | 14.0 | 10.3 | 34.4 | 10.2 | 14.1 |
| Command p99 during build, ms | 24.70 | 17.26 | 77.69 | 19.51 | 32.99 |
| Query p99 during build, ms | 104.88 | 107.93 | 1603.83 | 112.00 | 270.65 |
| Fourth projection query p99 during build, ms | 126.15 | 121.83 | 1537.65 | 123.27 | 433.60 |
| State p95, ms | 14.15 | 248.60 | 561.59 | 7.64 | 7.43 |
| Events p95, ms | 24.91 | 3127.75 | 598.01 | 9.30 | 9.42 |
| State plus events p95, ms | 14.43 | 232.98 | 582.98 | 7.60 | 7.39 |
| Subscription HOT updates | 99.9% | 99.4% | 50.1% | 99.7% | 99.8% |
| Server WAL, MB | 691 | 914 | 7771 | 2121 | 1194 |

Projection p95 values are medians of four minute-level percentiles after warmup. Build metrics cover requests dispatched during the measured build only. D and E agree within 3% on warm projection p95, although build duration and query tails remain variable. E had a warmup query p99 of 1,843.16 ms, which also affects its normal-phase p99. Only 18 and 17 queries fell in retirement, five each to the fourth projection. These samples cannot establish retirement tail latency.

The post-import results are consistent with reduced contention. The initial process check found no import tool or Neula server. Periodic monitoring did not return usable counts, so the machine cannot be certified idle. Server WAL remained above A. The import is a plausible contributor to C and cannot explain all earlier spikes.

## Reproduction on a dedicated local test database

From the repository root, use a fresh JVM for each run. The cluster harness requires the default local test database. Run the load command in a quiet environment and omit `probe=1` for the control. Keep the heap setting on the forked JVM. The original measurements used the compiled classpaths and a direct Java launch.

```powershell
sbt -J-Djdk.net.unixdomain.tmpdir=C:/tmp "core/test" "testdomain/test" "examples/test"
sbt "examples/Test/compile" "examples/Test/fullClasspath" "bench/Compile/fullClasspath"
$env:JAVA_TOOL_OPTIONS = "-Djdk.net.unixdomain.tmpdir=C:/tmp"
$tests = Get-Content examples/target/streams/test/fullClasspath/_global/streams/export
java -Xmx512m -cp $tests io.reactivecqrs.examples.e2.ClusterProcesses
java -Xmx512m -cp $tests io.reactivecqrs.examples.e2.ClusterProcesses loss
$bench = Get-Content bench/target/streams/compile/fullClasspath/_global/streams/export
java -Xmx512m -cp $bench io.reactivecqrs.bench.Sustained minutes=5 keys=20000 rate=1000 queries=100 rebuild=1 probe=1
```
