# Sustained load · 1.0.9 · 22/12/2026

[Improvement plan](../IMPROVEMENT-PLAN.md) (M1, S1) · [Benchmark source](../../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala)

All numbers here are measured, on one Windows 11 machine with JDK 25 and PostgreSQL on the same machine.

## The run

`bench/runMain io.reactivecqrs.bench.Sustained minutes=10 keys=50000 fillfactor=0` (or `85`): 1 000 commands a second for ten
minutes, sent on time whatever the answers take, on 50 000 counters, four of five commands to a twentieth of them. Three
projections take them (a state listener, an events listener, both), 100 queries a second ask them, and a fourth projection is
rebuilt from the sixth minute on. Every run is a new JVM and a new schema.

"Changed" sets `fillfactor = 85, autovacuum_vacuum_scale_factor = 0.02` on `subscriptions` and `aggregates`. The order was
defaults, changed, changed, defaults. Other work ran on the machine during the first two runs.

## Results

Medians of minutes 2 to 10, in milliseconds. Projection times run from the command's sending to the listener's commit. "Late" is how
late the sender itself was. No command or query failed, and the outbox was empty after each run.

| Run | Command p95 / p99 | State p95 | Events p95 | Both p95 | Query p95 | Late p99 | Rebuild, s | WAL, MB | WAL per command, B | `subscriptions`: index-free updates, % | size, MB | autovacuums | `aggregates`: index-free updates, % | size, MB | autovacuums |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 · defaults | 1.64 / 4.57 | 4.19 | 5.70 | 4.30 | 2.06 | 12.19 | 42.2 | 1611 | 2815 | 98.6 | 25.5 → 33.9 | 2 | 98.8 | 10.4 → 11.5 | 2 |
| 2 · changed | 1.74 / 5.94 | 5.01 | 7.13 | 5.07 | 2.54 | 12.60 | 31.7 | 1517 | 2650 | 99.5 | 27.4 → 35.2 | 8 | 99.5 | 11.1 → 11.7 | 9 |
| 3 · changed | 1.42 / 4.37 | 3.52 | 4.30 | 3.46 | 1.82 | 11.90 | 29.8 | 1509 | 2636 | 99.5 | 27.4 → 35.4 | 9 | 99.6 | 11.1 → 11.6 | 10 |
| 4 · defaults | 1.31 / 4.30 | 3.20 | 3.87 | 3.22 | 1.70 | 12.08 | 44.6 | 1591 | 2781 | 98.6 | 25.7 → 34.0 | 2 | 99.0 | 10.3 → 11.9 | 1 |

Events p95 minute by minute:

| Run | 1 | 2 | 3 | 4 | 5 | 6 (rebuild) | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 · defaults | 5.92 | 3.68 | 4.30 | 4.30 | 8.48 | 15.31 | 6.03 | 4.76 | 10.73 | 5.70 |
| 2 · changed | 7.89 | 6.85 | 6.84 | 7.13 | 10.19 | 14.00 | 4.92 | 6.00 | 44.74 | 30.72 |
| 3 · changed | 5.53 | 3.43 | 6.66 | 4.30 | 8.89 | 14.33 | 3.71 | 5.53 | 3.91 | 3.76 |
| 4 · defaults | 4.11 | 3.87 | 3.47 | 3.50 | 7.56 | 17.41 | 5.21 | 6.53 | 3.18 | 3.38 |

## What they show

- **The table settings (S1).** Both changed runs wrote 5 to 6% less WAL than both default runs, and their rebuild took 30 to 32 s
  instead of 42 to 45 s. `subscriptions` ended 4% larger. The projections' p95 differs more between runs of the same settings than between the
  settings, so it shows nothing. New tables get the settings (1.0.10).
- **The bench's own noise (M1).** The aim was that two runs of the same code agree within 10% on the projections' p95. **They do not:**
  events p95 was 5.70 and 3.87 ms with the defaults, 7.13 and 4.30 ms with the change. The first of each pair shared the
  machine with other work, so this run cannot say what a quiet machine gives. Differences below a factor of two in these
  percentiles need more runs. WAL, table sizes and index-free updates repeat within 2%.
- **Load.** At 1 000 commands a second nothing queues: the outbox is empty at the end of every minute, and the rebuild's minute costs
  the projections 3 to 4 times their usual p95, some 15 ms.

## Not measured

Several nodes (the variant on Neula's `kind` cluster), tables of many millions of rows, a disk that is not local, and documents
or handlers of a real application.
