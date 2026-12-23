# ReactiveCQRS improvement plan

**Revised 21/12/2026 · base commit `1d15cd7b` (1.0.9) · state of 22/12/2026: the library's part of stages 1 to 4 is implemented in 1.0.10 (commit `67def0c2`), not released**

[Done](#done) tracks the implementation. The [sustained benchmark and S1](perf/sustained-1.0.9.md) have results. Repeatability, placement and real network tests remain open. The first production cluster will start on the new protocol. No legacy cluster rollout is required. See the [handoff](REACTIVE-CQRS-HANDOFF.md) for the follow-up work after `67def0c2`.

**How to read it.** *Code*: read in the code at the base commit. *Measured*: from a report named next to the number. *Estimated*: arithmetic, shown. A gain without a number is not known yet. Sizes are estimates of the change, not of time: S is a few lines and their tests, M one component, L needs a design first. F- and D-numbers are in [KNOWN-ISSUES](KNOWN-ISSUES.md).

## In short

1. **Fix five correctness problems first** (C5–C9; done). They sit in the code that the performance work would change, and two of them can leave erased or stale data in a read model.
2. **Decide the cluster's shape before the first cluster runs.** No cluster is deployed, so message formats, owner placement and singleton placement can still change without a mixed-version rollout. After the first deployment, each of them needs a full stop or a compatibility layer.
3. **The largest cluster limit is placement, not SQL.** Every managed projection, its queries and its builds, every saga runner and the outbox poller run on one node, the oldest. More nodes add command capacity only.
4. **An operator can be told "done" while something waits.** Neula's status, guides and commands cover the usual problems. But some waits of a rebuild reach only the log, and the answers to "what is wrong?" are spread over six places. The library now answers it in one place (O1, O2); Neula has yet to show it.
5. **Measure before the larger changes.** The library now reports the lag, group sizes, retries and build times (M1). Most acceptance criteria of stages 3 and 4 are not measured yet, so the gains there are expected, not proved.

## Order

| Stage | Work | Size | Why at this point | State, 22/12/2026 |
|---|---|---|---|---|
| 1 | C5 · A targeted rebuild silences a first build (F281) | S | Silent stale data; one condition | done |
| 1 | C6 · A failed reset drops an erasure's rebuild (F283) | S | Erased values can come back | done |
| 1 | C7 · Live events taken for history (F302) | S | Pushes and side effects are skipped | done |
| 1 | C8 · One rule for database failures (F301, F303, F290) | M | Endless retries, and a blocked projection thread | done |
| 1 | C9 · A window that never opens again (F298) | S | A stalled projection until a restart | done |
| 1 | O1 · Every wait of a rebuild shows in the status | S–M | A status can say "done" too early | library done; Neula open |
| 2 | M1 · Metrics and a sustained benchmark (F335) | M | Every later stage is judged by it | done, but its two runs do not agree within 10% |
| 2 | O2 · One list of problems, each with its command | M | Before administrators outside Neula update by themselves | library done; Neula open |
| 2 | O3 · The cause and the right advice, locks included | M | Uses C8's sorting of failures | library done; Neula open |
| 2 | O4 · The plan before an update, the report after it | M | Choosing a mode without knowing its cost | library done; Neula open |
| 3 | C10 · Fault tests on several nodes | M | C3 is not proved under message loss | done |
| 3 | A3 · Deliveries by reference (F365) | M | A state over 248 KiB never reaches another node | step 1 done; step 2 only if measured |
| 3 | A4 · Sharded owners for the busy types (F329) | M | Changing it later needs a full stop | steps 1 and 2 done; 3 open |
| 3 | A5 · Faster re-delivery after a lost node | S | 3.5 minutes stale before it | done |
| 3 | A2, step 1 · Nodes for the singletons | S | Configuration and a test | done |
| 3 | O5 · One status for a whole cluster | M | Each node writes its own today | library done; Neula open |
| 4 | B5 · Retirement off the supervisor (F217, F305) | M | Queries wait behind it after every switch | done |
| 4 | A6 · Separate threads for owners, projections and builds | M | One slow group of actors stalls the others | done |
| 4 | B2 · One read per aggregate in a build | S–M | Two of three queries are avoidable | done |
| 4 | B1, then B3 · Bounded states, then no barriers | M | B3 is unsafe without B1 | done |
| 4 | S1 · Table settings for the hot tables | S | An experiment, no code path changes | done |
| 5 | B4 · A turn for the wide repairs; D1 · Outbox recovery (F299, F300) | S | Taken early: small, and beside B5 and A5 | done |
| 5 | A2 step 2, A7, A8, D3, P3, P4, A1 | — | Only when M1 shows the need | open |

What is open of stage 3 must end before the first cluster deployment. Release each item alone. Track O changes both repositories: the library says what it knows, and Neula shows it.

## Done

Follow-up after `67def0c2` passed 499 core, 323 testdomain and 110 examples tests. See
[recovery and load validation](perf/recovery-1.0.10.md) for the separate-process and heap checks.

| Item | Result | Left open |
|---|---|---|
| C1 · One owner per physical table (F361) | Claims are checked by physical name, also without the unique index | — |
| C2 · Unfinished builds of an older context are abandoned (F362) | The active build keeps serving when the new build fails | A crash between the abandon and the replacement is not tested |
| C3 · Every bus confirms an added build (F364) | The slot, the removals and the switch wait for it | C10 |
| C4 · F363, F311, F313 | A refused sweep keeps the catch-up marker, blocks purge and is listed as `READ_MODEL_NEEDS_REBUILD` (F405) | Neula has to show the new state and code |
| P1 · No read before a full replacement | 2 400 fewer reads per 2 400 commands (measured) | Large unchanged documents cost about the same as before |
| P2 · Grouped subscription writes (D100) | About 2 400 statements became 41 to 64 at 4 000 commands/s (measured) | [All-new replay groups](perf/postgres-speed-1.0.12.md) also batch inserts. Live creates and groups under eight keys go one at a time |
| C5 · F281 | `ServeUnchanged` goes only to an instance other than the one being built | — |
| C6 · F283 | A build's failed reset is tried again and holds its switch; the active build's while the database failed, else the requester is refused | The reset is still one transaction (F217) |
| C7 · F302 | History is only what lies below the first live version of an aggregate that was reset, or old events of an unmanaged projection | — |
| C8 · F301, F303, F290 | `DatabaseFailure` names seven kinds. What waits shows at once and is recorded after one hour. A group refused for any work waits whole. Owners catch up by the events they lack | — |
| C9 · F298 | A pull is one of the messages that go with nothing else in flight | — |
| M1, metrics · F335 | Age, transactions, batches, retries, fallbacks, mailbox and query time per projection; build phases and drops; the bus gauge keeps one name per projection ([ARCHITECTURE §14](ARCHITECTURE.md#14-metrics-r19-d56)) | Bytes sent and time spent measuring per publication are not reported: the bus no longer serializes to measure (A3) |
| M1, sustained benchmark | [Sustained](../bench/src/main/scala/io/reactivecqrs/bench/Sustained.scala) runs three projections, a stream of queries and a rebuild at a fixed rate for minutes | Two runs of the same code do not agree within 10% on p95 ([results](perf/sustained-1.0.9.md)). The three-node variant on `kind` is open |
| O1, library · F366 | `GetBuilds` says what a build waits for, what the serving build does and what could not be dropped | Neula shows none of it yet |
| O2, O3, O5, library | `Operations.start` on each node; `GetProblems` answers for the whole cluster with stable codes, a severity and the actions; `DatabaseSessions` names the sessions that hold locks | Neula: `operator.sh problems`, the status, the playbook's entry per code |
| O4, library | `UpdatePlan.read` says what the next start builds and why; `projection_history` keeps each finished build | Neula: the plan in the check, `update.sh report`; the acceptance test on a real copy |
| C10 | ClusterFaultsSpec covers message faults. ClusterProcesses verifies handover and abrupt seed loss across three JVMs | Test partitions and healing on separate machines |
| A3, step 1 · F365, F331 | A delivery over the limit goes as a reference; the subscriber reads the versions from the store, with the state at the delivered version. Both cases failed first on two nodes | Step 2 (a lower threshold) only if measured |
| A4, steps 1 and 2 · F329 | Command sizes are estimated; only one near the limit, and the first of each class, is serialized | Step 2: Neula's 1057 commands and 19 answers cross nodes, after 8 types were mended (measured by its sweep test, 22/12/2026). Open: step 3 (`Local` against `Sharded` on three nodes) |
| A5 | The three-process E2 check verified the last delivery and empty outbox after seed loss | Repeat with loss of a non-singleton node under sustained load |
| A2, step 1 | One setting, `pekko.cluster.singleton.role`, on every node; the other nodes start only proxies (`SingletonRolesSpec`) | Step 2 |
| B5 · F305, F217 (the drop) | A child of the supervisor drops, by key and page by page, and tries a failed drop again every 10 minutes | Query p99 during a drop of 5 million rows was not measured |
| A6 | Three dispatchers: owners 32 threads, projections 16, builds 8 (estimates); one warning when the pool has fewer connections than they need | Command p99 with every projection's table locked was not measured; a test shows that commands keep their threads |
| B2 | A state costs one statement; the squash point is read with the events | Several short aggregates in one statement: not planned |
| B1 | Checked counter rebuilds under a 512 MiB heap | Stress large state roots and interrupt-resistant drivers |
| B3 | Bounded read-ahead, ordered emission, and a wait for each aggregate that doubles when it was not enough (F404) | Profile long mixed histories |
| B4 | Rebuilds of a type or an organization, and catch-ups, take turns of their own (`repairsAtOnce`, 2), the smaller first; one aggregate's never waits | Per runtime, as the build slots: A2 step 2 must make both cluster-wide |
| D1 · F300, F299 | A poll goes on through what waits between the oldest and the newest, a quarter of its re-publications at a time (F403) | Test frequent poller restarts: each begins the walk again |

All suites passed on the base commit's code on 21/12/2026: 429 core, 276 testdomain and 110 examples tests. On the state of 22/12/2026, after the two reviews and the live test: 498 core, 321 testdomain and 110 examples tests, all passed (measured, one module after another).

Projection p95 at 4 000 commands/s, before and after P1 and P2, in milliseconds (measured, [projection-updates-1.0.9](perf/projection-updates-1.0.9.md)):

| Listener | Two-pass comparison | Later single repeat |
|---|---:|---:|
| Events | 190.6 → 131.0 | 191.9 → 63.9 |
| State | 250.1 → 37.0 | 176.4 → 17.1 |

At 2 000 commands/s the events result is inconclusive. Rebuilds did not change. All of it is one projection, one local database and windows of about a second, so it does not predict production.

**Corrections to the draft:**

- **Build slots (B4)** already hold for the whole cluster in practice: they are per runtime, but every supervisor runs on the oldest node (of the singletons' role, if one is set). So do the turns of the repairs. Both stop holding once A2 step 2 spreads the supervisors.
- **State size in the window (D2):** each part is charged when it is sent. Only the admission check counts the state once for several parts.
- **A bus whose question gets lost (C3):** it asks again every tick until it is answered, both while it starts and later, so a lost answer is covered.
- **The command path (D3)** has no SQL to remove: one statement and one transaction per command (measured, [baseline-M7](perf/baseline-M7.md)).
- **Folding (P3)** moves to stage 5. In Neula's `projections/`, 84 of the 133 calls that change an existing document replace it whole, which P1 covers (counted in the source, 21/12/2026).
- **Parallel workers (P4)** move there too, but they matter to Neula: `BusinessEntity` (16 threads) and `FlowEngine` run in parallel mode, so they get neither grouped transactions nor P2 (code).
- **Mixed-version handling** is dropped from C1, C3 and C4, as no cluster is deployed.

## Stage 1 · Correctness

Done, C5 to C9.

### C5. A targeted rebuild must not silence a first build (F281)

**Fact (code).** While a projection's first build runs, `active` and `building` are the same instance. `startJob` sends `ServeUnchanged` whenever a build is in progress under `ServeStale`, so that instance acknowledges every later event without applying it. It switches in without a failure or a log line. Deletes acknowledged this way are lost for good. Neula does not use `ServeStale` today.

**Change.** Send `ServeUnchanged` only when the build is another instance than the active one, the check that `rebuild()` already makes. [Projections.scala](../core/src/main/scala/io/reactivecqrs/core/rebuild/Projections.scala)

**Test.** During a first build under `ServeStale`, rebuild one aggregate, then change and delete others: the changes arrive.

### C6. Keep a targeted rebuild whose reset failed (F283)

**Fact (code).** Any failure of the reset drops the job, and the build may then switch in. For an erasure during a build, the new build can hold the erased values after the rewriter reported the erasure complete.

**Change.** Run a failed reset again after `restartAfter`, as a stopped targeted builder does. Only a projection that does not implement `clearForRebuild` is refused at once. While a build's own job keeps failing, the build does not switch, and `GetBuilds` says why.

**Test.** A reset that fails once with a connection error during build 2: the old value is not served after the switch. One that always fails: no switch, and a reason in the status.

### C7. Tell live events from history (F302)

**Fact (code).** A gap at subscription version 0 marks what fills it as history. A retried failure at version 1 looks the same, as does a second event that arrives before the first from another node. Their pushes and side effects are then skipped.

**Change.** Mark history only for aggregates that this instance reset, and never while a failure is retried. Keep the mark until the gap is filled, also when it is given up and retried.

**Test.** Both cases of the note [PROJ-2](risk-assessment-2/projections.md), and F259's own spec.

### C8. One rule for database failures (F301, F303, F290; the draft's P5)

**Facts (code).**
- `Errors.transient` treats every SQLState of class 57 as passing, a statement timeout (57014) included, and every `SQLException` without a state. A statement that always times out is retried every 30 seconds for ever, without a failure record or a status entry.
- When a group of up to 100 aggregates fails, all are run again one at a time, also when the database is down. With Neula's connection wait of 30 seconds (`neula.conf`), a pool that stays empty holds the projection's thread for up to 50 minutes (estimated: 100 × 30 s). It answers no query meanwhile.
- An owner replays its whole aggregate after a conflict with another node and after a failed checkout.

**Change.**
1. Sort failures into *no connection*, *passing* and *the statement's own*. A statement timeout and a read-only server are not the listener's fault, but they must show.
2. On the first two, requeue the group whole with one back-off. Run one at a time only for the third.
3. After a long limit (one hour, to be decided) of passing failures, record the failure and name the database. Show waiting aggregates in `GetProjectionStatus` from the start.
4. An owner catches up by the events after its version; a failed checkout is answered without a restore.

**Tests.** A pool that is empty for one flush: one failed attempt, not 101. A database down for two minutes: no record left behind. One poison event among 100 aggregates: only its aggregate fails.

### C9. Lost messages must not shut a window (F298)

**Fact (code).** Messages past their deadline keep counting in the subscriber's window until a later message is answered. While they fill over half of it, nothing is pulled, and aggregates held behind are never admitted. If all traffic is on such aggregates, nothing is sent again until a restart. A message too large for the frame has the same effect, as the projection never answers it.

**Change.** With nothing sent and nothing being pulled, pull one aggregate whatever the presumed messages weigh. This is the exception live publications already have. [FlowControl.scala](../core/src/main/scala/io/reactivecqrs/core/eventbus/FlowControl.scala)

**Test.** The note [DLV-1](risk-assessment-2/delivery.md): a subscriber that loses its first messages gets the held aggregate within one deadline.

**Left in KNOWN-ISSUES, with their conditions:** F308 (needs a document cache together with parallel processing or readers outside the projection's actor; must be fixed before A7, and before a parallel projection gets a cache), F238 (needs subscribers per node that share state), and F346 (whether a state that cannot be restored should also fail the aggregate's event listeners: a decision for the owner).

## Stage 2 · Measurement

### M1. Metrics and a sustained benchmark

*The metrics are done. The sustained benchmark runs, and misses the aim below: with 1 000 commands a second the projections' p95 differed by
up to two thirds between runs of the same code (events: 5.70 and 3.87 ms, 7.13 and 4.30 ms; measured 22/12/2026,
[sustained-1.0.9](perf/sustained-1.0.9.md)). The first run of each pair shared the machine with other work. Repeat it on a quiet one
before judging a change by these percentiles.*

**Fact (code).** The library times commands and restores and counts events, failures and levels. It does not report how old an event is when a projection commits it, how large groups are, how often a group falls back, how long a query waits or how long a build phase takes. `reactivecqrs.bus.behind` is tagged with the instance's name, so every new build adds a series (F335).

**Change.** Add, tagged by projection name only:

| Metric | Answers |
|---|---|
| Age of the oldest event in a committed group | How stale is the read model? |
| Keys and events per transaction; fallbacks; retries | Does P2 apply here? Is C8 at work? |
| Wait of a query before it runs, and its run time | Is A7 or A6 needed? |
| Time per build phase, and from the switch to the end of the drop | B1–B5 |
| Serialized bytes and measuring time per publication to another node | A3, A8 |

The host reports its pool's waits. Tag F335's gauge with the projection's name. Never tag with ids, users or content.

**Benchmark.** Extend [ProjectionUpdates](../bench/src/main/scala/io/reactivecqrs/bench/ProjectionUpdates.scala) to ten minutes at a fixed rate with several projections, a query stream and one rebuild. Then run a three-node variant on Neula's `kind` cluster, which has load and node-loss scripts.

**Done when** two runs of the same code agree within 10% on projection p95. Otherwise find the noise first: in the short windows one variant gave 7.2 and 46.2 ms in two passes of the same code (measured, same report).

## Track O · What the operator sees during an update

### What exists today

Most of it is built, and stays (code and guides of `neula-server`, branch state of 21/12/2026; parts of it are not committed yet).

| The operator asks | Tool | Answer |
|---|---|---|
| Can I update? | `update.sh check` | Problems to resolve first, records that will need a decision, information. Changes nothing |
| Start it | `update.sh run` | Check, backup, start; one question. A new version changes nothing without an approval |
| What is going on? | `update.sh status` | The version, whether users can work, each read model's share and time left, whether it moves, the problems, the decisions |
| What stops it? | `operator.sh problems` | Each record that stops a read model, why, and the command that decides it |
| Decide a record | `operator.sh skip-gap ID`, `skip ID`, `withdraw ID` | One decision for every read model, now and later |
| Rebuild one read model | `operator.sh rebuild NAME` | Users keep working on the old build |
| Stop, start, go back | `update.sh stop`, `start`, `back` | A stop loses nothing; going back needs the backup |
| What do I do in this situation? | `docs/update-playbook.md` | 14 procedures, for a server, Compose and Kubernetes |

### Where it still fails the operator

| What happens | What the status says today | Item |
|---|---|---|
| A finished build waits for an event bus to confirm, for its targeted rebuilds, or because another process changed the registry | "done reading, switching in", without end, and no problem | O1 |
| The active build catches up after a rollback (C4), or a targeted rebuild runs | "done; every read model is up to date" | O1 |
| Old tables could not be dropped, or tables that nobody claims stay | nothing; only the log | O1 |
| Events could not be delivered, or a subscriber stopped | nothing; `GET outbox` and `GET delivery` answer in JSON, and no guide names them | O2 |
| A build cannot start because the application lacks an aggregate's context | "check that the database runs"; "needs no restart" | O3 |
| A build waits for a database lock | after 30 minutes: "can take long, or waits for a lock" | O3 |

*In O1 to O5 the library's changes are done (22/12/2026); Neula's are open.*

### O1. Every wait shows, and "done" means done

**Facts (code).** The supervisor knows why a finished build does not switch, but `GetBuildStatus` gives that reason only when no builder runs, in the field for retries. Neula does not look at that field once a build has caught up. A catch-up and a failed drop are in no answer at all.

**Change, library.**
- `Builds` gets `waitsFor: Option[Wait]`, a closed list with its data: a turn, a hold, failed records, targeted rebuilds, a bus's confirmation, a changed registry, a missing context.
- `Builds` also gets the active build's own work (`CatchingUp`, `RebuildingPart(target)`) and `notDropped`: builds and tables that stay, each with its reason.

**Change, Neula.** Show each of them in the status. An update is done only when no active build catches up. Tables that stay do not hold it back: they are a line under "Problems", with their size.

**Test.** For every `Wait` the status has its own text; a `match` without a default makes the compiler ask for a new one. A build held by a silent bus is never shown as "switching in" for more than a minute.

### O2. One list of problems, each with its command

**Fact (code).** To know everything that is wrong, an operator looks in six places: the status, `operator.sh problems`, and `GET restore-failures`, `online-jobs`, `outbox` and `delivery`. The last four answer in JSON.

**Change, library.** One question, `GetProblems`, to a small collector that asks the supervisors, the buses, the poller and the online jobs. Each problem has:

| Field | Example |
|---|---|
| Code, stable and searchable | `BUILD_WAITS_FOR_BUS` |
| Severity | needs a decision · tries again by itself · for information |
| Subject | read model, record number, table or job; never content |
| Since, and the cause | time; one line |
| What can be done | `Retry`, `SkipGap`, `Skip`, `RestartNode`, `CheckDatabase`, `CallSupport` |

A source that does not answer is itself a problem in the list, never an empty list.

**Change, Neula.** `operator.sh problems` prints that list, the ones that need a decision first, each with its full command for this installation. The status counts them and shows the first few from the same source. The playbook gets one entry per code, and a test checks that every code has one, in both languages.

**The status ends with what to do now.** For example (a sketch, not today's output):

```text
Update:      from Neula 2.2.2 to 2.3.1, 41 of 43 read models done; it waits for you
Users:       cannot use Neula yet
Problems:    1 needs your decision, 1 tries again by itself
  - RECORD_HAS_A_GAP  ProcessFlow 1001 lacks version 26; it stops 2 read models
      operator.sh skip-gap 1001
  - DATABASE_LOCK     PersonSearch waits 12 min for a lock held by database session 4711, idle for 40 min
      ask the database administrator to end session 4711
What now:    decide the record; the update then goes on by itself
More:        operator.sh problems · playbook, procedure 5
```

### O3. The right cause and the right advice

**Facts (code).** Every failure that stops a build gets the same advice: check that the database runs, can be reached and has space. A long wait is reported after 30 minutes, without a cause. Neither repository asks PostgreSQL what a session waits for.

**Change.**
1. Give each stop a kind from C8: no connection, no space, a timeout, a lock, the application's own error. Each kind has its own advice. Only the database's own failures say "no restart needed".
2. When a build has not moved for 5 minutes, look up what blocks its sessions (`pg_blocking_pids`, `pg_stat_activity`). Show the blocking session's number, state and age, but not its query, which can hold customer data. Without the rights to see it, say so.
3. Leave issue numbers and class names out of the status. In the log, keep them after the plain sentence.

**Tests.** A locked table names the blocking session within a minute after the 5. A full disk, a refused connection and a missing context give three different texts.

### O4. The plan before, the report after

**Facts (code).** `update.sh check` does not say which read models the version rebuilds, so an operator chooses the mode from the release notes. After an update the status is overwritten, and nothing keeps how long each rebuild took.

**Change.**
1. A pure function in the library compares the registry with the code's versions and contexts, and returns what would be built and why. The supervisor uses the same function, so the plan and the update cannot differ.
2. The check prints it: the read models, their records, what users will notice, and the disk space needed. It gives a time only where an earlier build of the same read model was recorded, and marks it as an estimate.
3. Keep a row per finished build: from and to version, records, duration, records skipped. It is also the source of the next estimate.
4. `update.sh report` writes one file for support: the versions, the plan, the durations, the problems, the decisions and the end of the log, without secrets or customers' data. Neula's own plan already has 1 and 4 under "Worth doing".

**Accept.** On a copy of a real database the plan's list equals what the update rebuilds.

### O5. One status for a whole cluster

**Fact (code).** Each node watches the builds by itself and writes its own status file and operator key. The delivery view asks only its own node's bus. With three nodes there are three files, and none shows the others.

**Change.** Any node answers for all: the collector of O2 asks every node's bus and marks each line with its node. `update.sh status` asks a node, and falls back to the file when none answers. During a rolling update it also shows which version each node runs, and what waits for the last old node to leave.

**Accept.** With one of three nodes stopped, the status from either other node is the same and names the missing one.

### Not part of this track

The decisions of 10/11/2026 stand: no e-mail notices, no web page with buttons, no automatic skipping of records. The playbook was tried only in part on real installations; following it on Linux, Compose and Kubernetes is still the most useful single test (`docs/update-tests-in-docker.md`).

## Stage 3 · Before the first cluster

Done: C10 (the tests), A3 step 1, A4 steps 1 and 2, A5, A2 step 1. Open: A4 step 3, and what only a real cluster can show.

### C10. Fault tests on several nodes

Prove C3 with [TestCluster](../testkit/src/main/scala/io/reactivecqrs/testkit/TestCluster.scala) on two and three nodes: a dropped, delayed and repeated `AddSubscriptions` and `SubscriptionsAdded`; a bus that joins during the reconciliation; the supervisor moving before and after the switch; a partition that heals after it.

**Accept.** After a last event with no traffic behind it, the read model equals a fresh replay, and the outbox drains.

### A3. Deliveries by reference (with F331; the draft's D2)

**Facts (code).** A state listener on another node gets the whole state with every publication. The bus serializes the state once on its only thread to measure it, and Artery serializes it again for each message. A state over the limit (248 KiB by default) arrives as a failure that the projection does not handle. If every version is over the limit, no gap appears, so no failure is recorded: only the log and the outbox show it. This follows from the code and is not reproduced yet.

**Change.** For a subscriber on another node, send large contents by reference: type, id, versions, and no state. The receiving instance reads the state and events from the store, on the blocking dispatcher, several aggregates at a time. Managed projections already have what they need for that, the restorers their builds use. Learn the size without serializing first: from the stored sizes of the events and the last snapshot, with a hard check in the serializer.

**First step.** Reproduce the lost state on two nodes. Then send references only for contents over the limit. That fixes the correctness problem with little risk.

**Second step, only if measured.** Lower the threshold and compare bytes sent, bus time and database reads at 1 KB, 20 KB and 200 KB states.

**Care.** The state read may be newer than the delivery's versions. Restore at the delivered version, or apply the newer state and drop the later deliveries as duplicates; decide and test both. A squash or a delete between the message and the read must end as it does today.

### A4. Choose sharded owners for the busy types (F329)

**Facts (code).** `Local` is the default, and Neula sets no other placement. In a cluster of several nodes each read and each command of a `Local` type first looks up the stored version, and an owner that is behind reads the aggregate again. `Sharded` has one owner and no lookup. Changing the placement, or the number of shards, needs a full stop.

**Change.**
1. Remove the cost of `Sharded` first: every command is serialized whole on the bus's thread to check its size, on a cluster of one too. Stop counting at the limit, as F227 does for messages.
2. Test that every command and response class of the host survives the cluster serializer. Commands over 248 KiB are refused wherever they run, so list the largest ones.
3. Compare `Local` and `Sharded` on three nodes for one type that is read often and one that several nodes write. Choose per type.

**Accept.** Lower p99 and fewer statements for the chosen types, and no lost command while a node leaves. **Stop** for types that are written rarely and read through projections: they gain nothing.

### A5. Re-deliver at once after a lost node

**Fact (measured, [SCALING §12](SCALING.md)).** When the oldest node was killed, the events it had stored and not delivered were published again after about a minute, by the moved poller's first poll. When another node was killed, it took 3.5 minutes: the poller waits 3 minutes for a first attempt, and only rows from before its own start go out at once.

**Change.** When a member is removed without having left, treat rows older than that moment as due at the next poll, including those already tracked. `RedeliveryPolicy` stays pure and gets the time as a parameter.

**Accept.** In E2's fault test, events of a killed node arrive within one poll (30 seconds) after its removal. Duplicates are dropped as today.

### A2. Spread the work that runs once

**Facts (code).** `Singletons.start` puts every singleton on the oldest node. In Neula that is 59 managed projections with their instances, queries and builds, and 35 other singletons (counted in its `Context.scala`). A third node adds no projection capacity, and the loss of the oldest node stops every read model at once.

**Step 1, before the first cluster (S).** Pekko can already restrict singletons to nodes of a role, by `pekko.cluster.singleton.role` and `pekko.cluster.singleton-proxy.role`. Test it with the bus registration, a failover and a rolling restart, and document it. It keeps projections away from command nodes. It does not divide the projections. Each role needs two nodes, or a failover has nowhere to go.

**Step 2, only if one node's projections are saturated (L, stage 5).** Place each projection by itself: a shard region whose entities are the projections, with an allocation that weighs them. Pekko 1.7.1's classic sharding has `LeastShardAllocationStrategy` and accepts one of our own. Points the design must settle:
- Rolling upgrades rely on the oldest node being restarted last (D66, F132). While members run different versions, nothing may move.
- Build slots must then become cluster-wide (B4).
- One writer per projection still holds, so the caches stay valid (F48).

**Accept (step 2).** On three nodes, projection throughput at the same p95 at least 1.8 times that of one node. Below that, the database is the limit: stop.

## Stage 4 · Responsiveness and rebuilds

Done: B5, A6, B2, B1 and B3, without the measurements their acceptance asks for, and S1, measured.

### B5. Move retirement off the supervisor (F217, F305)

**Fact (code).** After a switch the supervisor itself deletes the old build's subscription rows, drops its tables and looks for orphans. Every query of the projection passes through the supervisor and waits. The delete finds each batch from the start again, passing over the rows it already deleted.

**Change.**
1. Delete by key: continue after the last `(subscription_type, aggregate_id)` through the unique index, as `subscribedAggregates` already reads.
2. Do it in a child actor on the blocking dispatcher, fenced by the build's number. A stop is covered as today: the next start drops what is left.
3. Check the ownership of the tables again right before the drop, with a bounded lock wait.

**Accept.** Query p99 during the drop of 5 million rows, with a snapshot held open, stays within 10% of p99 without it. The time per batch stays flat.

### A6. Separate threads for owners, projections and builds

**Fact (code).** Owners, supervisors, projection instances and builders share `reactivecqrs.blocking-dispatcher`, 32 threads. Neula has 59 projections, so projections alone can hold every thread while commands wait, for example when a lock blocks their tables. Its pool has 100 connections (`neula.conf`), so the threads run out first.

**Change.** Add a dispatcher for projections and one for builds; owners keep the current one. Each defaults to the existing dispatcher's kind, with sizes the host sets. The sum of the three plus the restore threads must fit the pool; log a warning at start when a configured sum cannot. Adapt the check that warns when a projection runs elsewhere.

**Accept.** With every projection's table locked, command p99 stays within 10% of the unlocked run. **Stop** if the pool, not the threads, is what they wait for: then a connection budget per group is the change to make.

### B2. One read per aggregate in a build

**Fact (code; counts measured by the review's probe).** A state-only build of 1 000 aggregates makes 1 000 reads of the generation and type, 1 000 of the history and 1 000 of the squash point.

**Change.**
1. Skip the first read: the build listed the aggregate by its type, and the generation is not used when a version is given. The combined read (`restoreReading`, D97) already skips it.
2. Read the squash point in the statement that reads the events, so both come from one snapshot. Keep the separate read for an empty result.
3. Only then consider reading several short aggregates in one statement.

**Accept.** One statement per listed aggregate and the same documents as before, also with a squash, a rewrite and a delete running alongside. D51's guarantee is the risk: test it first.

### B1. Count states in a build's memory

**Fact (code).** An item with a state and no events counts zero bytes, so neither the page's 64 MB nor the chunk's 16 MB limits it. With the default settings about 3 000 states are held (estimated: two chunks in flight and one page, 1 000 each). At 100 KB each that is about 300 MB.

**Change.** Give each state item an estimate: the stored size of the snapshot and events it was restored from, which the read already knows. Charge it to the page and the chunk. One item larger than the limit still goes, alone, with a log line.

**Accept.** A build of 5 000 states of 200 KB completes with a 512 MB heap, and small states lose no more than 5% of their rate.

### B3. No waiting for the slowest reader

**Fact (code).** Aggregates are read in groups of `restoreThreads` (4), and each group waits for its slowest. One long history idles three threads.

**Change.** Keep a bounded window of reads in progress and take the results in the listed order, so the saved position stays a prefix. Needs B1, as finished work now waits behind the slow one.

**Accept.** With one aggregate of 50 000 events among 1 000 small ones, faster than today; with equal ones, not slower than 3%. **Stop** if `waitingMillis` shows that the projection's writes are the limit, as in the bench's events build ([SCALING §4](SCALING.md)).

### S1. Table settings for the hot tables

**Fact (code).** `subscriptions` and `aggregates` are updated for every event, and those updates change no indexed column. PostgreSQL can then leave the indexes alone, if the row's page has room. The library sets no `fillfactor`, so full pages have none.

**Experiment.** On the sustained benchmark, compare the default with a `fillfactor` of 80 to 90 and a lower autovacuum scale factor on both tables. Record the share of index-free updates (`n_tup_hot_upd` in `pg_stat_user_tables`), WAL, table size and p95. Document tables gain only where no index covers the document.

**Accept.** Less WAL or a lower p95 beyond the noise, at an accepted size. Then set it for new tables and give operators the statement for old ones. Otherwise record the result and stop.

**Result** (measured 22/12/2026, two runs each, [sustained-1.0.9](perf/sustained-1.0.9.md)). With 85 and 0.02: 5 to 6% less WAL, index-free updates
99.5% instead of 98.6%, a rebuild beside the load in 30 to 32 s instead of 42 to 45 s, `subscriptions` 4% larger, no difference in p95 that
the noise allows to see. New tables get the settings; [SCALING §4](SCALING.md) has the statements for older ones.

## Stage 5 · Only when measured

| Item | Start when | First step | Note |
|---|---|---|---|
| **A7 · Reads beside the writer** | Queries wait longer than they run | Return a `Future` from slow queries in the host | Queries share the writer's actor, so one waits behind a group's transaction, and in a cluster all go to one node. A per-node reader needs the active build's tables from the registry, a wait for a version, no use of the writer's cache, and F308 fixed. Opt-in per projection |
| **A8 · Several event buses per node** | The bus's thread is over 70% busy after A3 | Profile it with many subscribers (F330 is fixed) | Split by aggregate id, with each part owning its share of the windows. Start-up, confirmation and removal multiply by the parts |
| **D3 · Owner restores** | Restores show in command p99 | Turn on snapshots for the types that `reactivecqrs.restore` names | A setting, not new code |
| **P3 · Folding** | A projection updates one document many times per group | An example in the book | The listener's author decides; never automatic |
| **P4 · Parallel workers** | M1 shows `BusinessEntity` or `FlowEngine` behind | Load versions in bulk in parallel mode; compare it with groups on one thread | Parallel mode gives up groups today (code), so it can be slower than one thread with P2. Two other Neula subscribers set `maxBatchesPerTransaction = 1` and get no groups either: ask why first |
| **A1 · Several writers for one projection** | A2 and P4 are not enough | Find a projection whose documents belong to one aggregate each | Two aggregates that update one document rule it out |

**Not planned:** batching several commands into one transaction (one failure would take the others along, and PostgreSQL already groups concurrent commits); a global event cursor for projections (D96 removed the commit-order reads); higher defaults for threads or windows without a sustained run.

## Rules for each change

1. The test fails on the old code first. A change to delivery or the registry also gets a multi-node test.
2. Compare with the same driver, in fresh JVMs, in both orders. Report the spread, not only the median.
3. After a run, check the documents against a fresh replay, the subscription versions, the failures and an empty outbox.
4. Run core, testdomain and examples one after another; no new compiler warning.
5. Each change can be taken back alone. State what it leaves in the database.
6. A change that a user sees updates the book in both languages in the same commit. One that an operator sees updates Neula's guide and both playbooks.

## Decisions for the owner

1. **The first cluster:** which aggregate types become `Sharded` (A4), and whether projections get nodes of their own (A2 step 1)? Both are cheap now and need a stop later.
2. **C8:** after how long does a failing database become a recorded failure? Implemented as proposed: one hour (`databaseGiveUpAfter`).
3. **F346:** should a state that cannot be restored also fail the aggregate's event listeners in a build? Proposed: no. Not changed: today it does.
4. **O1:** may an update be called done while old tables could not be dropped? Proposed: yes, with a line under "Problems". The library lists them as information.
5. **A3:** is one more database read per large delivery acceptable for a smaller load on the network and the bus? Implemented as proposed over the frame limit; below it, only if measured.
6. **A6:** do 32, 16 and 8 threads fit Neula's servers? They are estimates. Together with the builds' readers they want 64 connections; Neula's pool has 100 (`neula.conf`).

Related: [review guide](REVIEW-GUIDE.md), [architecture](ARCHITECTURE.md), [cluster design](design/M5-cluster.md), [scaling](SCALING.md), [known issues](KNOWN-ISSUES.md), [archive](KNOWN-ISSUES-ARCHIVE.md).
