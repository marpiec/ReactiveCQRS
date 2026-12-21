# ReactiveCQRS: a guide for an independent reviewer

Written 21/12/2026 for version 1.0.9 (not released yet; the last released version is 1.0.3).
It tells a reviewer who has not seen the library what it does, how a read model is updated, and
where to look for defects in three areas: **correctness**, **data security** and **performance**.

It is a map, not a specification. Where this guide and the code disagree, the code is right, and
the disagreement is a finding.

## 1. What you are reviewing

ReactiveCQRS is a Scala library for CQRS with event sourcing. An application (the "host") writes
its domain as aggregates, commands and events; the library stores the events in PostgreSQL,
delivers them to read models and process managers, and keeps the read models up to date.

| | |
|---|---|
| Language and runtime | Scala 2.13, compiled for Java 21, run on JDK 25 |
| Actors | Apache Pekko 1.7 (not Akka) |
| Storage | PostgreSQL through ScalikeJDBC; events and documents as JSON (mpjsons) |
| Main user | Neula, a process-automation platform, on one node or in a cluster |
| Size | modules `api`, `core`, `testkit`, `testdomain`, `examples`, `bench` |

The library is not an application. The `testdomain` module (a shopping cart) and the `examples`
module show how a host wires it.

### What to read first

| Document | What it gives you |
|---|---|
| [`../CLAUDE.md`](../CLAUDE.md) | the shortest map of the code: modules, actors, tables, conventions |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | how the library works, in detail |
| [`KNOWN-ISSUES.md`](KNOWN-ISSUES.md) | open issues (F-numbers), decisions (D-numbers), invariants (I1–I9) |
| [`KNOWN-ISSUES-ARCHIVE.md`](KNOWN-ISSUES-ARCHIVE.md) | closed issues, with mechanism and fix |
| [`RISK-ASSESSMENT.md`](RISK-ASSESSMENT.md), [`RISK-ASSESSMENT-2.md`](RISK-ASSESSMENT-2.md) | two earlier assessments: 151 failure scenarios in all |
| [`SCALING.md`](SCALING.md) and `perf/` | measured limits and behaviour under load |
| [`UPGRADE-0.12-TO-1.0.md`](UPGRADE-0.12-TO-1.0.md) | the runbook of the one big upgrade |
| [`book/`](book/01-cqrs-without-the-headache.md) | the user's manual; chapters 10, 18 and 21 are the operator's |

Before you report a problem, search both known-issues files for it. A problem that is listed as
open, or accepted by a decision, is still worth a line if you think the decision is wrong, but
say that you saw it.

## 2. Main functions

### 2.1 Writing: a command becomes events

```
caller → AggregateCommandBusActor (one per aggregate type and node)
       → AggregateOwner (one per aggregate instance; holds its state and version)
           runs the host's command handler
           persists the events in one transaction (optimistic lock in a stored procedure)
           writes an outbox row per event in the same transaction
       → EventsBusActor → subscribers
```

- An aggregate is an immutable case class. Its state is rebuilt by replaying its events, or from
  a snapshot plus the events after it when the host opts in.
- A `Command` carries an expected version and fails on a conflict; a `ConcurrentCommand` is run
  again by the library.
- An idempotent command stores its answer under a key, so a repeat gets the same answer.
- Special events: undo (cancels the last N events), duplication (a new aggregate that shares
  history with its base), permanent delete, squash (replaces events 1..N by one), and a complete
  history rewrite for erasure.

Code: `core/.../commandhandler/AggregateCommandBusActor.scala`,
`core/.../aggregate/AggregateOwner.scala`, `AggregateRestorer.scala`,
`core/.../eventstore/PostgresEventStore*.scala`.

### 2.2 Delivery: events reach subscribers

- The outbox table `events_to_publish` is the queue. A row is deleted only after every
  subscription has acknowledged the event.
- The bus keeps no cursor. It tracks each delivery in memory until it is answered, fails or
  passes its deadline.
- `OutboxPollerActor` is the only component that re-delivers. It reads waiting rows every 30
  seconds and asks owners to publish again.
- Flow control gives each subscriber a window of 10 000 events and 64 MB. What does not fit
  stays in the outbox.
- Delivery is at least once. Subscribers must tolerate a repeat; the library's own projections
  do, by comparing versions.

Code: `core/.../eventbus/EventsBusActor.scala`, `FlowControl.scala`, `core/.../delivery/`.
Design: [`design/M2-delivery.md`](design/M2-delivery.md).

### 2.3 Reading: projections (read models)

A projection is an actor that applies events to tables it owns, usually JSON documents in a
`projection_<name>` table. For each aggregate it stores the last version it applied
(`subscriptions`), in the same transaction as the documents.

- A duplicate is acknowledged without work.
- A gap makes the projection ask the owner to publish the missing versions.
- A listener that keeps failing is retried for about two minutes, then recorded in
  `subscription_failures`. The operator retries or skips it.

Code: `core/.../projection/ProjectionActor.scala`, `SubscriptionsState.scala`,
`core/.../documentstore/`.

### 2.4 Process managers, organizations, cluster

- **Sagas:** a `SagaDefinition` (steps and reverts) run by `SagaRunner`, with stored progress.
- **Organizations ("spaces"):** every aggregate belongs to one. An organization can be purged,
  exported and imported (`core/.../space/`).
- **Cluster:** a bus per node; owners either local to a node or sharded; components that must
  see every event run as singletons. Nodes talk through the library's own serializer
  (`core/.../cluster/`). Design: [`design/M5-cluster.md`](design/M5-cluster.md).

## 3. How a read model is updated

This is the part most likely to hide defects, so it is described in more detail. Two different
things are both called "update": the everyday update of documents by live events, and the
replacement of a read model when its code or its data model changes.

### 3.1 Live update

1. An owner commits events and tells the bus.
2. The bus sends them to the projection's instance.
3. The projection's `SequenceGate` decides per aggregate: already applied, apply now, or gap.
4. The listener runs, and the documents and the new version are written in one transaction.
   Deliveries that arrive together are grouped: up to 100 aggregates per transaction.
5. The projection acknowledges, and the outbox row can be deleted.

Work that must happen only after the commit (pushes to subscribers of a projection) goes
through `afterCommit`.

### 3.2 Replacing a read model: managed projections

A host starts a read model with `Projections.start(name, version, ...)`. It gets back a
**supervisor**, which it uses for queries. The supervisor runs one **instance** of the
projection per **build**. A build has its own tables, named with a suffix (`_v<version>`, or
`_v<version>_b<build>` for a later build of the same version), and its own subscription rows.
The **registry** (tables `projections`, `projection_builds`, `projection_build_objects`) records
which build is active, which is in progress, and which tables each build named.

When the host raises the version, this happens at the next start:

```
1. The supervisor reads the registry: active build at version N, code at version N+1.
2. It records a new build and creates an instance with new, empty tables.
3. The active build keeps answering queries (and, by default, keeps taking live events).
4. A ProjectionBuilder reads the event store and hands aggregates to the new instance:
     Bulk        a type at a time, in the order of the projection's listeners;
                 each aggregate whole, read on several threads, applied in chunks,
                 the position saved after each chunk
     GoingLive   the new instance starts taking live events
     Reconciling every aggregate is checked once more for what the bulk pass missed
     CaughtUp
5. The registry switches in ONE update: the new build is active.
6. The old build leaves the bus, hands over push subscriptions, stops; its tables,
   subscription rows and failure records are dropped.
```

Facts a reviewer should check against the code:

- **A build can be interrupted.** After a stop it continues from the position it saved.
- **A build does not switch while it has failed subscriptions.** The operator retries or skips
  them through `ToBuildInProgress`.
- **Only one switch.** `ProjectionRegistry.switch` is one SQL update; a switch reported as
  failed that in fact committed is found done when tried again.
- **Builds are limited.** `BuildSlots` runs a set number at once, by priority. A `BuildHold` can
  keep full builds waiting until the store's large indexes exist.
- **A context version also rebuilds.** A projection that receives aggregate states is built
  again when the version of that aggregate's context changes.
- **Targeted rebuilds** rebuild one aggregate, one type or one organization in place, in the
  active build's tables.
- **Rolling back** to older code before the switch abandons the new build; the active one then
  catches up with what it missed.
- **Order between types is not preserved in a build.** A build delivers a type at a time. A
  projection whose listener of type A changes documents made by a listener of type B gives a
  different result when rebuilt than when fed live, unless its listeners are in the right order.
  One such case was found in Neula on 21/12/2026.

Code: `core/.../rebuild/Projections.scala` (the supervisor is in the same file),
`ProjectionRegistry.scala`, `ProjectionBuild.scala`, `ProjectionBuilder.scala`.
Design: [`design/M4-rebuild.md`](design/M4-rebuild.md). User's view:
[`book/10-rebuilding-projections.md`](book/10-rebuilding-projections.md),
[`book/21-rebuilds-and-repairs.md`](book/21-rebuilds-and-repairs.md).

### 3.3 The upgrade from 0.12, and what was changed on 21/12/2026

Version 0.12 had no builds: a projection wrote to unsuffixed tables under its class name. At the
first start of 1.0 such a read model is **adopted** as build 0, with its tables and subscription
rows as they are. If the code's version differs, a new build is made beside it.

Eight changes were made on 21/12/2026 after a review (issues F353 to F360). They are new, less
tested by time than the rest, and deserve a close look:

| Issue | Change | What could be wrong with it |
|---|---|---|
| F353 | Tables named after a projection's stores that no build records are dropped at start, when something shows they were its own | drops a table it should not; misses one; a race with another projection's start |
| F354 | A new build clears subscription rows stored under its name and drops a table found under its name | clears rows or drops a table of a build that is in use |
| F355 | A 0.12 read model is adopted only when subscription rows of its class exist | builds from scratch where adoption was right (cost), or the reverse |
| F356 | The supervisor answers its build status while it starts, and says what blocks a build | a status that hides or misstates a state |
| F357 | The online jobs log a run that cannot start, and rerun a job that left work | a retry loop; a job run twice at once |
| F358 | An aggregate that cannot be restored logs its exception once | a real failure that is now too quiet |
| F359 | A warning at start names missing large indexes | noise, or a missed index |
| F360 | An online job drops 0.12's unused tables `event_bus` and `events_to_route` | dropped while something still reads them; no way back |

Each has an entry in [`KNOWN-ISSUES-ARCHIVE.md`](KNOWN-ISSUES-ARCHIVE.md) with its mechanism and
fix, and scenarios in `ProjectionsSpec` and `OnlineJobsSpec`.

### 3.4 Schema changes and online jobs

- Each component's `initSchema()` runs at every start. Its steps are meant to be idempotent, to
  read the catalog before they lock a table, and to run under a schema lock so two nodes can
  start together.
- Changes follow expand-then-contract: a version only adds, and works with the previous
  version's code; removals come in a later version.
- Work too heavy for a start runs as **online jobs** after the start, one runner at a time:
  `indexes` (large indexes, built concurrently), `spaces` (the organization of old aggregates),
  `leftovers` (0.12's unused tables). Their state is saved in `online_jobs`.

Code: `core/.../eventstore/PostgresEventStoreSchemaInitializer.scala`, `core/.../util/Ddl.scala`,
`SchemaLock.scala`, `core/.../jobs/OnlineJobs.scala`.

## 4. What to review

Use the nine invariants in section 2 of [`KNOWN-ISSUES.md`](KNOWN-ISSUES.md) as the yardstick:
each finding should say which one it breaks, or why it matters although it breaks none.

### 4.1 Correctness

1. **No event is lost or applied twice.** Follow one event from the commit to every subscriber's
   acknowledgement, and then break the path at each step: a crash after the commit and before
   the publish; a subscriber that stops; a node that leaves; a delivery past its deadline.
2. **Optimistic locking.** The stored procedures (`add_events`, `add_undo_event`,
   `add_duplication_event`) compare versions. Look for a path that writes around them, and for
   two nodes that both believe they own an aggregate.
3. **State equals replay.** The owner's state in memory must be what replaying the store gives.
   Check snapshots (a change of history must invalidate them), undo, duplication chains, squash
   and rewrite.
4. **A rebuilt read model equals a live one.** See section 3.2. Look at the bulk pass against
   concurrent commands, the reconciliation, permanent deletes during a build, and the switch.
5. **Actor state.** Actors keep state in `var`s and mutable collections. That is safe only on
   the actor's thread. Look at every `Future { ... }` and `onComplete` inside an actor for a
   closure over actor state, for `sender()` called late, and for `context` used from a callback.
6. **Crash states.** For each multi-step operation (start a build, switch, drop, squash, purge,
   import, rewrite), stop it between any two steps and ask what the next start does.
7. **Cluster.** Singleton handover, a rolling upgrade with two versions of the code, a split
   brain, a message too large to cross nodes, and the frames older nodes send
   (`FramesOf100Spec`).

### 4.2 Data security

1. **SQL injection.** Two styles coexist: the `sql"..."` interpolator, which binds parameters,
   and `SQL(s"...")` with strings built by hand, used for table and index names, IN-lists and
   JSON paths. Every hand-built fragment must come from a checked identifier or go through
   `JsonPath.literal`. List each place where it does not.
2. **Organization isolation.** Every aggregate and document belongs to an organization. Look
   for a read or a write that can cross it: a query by id without the organization, a targeted
   rebuild, an export, a purge that leaves rows behind or removes another organization's.
3. **Erasure.** A complete history rewrite must leave no copy of the erased values: events,
   snapshots, the archive of squashed events, the outbox, stored command answers, duplicates
   that share history, read models, and logs.
4. **Personal data in logs and messages.** Exceptions are redacted before they are logged
   (`Errors`, `RedactingLog`, the logger `io.reactivecqrs.detail` for the full text). Look for a
   path that logs an event, a command or a document, or returns one in an error to a caller.
5. **Destructive operations.** List everything that deletes or drops: permanent delete, purge,
   squash, the drop of a retired build, the cleanup of leftover tables (F353), the `leftovers`
   job (F360). For each: who can trigger it, what proves the target is the right one, and
   whether it can be undone.
6. **Serialization.** The cluster serializer and the JSON reader decode data from other nodes
   and from the database. Look for a class name taken from data and instantiated without a
   check.
7. **Trust in the caller.** The library does not authenticate. Note every place where it
   assumes the host has checked a user, an organization or an id, so the host's obligations can
   be written down.

### 4.3 Performance

1. **Restore.** Without snapshots an aggregate is rebuilt from all its events at first access.
   The limit is 10 000 events per aggregate. Check the cost per event, the snapshot policy, and
   what an owner that is reaped and restored often costs.
2. **Blocking.** JDBC runs on `reactivecqrs.blocking-dispatcher`, command handlers on
   `reactivecqrs.handler-dispatcher`. Look for blocking on the default dispatcher, for `Await`,
   and for a pool smaller than the threads that use it.
3. **Unbounded growth.** Mailboxes, stashes, in-memory maps of deliveries, caches, and tables
   that only grow (`commands_responses`, `subscriptions`, the outbox when a subscriber is down).
4. **Queries and indexes.** Read the SQL of the hot paths (persist, restore, the poller, the
   builder's pages, purge) against the indexes in section 5 of `CLAUDE.md`. Note a sequential
   scan, a missing index, and an index too large to build at a start.
5. **Builds.** Throughput of a full build, its memory per thread, its effect on live traffic,
   and how many run at once. The numbers measured so far are in `perf/` and
   [`SCALING.md`](SCALING.md); say where your reading disagrees with them.
6. **Locks.** Long transactions, DDL at start (bounded waits in `Ddl`), the schema lock, and
   advisory locks. A `DROP TABLE` or `CREATE INDEX` behind a long transaction blocks everything
   queued after it.
7. **Under failure.** What the system costs while a subscriber is down for an hour: the outbox
   size, the poller's work, the recovery time afterwards.

## 5. How to run and test

PostgreSQL must run on localhost with a database, user and password all named `reactivecqrs`.
Each test run makes its own schema and drops old ones after six hours.

```bash
sbt compile
sbt "testdomain/testOnly *ProjectionsSpec"
sbt test
```

- On JDK 25 and Windows, cluster suites may fail with "Unable to establish loopback connection"
  when the temp directory is a short (8.3) path. Add
  `-J-Djdk.net.unixdomain.tmpdir=C:/tmp` to the `sbt` command.
- Run the three modules' tests one after another when you need a clean result. In one run on
  21/12/2026 with all modules in parallel, 797 tests passed and one timing check in
  `ProjectionDeliverySpec` failed; it passed three times out of three alone. That figure is
  from a real run, not an estimate.
- `sbt "bench/run <name>"` runs a performance bench; reports are in `perf/`.
- The whole build compiles without a warning. A new warning is a finding.

## 6. What a finding should contain

| Field | Content |
|---|---|
| Statement | one sentence |
| Where | file and line (line numbers drift; quote the code) |
| Scenario | the starting state, the step, and the wrong result |
| Area | correctness, data security or performance; the invariant it breaks |
| Severity | high (lost or wrong data, data exposed, an outage), medium, low |
| Confidence | **verified** (you reproduced it, or read the whole path) or **suspected** (say what you did not check) |
| Known? | the F- or D-number if it is listed, and why you still report it |
| Fix | a suggestion, if you have one, and the test that would have caught it |

A finding without a concrete scenario is hard to act on. A test that fails is the best form of
one: the repository's rule is that a fix starts with a red test on the case that broke.

## 7. Limits of this guide

- It was written from the code and documents as of 21/12/2026, by the same session that made
  the changes of section 3.3. Treat its description of those changes as the author's view.
- Neula, the main host, is a separate repository. Some risks live in how a host uses the
  library (the order of a projection's listeners, the versions it passes, what it does during
  an update). Where a finding depends on the host, say so.
- The numbers in `perf/` and `SCALING.md` were measured on the authors' machines and one
  rehearsal database; they are not guarantees.
