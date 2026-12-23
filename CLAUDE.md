# CLAUDE.md

Guidance for working in this repository. This file is intended as a deep map of the
codebase so it can be used to hunt for **correctness bugs** and **performance
problems**. Known problems, decisions and the plan of the 1.0 line live in
`docs/KNOWN-ISSUES.md` and `docs/IMPLEMENTATION-PLAN.md` (§7 below points there);
`docs/ARCHITECTURE.md` describes how the library works in detail.

> Note: written from a static read of 0.12.44 and updated for the 1.0 line through the 1.0.0
> release (18/10/2026). Line numbers drift as files change — re-grep before quoting.

---

## 1. What this is

**ReactiveCQRS** is a Scala library implementing CQRS + Event Sourcing on top of
**Apache Pekko** actors (the project migrated from Akka; `org.apache.pekko.*`),
with **PostgreSQL** as the durable store accessed via **ScalikeJDBC**, and
**mpjsons** (`io.mpjsons`) for JSON (de)serialization of events and documents.

It is a *framework/library*, not a runnable application. The `testdomain` module
(a shopping-cart domain) is the canonical worked example and the main integration
test surface.

- Scala **2.13.18**, compiled with `-release 21` (D74), but run and tested on JDK 25 or newer, which mpjsons 0.7.12 needs
  (D94): build with JDK 25 (`sbt --java-home <jdk>`).
- Pekko **1.7.1**, ScalikeJDBC **4.3.5**, postgresql **42.7.14**, mpjsons **0.7.12**.
- Uses the **default ScalikeJDBC connection pool** (`DB.autoCommit`, `DB.readOnly`,
  `DB.localTx`). The connection pool **must be initialized by the host application
  before** any framework code runs (see README).

### Modules (`build.sbt`)
| Module | Path | Purpose |
|--------|------|---------|
| `api` | `api/` | Public domain API: `Aggregate`, `Event`, `Command`, results, ids. Depends only on Pekko. |
| `core` | `core/` | All the machinery: actors, event store, event bus, projections, sagas, document store, uid generator. Depends on `api`. |
| `testdomain` | `testdomain/` | Example shopping-cart domain + integration specs; its cart's regions (`// #name`) are code of the book's chapters 5–7 and 13–15. Depends on `api`, `core`. |
| `testkit` | `testkit/` | The published test kit (M7, E11): `TestDatabase` (a new schema per test run), `SchemaReference`, `TestSystems` (cluster of one), `TestCluster` (nodes in one JVM), `TestClock`, `TestIds`, `askFor` (typed asks, F177); the library's ScalaTest base `CommonSpec` in its test sources. |
| `examples` | `examples/` | The book's examples E1–E11 (M7), each with a runnable `main` and a spec (E11, testing, is specs only); E2's Docker and Kubernetes files in `examples/deploy/e2`; the specs of the cart chapters (`cart/`, chapters 5–7 and 13–15) run their blocks against the test domain's cart, which it depends on; `BookSnippetsSpec` checks that the book's marked code blocks are their regions, and that the Polish book's code blocks are the English book's; `DocLinksSpec` checks every relative link and anchor of the docs. Not published. |
| `bench` | `bench/` | Performance bench and load driver (`sbt "bench/run <name>"`, reports in `docs/perf/`). Not published. |
| `utils` | `utils/` | Present in tree; commented out / mostly unused in `build.sbt`. |

`memory`/`postgres` modules are referenced as commented-out lines in `build.sbt` —
ignore them.

---

## 2. Build & test

SBT project. Common commands (run from repo root):

```bash
sbt compile              # compile all modules
sbt test                 # run all tests (ScalaTest)
sbt core/test            # tests for one module
sbt "testdomain/testOnly *ReactiveTestDomainSpec"
sbt "project core" "~compile"   # incremental
```

- Test framework: **ScalaTest 3.2.19**.
- **Postgres-backed tests require a running PostgreSQL**: database `reactivecqrs`, user and
  password `reactivecqrs` on localhost. `TestDatabase.init()` (testkit) gives each test run
  its own schema `test_run_<epoch>_<n>` (dropped after six hours); suites run one at a time.
  Memory-backed variants (`Memory*State`, `MemoryDocumentStore`) are test doubles.
- Publishing: `publishMavenStyle`, target `https://nexus.neula.in/...`
  (overridable via `-DsnapshotsRepo=`). Version lives in `project/Common.scala`
  (`version := "1.0.13"`; released: 1.0.0, 18/10/2026, tag `v1.0.0`; 1.0.1 and 1.0.2, 22/10/2026; 1.0.3, 23/10/2026; 1.0.4 to 1.0.12 only in local Maven repositories so far) — bump it there,
  not per-module. The README and the book give users the last release's coordinates.

---

## 3. Core domain concepts (the `api` module)

- **Aggregate root** — a plain immutable case class (e.g. `ShoppingCart`). The
  framework holds it as `Option[AGGREGATE_ROOT]` (`None`/`null` = deleted).
- **`AggregateContext[AGGREGATE_ROOT]`** (`api/.../AggregateContext.scala`) — the
  unit a domain author implements. Supplies:
  - `initialAggregateRoot`
  - `commandHandlers: AGGREGATE_ROOT => PartialFunction[Any, GenericCommandResult]`
  - `eventHandlers: (UserId, Instant, AGGREGATE_ROOT) => PartialFunction[Any, AGGREGATE_ROOT]`
  - `version` (no event versioning since 1.0, D29: a changed event shape is a new class).
  - Optional features: `snapshots` (D30), `commandProcessing` (R8), `squash` (D47: a squash
    event that replaces events 1..N at version N, on request with `SquashAggregate` or by the
    `SquashScheduler`; reads, undos and duplications below the squash point are refused). A squash
    event must give back exactly the state it replaces, or the squash is refused (D85), unless
    its class mixes in `SquashMayChangeState`. Events of the policy's `keep` classes move to an
    archive (R11), read with `GetArchivedEvents`.
  - See `testdomain/.../ShoppingCartAggregateContext.scala` for the pattern.
- **Commands** (`api/.../Command.scala`) come in flavors that drive routing:
  - `FirstCommand` — creates a new aggregate (no id yet).
  - `Command` — has `expectedVersion` → strict optimistic-lock check.
  - `ConcurrentCommand` — no expected version; uses current version and
    **auto-retries** on concurrent-modification.
  - `RewriteHistoryCommand` / `RewriteHistoryConcurrentCommand` — rewrite past events.
  - `IdempotentCommand[IID]` with optional `idempotencyId` → response dedup.
    `SagaStep(sagaId, step)` is the canonical idempotency key.
- **Command results** (`api/.../CommandResult.scala`): `CommandSuccess`,
  `CommandFailure`, `RewriteCommandSuccess`, and `AsyncCommandResult` (wraps a
  `Future`) — async handlers return the latter.
- **Events** (`api/.../Event.scala`):
  - `Event[AGGREGATE_ROOT]` — base, `Serializable`, carries a `ClassTag` of its root (D75);
    type keys come from `AggregateType.of[R]`.
  - `FirstEvent` — must define `spaceId` (events that create an aggregate).
  - `UndoEvent(eventsCount)` — logically cancels the last N events (see "undo").
  - `DuplicationEvent` — creates a new aggregate as a copy of another at a version
    (the "duplication chain" — see schema below).
  - `PermanentDeleteEvent` — hard-deletes aggregate + events.
- **Versioning**: `AggregateVersion` is an `Int` starting at `ZERO`. Each persisted
  event increments it by one (the owner's `version`; on restore the version is read from the
  stored events, which a squash leaves in place).

---

## 4. End-to-end flow (the actor pipeline)

Wiring example: `testdomain/.../ReactiveTestDomainSpec.scala:52-87` shows how a
host assembles the system (uid generator, event bus, command bus, projections,
sagas).

### Write path (command → events)
```
caller
  → AggregateCommandBusActor            (per aggregate TYPE; top-level router)
      routes by command flavor, allocates AggregateId/CommandId from pools
  → AggregateOwner                      (per aggregate INSTANCE; owns state+version; M3, AR1)
      idempotency dedup; version check (reload when a newer version is expected)
      runs the domain commandHandler as a Future → CommandResult (events);
      a timer answers CommandHandlingError after commandTimeout (the result is then dropped)
      eventStore.persistEvents(...) inside a localTx  (optimistic lock in SQL fn)
      the new state (handlers run once, on a copy) becomes the owner's after commit
      → EventsBusActor  ! PublishEvents   → answers the caller
```

### Read path (state)
The owner answers `GetAggregate` and `GetAggregateMinVersion` (held until the aggregate
reaches the version, or answered with a failure at its deadline, F81); an owner of a `Local`
type on a node that is not alone first compares its version with the store's (F131). The command bus answers
`GetEventsForAggregate` (from the store, so the history never crosses nodes, F121) and the
historical reads (`GetAggregateForVersion`, `GetAggregateAtInstant`,
`GetEventsForAggregateForVersion`) itself with `AggregateRestorer`, in a `Future`.

### Event publication / projections
```
AggregateOwner → EventsBusActor → subscribers (ProjectionActor, sagas,
                                                          AggregateListenerActor)
  At start the host sends the bus RegisterSubscribers; the bus asks each subscriber
  for its subscriptions (GetSubscriptionRequests(registered)) and publishes nothing until all
  have answered. Command buses register as their type's publishers (RegisterPublisher).
  In a cluster (M5) there is a bus per node, and what must see every event runs once
  (`Singletons.start`; managed projections through `Projections.start`), registered on every
  node's bus through its proxy (ARCHITECTURE §13.4).
  EventsBusActor keeps one delivery per event until every subscription (subscriber and
  DeliveryKind) has answered MessageAck or MessageFailed, the deadline passes, or the
  subscriber stops; only acks and failures acknowledge the publication (PublishEventsAck)
  to the owner's command bus, which deletes the outbox rows (the owner may be reaped).
  No cursor (D7). Re-publications go in parts of 1 000 events and 16 MB (F126).
  Flow control (F93): a subscriber is sent at most a window of 10 000 events and 64 MB
  not yet answered; what does not fit is held (its aggregate stays held until pulled) and
  pulled from the owners (RepublishRange) once half the window is free, so the outbox is
  the queue and a slow projection's mailbox stays bounded (`FlowControl`).
  What is too large for a message to another node goes as DeliveryByReference: the
  subscriber reads the versions from the store of its own node (F365).
  OutboxPollerActor (one per system) alone re-delivers: every 30 s it reads the oldest
  100 000 waiting aggregates of the outbox (at most 1 000 000 rows at each end, F300, and a walk through what waits between them, F403) and
  has owners re-publish (Republish via the bus) at 3 and 6 minutes, reports "undelivered"
  at 10, then retries every 30 minutes (F123); rows from before the start, or from before
  a node was lost (A5), go out at the next poll.
  ProjectionActor updates a DocumentStore and records progress in subscriptions.
```
Design of the delivery work in M2: `docs/design/M2-delivery.md`.

### Key actors
- **`AggregateCommandBusActor`** (`core/.../commandhandler/`) — one per aggregate
  type and node. For a `Local` type (the default) it keeps one `AggregateOwner` per aggregate;
  stops idle ones (default keep-alive 200, sweep every 5 min) by passivation: `StopOwner`,
  keeping the messages that arrive meanwhile for a new owner. For a `Sharded` type (M5, D43)
  it starts the type's shard region and sends its owners everything as `ToOwner`; the shards
  place, keep and passivate them (`docs/design/M5-cluster.md`, ARCHITECTURE §13.3). Deletes delivered outbox rows (acks come to it, F91).
  Allocates ids from pools of 10 000 fetched ahead (`IdPool`, F23: no `Await`; a command waits
  for a late pool, and a failing generator is answered with `CommandHandlingError`, F75).
- **`AggregateOwner`** (`core/.../aggregate/`) — the source of truth for one aggregate
  instance (replaced the command handler, the per-command executors and the repository
  actor in M3). On first access it restores the root and version through `AggregateRestorer`:
  from the snapshot and the events after it when the context opts in (D30), otherwise by
  replaying the *entire* event stream; then it keeps them updated. With `commandProcessing = Serial(...)`
  (R8) it runs one command at a time from a bounded queue. A context mixing in
  `WithOutboxWriter` writes rows of its own in the transaction of the events (R12). The event store's
  `aggregateVersionLimit` (a `PostgresEventStoreState` parameter) defaults to 10 000 events per aggregate. A concurrent command that conflicts with its own owner's commit
  runs again at once, in turn (F99). Design: `docs/design/M3-aggregates.md`.
- **`EventsBusActor`** — in-memory routing and delivery tracking (deadline, stall
  logging, `GetDeliveryStatus`); routes re-publish requests to the type's command bus;
  adds and removes the subscriptions of managed builds (M4). Flow control per subscriber
  (`FlowControl`, F93): a window of events and bytes, held deliveries, pulls. It estimates sizes
  (`SizeEstimate`) and serializes nothing (F331).
- **`OutboxPollerActor`** (`core/.../delivery/`) — the single owner of re-deliveries
  (D8); its timing lives in the pure `RedeliveryPolicy`. The host creates one per system.
- **`SquashScheduler`** (`core/.../aggregate/`) — squashes aggregates by their contexts'
  `AutomaticSquash` rule (D52), a limited number per run, one at a time. The host creates one
  per system.
- **`ProjectionActor` / `SubscribableProjectionActor`** — apply events to read
  models. One queue per (listener kind, aggregate) through the `SequenceGate`:
  duplicates are acked, new versions applied in one transaction with the new
  subscription version (deliveries that keep arriving: up to 100 aggregates per transaction,
  D61), gaps asked from the owner (`RequestRepublish`). A failing
  listener is retried about 2 minutes, then recorded in `subscription_failures` and
  answered `MessageFailed` (D20a); `GetProjectionStatus`, `RetryFailedSubscription`,
  `SkipFailedVersion`; failures are retried at start, twenty per second, and a cleared one has the
  owner re-publish its outbox (F166). What the database refuses (`DatabaseFailure`: no connection, a lock, a
  timeout, ...) is no failure of the listener: it shows in the status at once, is retried, and is recorded
  only after `databaseGiveUpAfter` (1 hour, F301). Work a listener must do only after its transaction commits
  (the pushes of subscribable projections) goes through `afterCommit` (F161).
- **`Projections` / `ProjectionSupervisor`** (`core/.../rebuild/`, M4) — managed projections: the host starts
  each read model through `Projections.start`, whose supervisor (the `ActorRef` the host queries) runs one
  instance per build (tables named by the build, D57), builds a new version from the store with
  `ProjectionBuilder` (a type at a time in the order of the projection's listeners, each aggregate whole, read on
  several threads, D96; once when it fits a part, else a part at a time with its state first, D97; chunks, then GoLive and a reconciliation) while the
  active build serves, switches in one registry update (D70) and has a child, `Retirement`, drop the retired build
  (B5; also, at start, any build a stop left undropped). `GetBuilds` says what a build waits for (`BuildWait`), what
  the serving one does and what was not dropped (O1). It never restarts (AR7); an instance that stops is replaced, a failing build
  alone while the active one serves, and the bus keeps what the stopped one did not take in the outbox for its
  replacement (F110). Targeted rebuilds (`RebuildAggregates`) reset and rebuild one aggregate, type or
  organization in place, the wide ones and catch-ups at most `repairsAtOnce` (2) at a time (B4). `UpdatePlan.read`
  says what the next start would build and why (O4). Projections with side effects stay unmanaged. Design:
  `docs/design/M4-rebuild.md`.
- **`SagaRunner` / `SagaDefinition`** — process managers (AR5, D86): the author writes a
  `SagaDefinition` (name, steps, reverts), the library's `SagaRunner` runs it; `CONTINUES`/`REVERTING`/
  `ERROR` phases. `SagaActor` (the 0.12 way, subclassing the runner) is deprecated and runs on the same
  state machine, `SagaRunning`.
- **`OnlineJobsRunner`** (`core/.../jobs/`, 1.0.1-RC2, D91) — opt-in (`OnlineJobs.start`, a singleton plus an advisory
  lock): the online jobs in order (indexes, spaces, leftovers: 0.12's unused tables, F360), saved in `online_jobs`
  and skipped once done; long statements on its own connection with `longStatementTimeout`. `BuildHold.untilStoreReady` in
  `ProjectionsSettings.holdBuilds` holds full builds until the store's `buildReadiness` (or `releaseBuildHold()`).
- **`Operations`** (`core/.../operations/`, 1.0.10) — opt-in (`Operations.start`, on every node): `GetProblems` answers
  with everything that is wrong in the whole cluster, each `Problem` with a stable `ProblemCode`, a severity and the
  actions that solve it; `DatabaseSessions` names the sessions that block the library's (ARCHITECTURE §16).
- **`UidGeneratorActor`** — hands out id pools (`PostgresUidGenerator` reads
  `NEXTVAL`/`increment_by` from a sequence; pool size = sequence step).

---

## 5. PostgreSQL schema

Schema is created in code by `*SchemaInitializer` classes (idempotent
`CREATE ... IF NOT EXISTS`). Concurrency control for events lives in **stored
procedures** (`add_event`, `add_undo_event`, `add_duplication_event`) defined in
`PostgresEventStoreSchemaInitializer.scala`.

### Event store (`PostgresEventStoreSchemaInitializer.scala`)
- **`events`** — `id (events_seq) PK, user_id, aggregate_id, event_time, version,
  event_type_id, event_type_version, event TEXT(json), metadata JSONB` (the
  envelope of D32; null when none).
  Indices: `events(aggregate_id)`, `events(aggregate_id, id)`, unique `events(aggregate_id, version)` (F198; builds
  read each aggregate by it, D96).
- **`aggregates`** — PK `(id, base_id)`, plus `space_id, creation_time, type_id,
  base_order, base_id, base_version, squashed_version` (the squash point, D49, D51),
  `history_generation` (raised by changes that make snapshots wrong; a snapshot is written only
  at the generation its state was read at, F119). The `base_id`/`base_order`/`base_version`
  columns implement **duplication chains**: a duplicated aggregate shares history
  with its base up to a version, then diverges. `base_version` is the current
  version and is what the stored procedures compare for optimistic locking.
  Indices: `aggregates(type_id)`, `aggregates(base_id)`, `aggregates(space_id, id)`, and the own rows'
  `aggregates(type_id, id) WHERE id = base_id` (F173).
- **`noop_events`** — `id (→events.id) PK, from_version`. Marks events that became
  no-ops (e.g. due to undo) from a given version.
- **`snapshots`** (M3, D30) — `aggregate_id PK, version, context_version, schema_version,
  state, created`: the latest performance snapshot of an aggregate; disposable.
- **`events_to_publish`** — `event_id PK, aggregate_id, version, user_id,
  event_time`. The outbox: owners publish what they committed, delivered rows are
  deleted in batches (F26), the outbox poller re-publishes waiting ones. Indexed on
  `(aggregate_id, version)`.
- **`events_archive`** (M6, R11) — the audit events a squash kept: the event row as it was, its
  undo mark (`undone_from`) and when it was archived; read only by `GetArchivedEvents` and
  `StoredDataCheck`, never by restores or builds.
- **`online_jobs`** (1.0.1-RC2, CR-3, D91) — each online job's saved state (`indexes`, `spaces`: state, result JSON,
  error) for `OnlineJobsRunner`. An operator's `releaseBuildHold()` is the
  `schema_steps` row `build_hold_released`.
- **`restore_failures`** (1.0.1-RC2, CR-4, D90) — the aggregates that could not be restored, per aggregate and place
  (`owner`, `check` for `RestoreCheck`, `build` with the projection, build and subscriber): the event it failed at, the
  cause, first and last seen, times, `skipped` (`SkipAggregate`). Upserted by owners and builders, cleared when the
  aggregate restores there again, is deleted or its build dropped; listed by `EventStoreState.restoreFailures`.

### Event bus tables (unused since 1.0)
- **`event_bus`** (the 0.12 cursor of the last published version per aggregate) and
  **`events_to_route`** are no longer read or written: the bus keeps no cursor (D7).
  The online job `leftovers` drops them (`dropLegacyTables`, F360, D24's contract step).

### Projections / subscriptions / sagas / commands / documents
- **`subscriptions`** (`SubscriptionsState.scala`) — per (subscriber type,
  subscription type, aggregate) last-processed version. Optimistic locking by
  version compare. Index on `aggregate_id`; unique on
  `(subscriber_type_id, subscription_type, aggregate_id)`. Live mode caches the versions
  of at most 10 000 aggregates (LRU); the database decides.
- **`subscription_failures`** (since 1.0, D20a) — per subscription, the aggregate it gave
  up on: failed version, error, since. A permanent delete waits while the aggregate has
  a row here.
- **`sagas`** (`PostgresSagaSchemaInitializer.scala:12`) — saga progress. The table
  *is* auto-created (`CREATE TABLE IF NOT EXISTS sagas`), with a unique index on
  `(name, saga_id)` (since 1.0, F34).
- **`commands_responses`** (`CommandResponseState.scala`) — idempotent command
  responses keyed by idempotency key: unique index on `key` (since 1.0, F9), response info
  in `info`/`info_type_id` (F64), rows removed after a retention period.
- **`projections`, `projection_builds`, `projection_build_objects`** (`ProjectionRegistry.scala`, M4) — per
  projection name the active build and the build in progress; per build its version, table suffix,
  subscriber identity, context versions, position, types, time worked and records skipped; the tables and sequences
  each build named.
- **`projection_history`** (1.0.10, O4) — a row per finished build: versions, records, time worked, skipped, bytes.
- **`projection_<name>`** (`PostgresDocumentStore.scala`) — read models stored as
  `JSONB` with `space_id, id PK, version, document`. Supports dynamically created
  GIN/expression indices over JSON paths. Auto-migrates (adds `space_id`, drops
  legacy `metadata`).

---

## 6. Conventions & gotchas for editing

- **Pekko, not Akka.** Imports are `org.apache.pekko.*`. Don't add `akka` deps.
- **Actor state is `var` + mutable collections**, relying on single-threaded actor
  semantics. This is safe *only* inside `receive`. **Be very careful with
  `Future {...}` blocks and `onComplete` callbacks** inside actors: they run on a
  dispatcher thread, not the actor thread, so they must **not** touch the actor's
  `var`s/mutable maps. Several places use fire-and-forget Futures — check whether
  they close over actor state.
- **Blocking work** (JDBC) runs on three dispatchers (`BlockingDispatcher`, F27, A6): owners and the library's short
  JDBC on `reactivecqrs.blocking-dispatcher` (32 threads), projections on `projection-dispatcher` (16), builds, drops
  and online jobs on `build-dispatcher` (8). Other actors run their JDBC in futures there and get the result back as a
  message. The pool needs a connection per thread, and those of the builds' readers (`PoolCheck` warns).
  Command handlers run on `reactivecqrs.handler-dispatcher` (F127), off the default one. Never touch `context` from a callback.
- **`sender()` capture**: never call `sender()` inside a `Future`/callback; capture
  it into a val first.
- **SQL** is written with ScalikeJDBC. Two styles coexist: the `sql"..."`
  interpolator (binds params safely) and `SQL(s"...")` with manual string building
  (used for dynamic IN-lists, index/table names, JSON paths). The latter is where
  injection risk lives — table/index/JSON-path fragments are interpolated, not
  bound. Keep identifiers validated (see `PostgresDocumentStore` uniqueId checks); JSON paths go
  through `JsonPath.literal` (F210).
- **Serialization**: events are stored as JSON text via mpjsons keyed by
  `event_type_id` (the class name); `event_type_version` is always 0 (D29). Changing an
  event class shape breaks replay: add a new class (`...V2`) and keep the old one.
- **Snapshots are opt-in** (D30, `AggregateContext.snapshots`): without them an aggregate is
  rebuilt by replaying all its events. A change that alters the state behind a snapshot
  (undo, rewrite, squash, permanent delete) must delete it in its own transaction.
- **Logging**: use `MyActorLogging` / slf4j; production code has no `println`.
- **Warnings**: the whole build (main, tests, bench) compiles without a warning (18/10/2026); keep it so, as
  a new warning is then seen. A refutable pattern a spec relies on is marked `: @unchecked`.
- **Metrics** (R19): measures go through `ReactiveMetrics(system).metrics` (`count`, `time`, `gauge`; no-op by
  default); the names and tags are listed in ARCHITECTURE §14, and `RecordingMetrics` records them in tests.
- **`asInstanceOf`** is used liberally to recover generic event types after
  deserialization; type mismatches fail at runtime, not compile time.
- **Tests of a fix** start red on the case that broke, and cover what the fix may break nearby: on PostgreSQL where
  a memory double behaves differently (`EventStoreStateSpec` runs on both stores); against what nodes of the release before send
  (`FramesOf100Spec` reads frames written by 1.0.0's own code, to be replaced by those of the first release in production,
  as 1.0.0 never ran there; a message whose shape changes updates its expected value);
  over time under sustained load where a limit or a pace is involved (simulated, as `PassivationSpec`); and under the
  supervision production uses (builders under a stopping parent).
- **User docs**: the book in `docs/book/` teaches the library to its users. A change to what a user writes or
  runs (an option, a message, a default, a host step) updates its chapter in the same commit (`docs/book/STYLE.md`),
  and its Polish translation in `docs/book_pl/` (same file names and code blocks; terms in `docs/book_pl/STYLE.md`).

---

## 7. Known problems and planned work

The catalogue of known problems that used to live here moved to `docs/KNOWN-ISSUES.md`
(decision D5): the open issues (F-numbers) with severity, confidence, the fix milestone and their
status, the decisions (D-numbers), the invariants (I1–I9) and the architecture reviews
(AR-numbers); the closed issues, by area, are in `docs/KNOWN-ISSUES-ARCHIVE.md` (search both for an
F-number named in the code). `docs/IMPLEMENTATION-PLAN.md` orders the work into milestones M1–M7 and keeps
a progress log. Before changing behaviour, check both: a problem may already be fixed, or
planned in a way that the change must follow. Measured performance is in `docs/perf/`;
behaviour under high volume and load, with recommendations, is in `docs/SCALING.md`. The risk assessment of
1.0.0 (`docs/RISK-ASSESSMENT.md`, 18/10/2026) traces 90 open failure scenarios (F185–F274): each one's mechanism,
validation, fix and regression test, the compound failures they make together, and the order to fix them in (§13);
each area's working notes are in `docs/risk-assessment/`. The second assessment (`docs/RISK-ASSESSMENT-2.md`,
18/10/2026, of 1.0.1-SNAPSHOT at `2453711`) checked those fixes and found 61 more (F275–F335, notes in
`docs/risk-assessment-2/`), among them regressions of 1.0.1 to fix before its release (its §6).

---

## 8. Where to look first

| You want to understand… | Start here |
|---|---|
| Public API a domain author implements | `api/.../AggregateContext.scala`, `Command.scala`, `Event.scala`, `CommandResult.scala`; example `testdomain/.../shoppingcart/` |
| How a command becomes events | `core/.../commandhandler/AggregateCommandBusActor.scala`, `core/.../aggregate/AggregateOwner.scala` |
| Aggregate state & persistence | `core/.../aggregate/{AggregateOwner,AggregateRestorer}.scala` |
| Squash and duplication chains | `ARCHITECTURE.md` §4.6, `AggregateOwner.squashHistory`, `PostgresEventStoreState.squash`, `add_duplication_event` |
| Durable events + optimistic lock SQL | `core/.../eventstore/Postgres*` |
| Event delivery, acks, back-pressure | `core/.../eventbus/{EventsBusActor,FlowControl}.scala`, `core/.../delivery/*`, `docs/design/M2-delivery.md` |
| Read models | `core/.../projection/*`, `core/.../documentstore/*` |
| Process managers | `core/.../saga/*` |
| Full wiring of a system | `testdomain/.../spec/ReactiveTestDomainSpec.scala` |
| Replay / rebuild | `core/.../rebuild/*` (M4), `docs/design/M4-rebuild.md` |
| What an operator is told, and the metrics | `core/.../operations/*`, ARCHITECTURE §14 and §16 |
| Limits, throttling and failure under load | `docs/SCALING.md`, `docs/perf/load-M5.md` |
| Purging an organization | `core/.../space/SpacePurge.scala`, ARCHITECTURE §4.7 |
| Moving an organization between installations | `core/.../space/{SpaceExport,SpaceImport,SpaceFormat}.scala`, ARCHITECTURE §4.8 |
| Ephemeral aggregates (drafts in memory) | `AggregateCommandBusActor.ephemeral`, `core/.../eventstore/EphemeralEventStoreState.scala`, `AggregateOwner.materialize`, ARCHITECTURE §4.10 |
| Erasure: the complete rewrite | `core/.../rewrite/HistoryRewriter.scala`, `AggregateOwner.rewriteHistory`, `PostgresEventStoreState.rewriteEverywhere`, ARCHITECTURE §4.9 |
| How a user uses the library (the user docs) | `docs/book/` (a step-by-step book; how to write for it: `docs/book/STYLE.md`) |
| The cluster: placement, members, singletons and their role (A2), messages between nodes | `core/.../cluster/*` (`Members`, `Singletons`, `ClusterSerializer`, `MessageSize`, `SizeEstimate`), `ARCHITECTURE.md` §13, `docs/design/M5-cluster.md`; multi-node tests on the test kit's `TestCluster` (`testdomain/.../spec/CartCluster.scala`); a deployment: E2 (`examples/.../e2`, `examples/deploy/e2`) |
