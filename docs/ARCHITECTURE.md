# ReactiveCQRS — internals reference

A working map of how the library defines aggregates, persists them, publishes their
events and feeds projections/listeners. It is meant as the baseline for future changes
to the library's behaviour.

> **Provenance.** Static read of `master` @ `4b5060f` (version 0.12.47), 16/10/2026, updated for
> the changes of milestones M1 (to `cc8925c`), M2 (the delivery module, to `v1.0.0-M2`), M3 (the
> aggregate owner, to `v1.0.0-M3`), M4 (projection builds), M5 (the cluster), M6 (organizations and
> the data lifecycle) and M7 (the saga runner, the release's findings), and checked against that
> code at each milestone review, the last on 18/10/2026; the parts changed for 1.0.10 (not released yet)
> were read again on 22/12/2026. Where a milestone changed the code, references name
> methods; the remaining line numbers are from `4b5060f` and may have drifted
> by a few lines. Defaults and limits quoted below are the literal values in the code;
> measured performance is in `docs/perf/`. How the library behaves under high volume and
> load (where it throttles, memory, how it fails or stalls, what to do) is in `docs/SCALING.md`.
>
> **Naming.** There is no `events_queue` table or class. The publication queue is the
> **`events_to_publish`** table (a transactional outbox). The 0.12 bus cursor, the
> **`event_bus`** table, is no longer used since M2 (D7, D24). This document uses those names.

---

## 0. File index

Short names used throughout (all under `core/src/main/scala/io/reactivecqrs/core/`
unless the path says `api/` or `testdomain/`).

| Short name | Path |
|---|---|
| `AggregateContext.scala`, `Command.scala`, `Event.scala`, `CommandResult.scala`, `CustomCommandResponse.scala`, `Aggregate.scala` | `api/src/main/scala/io/reactivecqrs/api/` |
| `AggregateCommandBusActor.scala`, `Owners.scala` (where a type's owners run, M5), `CommandResponseState.scala`, `Idempotency.scala` | `commandhandler/` |
| `AggregateOwner.scala` (with `OwnerSettings`), `AggregateRestorer.scala`, `OutboxWriter.scala`, `SquashScheduler.scala` (M3) | `aggregate/` |
| `PostgresEventStoreState.scala`, `PostgresEventStoreSchemaInitializer.scala`, `EventStoreState.scala` | `eventstore/` |
| `EventsBusActor.scala`, `InFlight.scala` (its deliveries, F212), `FlowControl.scala` (its windows, F93) | `eventbus/` |
| `UidGeneratorActor.scala`, `IdPool.scala` (ids from pools fetched ahead, M3) | `uid/` |
| `BlockingDispatcher.scala` (the threads for JDBC work, F27, A6; with `PoolCheck`, F272) and `reference.conf` (the dispatchers, the serializer's bindings) | `util/`, `core/src/main/resources/` |
| `Errors.scala` (what a failure says, and whether it is transient), `DatabaseFailure.scala` (what the database refused work for, C8) | `util/` |
| `ClusterSerializer.scala` (with `ClusterSerialization` and `RemoteFailure`), `MessageSize.scala` and `SizeEstimate.scala` (what fits a frame, F121, F329), `Singletons.scala` (actors that run once, M5), `Members.scala` (the nodes, and those lost, A5) | `cluster/` |
| `SchemaLock.scala` (one schema initialization at a time, F63) | `util/` |
| `SequenceGate.scala`, `RedeliveryPolicy.scala`, `OutboxPollerActor.scala`, `Republish.scala` (the delivery module, M2), `DeliveryContents.scala` (deliveries by reference, F365) | `delivery/` |
| `OutboxDeletes.scala` (batched outbox deletes) | `eventstore/` |
| `Backoff.scala` (retry waits, AR6) | `util/` |
| `ProjectionActor.scala`, `SubscriptionsState.scala`, `SubscribableProjectionActor.scala`, `AggregateListenerActor.scala` | `projection/` |
| `ProjectionBuilder.scala`, `ReplaySource.scala`, `Projections.scala` (the runtime and `ProjectionSupervisor`), `ProjectionRegistry.scala`, `ProjectionBuild.scala` (M4), `Retirement.scala` (drops replaced builds, B5), `UpdatePlan.scala` (what an update builds, O4) | `rebuild/` |
| `Operations.scala`, `Problems.scala`, `DatabaseSessions.scala` (what is wrong now, and what to do; §16) | `operations/` |
| `SagaDefinition.scala`, `SagaRunner.scala`, `SagaActor.scala` (deprecated), `PostgresSagaState.scala`, `PostgresSagaSchemaInitializer.scala` | `saga/` |
| `PostgresDocumentStore.scala`, `DocumentStoreCache.scala` | `documentstore/` |
| `AfterCommit.scala` (cache updates after commit) | `util/` |
| `StoredDataCheck.scala` (dry run of stored JSON, D78) | `tools/` |
| `Baseline.scala`, `ProjectionUpdates.scala`, `ProjectionRebuilds.scala`, `Sustained.scala` (performance bench) | `bench/src/main/scala/io/reactivecqrs/bench/` |
| `ShoppingCartAggregateContext.scala`, `ShoppingCartsListProjection.scala` | `testdomain/src/main/scala/io/reactivecqrs/testdomain/shoppingcart/` |
| `ReactiveTestDomainSpec.scala` (full system wiring) | `testdomain/src/test/scala/io/reactivecqrs/testdomain/spec/` |

---

## 1. The big picture

```
caller ──command──▶ AggregateCommandBusActor          one per aggregate TYPE
                      │ takes CommandId / AggregateId from pools (UidGeneratorActor)
                      │ CommandEnvelope(respondTo, commandId, command)
                      ▼
                    AggregateOwner                     one per aggregate INSTANCE, owns state+version
                      │ idempotency lookup (commands_responses); runs the command handler as a Future
                      │ localTx: add_event(s) → events, aggregates, events_to_publish (+ command response)
                      │ answers the caller; PublishEvents(type, events, id, Option(root))
                      ▼
                    EventsBusActor                     one per system
                      │ IdentifiableEvents | AggregateWithType | AggregateWithTypeAndEvents
                      ▼
                    ProjectionActor / AggregateListenerActor  (N subscribers)
                      │ SequenceGate; localTx: listener(...) + SubscriptionsState compare-and-set
                      │ MessageAck | MessageFailed | RequestRepublish (a gap)
                      ▼
                    EventsBusActor ──PublishEventsAck──▶ AggregateCommandBusActor
                                                          ├─ deletes the outbox rows (batched)
                                                          └─ passes the ack to a live owner

OutboxPollerActor (one per system) ──Republish──▶ EventsBusActor ──▶ the type's command bus ──▶ owner
   every 30 s reads events_to_publish; re-publication at 3 and 6 minutes, "undelivered" at 10 (D8)
```

Wiring reference: `ReactiveTestDomainSpec.scala` (fixture). The host application must
initialise the ScalikeJDBC singleton connection pool before creating any component
(`README.md`), and call `initSchema()` on `PostgresTypesNamesState`,
`PostgresEventStoreState`, `PostgresCommandResponseState`, `PostgresSubscriptionsState` and
`PostgresSagaState`; the uid generators and the document stores create their own tables.
It creates the event bus, its subscribers and the command buses, sends the bus
`RegisterSubscribers(subscribers)` (D15), and creates one `OutboxPollerActor`. Since 1.0 the
saga index build refuses duplicate `(name, saga_id)` rows (F34).

---

## 2. Defining an aggregate

An aggregate has two halves: the **model** (an immutable value) and an
**`AggregateContext`** that binds commands, command handlers, events and event handlers
to that model.

### 2.1 The model

- A plain immutable case class, e.g. `case class ShoppingCart(name: String, items: Vector[Item])`
  (`testdomain/.../Model.scala:3`).
- The framework exposes it as `Aggregate[R](id, version, aggregateRoot: Option[R])`
  (`Aggregate.scala:16`). `aggregateRoot` is `None` when the aggregate never existed
  (version 0) or when an event handler returned `null`, which means "deleted"
  (`Option(root)` in `AggregateOwner.publish`).
- **It must be immutable.** The same instance is held by the owner, given to command handlers
  that run as futures, and sent inside `PublishEvents` to the bus and every subscriber, on
  other threads (`AggregateOwner.runHandler`, `publish`).
- **Its type key** is `AggregateType.of[R]` everywhere (since M3, D75, F50): Scala's full name
  of the class (`Outer.Inner` for a nested one), as the store has always kept it, taken from
  the class without runtime reflection. Before M3 three derivations agreed only for top-level
  classes, so a nested root was never routed to projections.
- Identifiers (`api/.../id/`): `AggregateId` (Long; no instance pool since M3, F32), `AggregateVersion` (Int,
  starts at `ZERO`, +1 per persisted event, pooled below 1000), `SpaceId` (tenant/partition
  id written by the first event), `UserId`, `CommandId`, `SagaId`.

### 2.2 Events (`Event.scala`)

| Base class | Extra members | Persisted by (SQL function) | Repository behaviour after persist |
|---|---|---|---|
| `Event[R]` | — | `add_event` with `space_id = -1` | applied incrementally |
| `FirstEvent[R]` | `spaceId` | `add_event`; creates the `aggregates` row when expected version is 0 | applied incrementally |
| `UndoEvent[R]` | `eventsCount` | `add_undo_event`; marks the last N non-noop events and itself as noop | full state re-read |
| `DuplicationEvent[R]` (is a `FirstEvent`) | `baseAggregateId`, `baseAggregateVersion`, `spaceId` | `add_duplication_event`; copies the base's duplication chain | full state re-read; skipped in tryout |
| `PermanentDeleteEvent[R]` | — | `add_event` | rows hard-deleted once the bus confirms publication (§4.5) |

- An ordinary event on an aggregate that has no `aggregates` row fails inside
  `add_event` ("Maybe FirstEvent was not used",
  `PostgresEventStoreSchemaInitializer.scala:154-155`).
- Events carry a `ClassTag` of their aggregate root (`Event.aggregateRootClass`; a `TypeTag`
  before M3, D75); the persist path takes the aggregate type key from it.
- Storage format: JSON text (mpjsons), with the class identified by a `types_names` id;
  `event_type_version` is always 0 (D29).
- **Metadata envelope** (since M3, D32, R13): a command that mixes in `WithMetadata` gives each
  of its events an `EventMetadata(actor, correlationId, causationId, traceContext, spaceId,
  custom)`, stored in `events.metadata`. Event handlers do not see it; listeners get it as
  `EventInfo.metadata`, live, re-published and replayed, and event queries return it. An event
  stored without one has its user as the actor (`EventMetadata.ofUser`). A history rewrite
  keeps it.

### 2.3 Changing an event class (D29)

There is no event versioning since 1.0: an event is stored under its own class name with
`event_type_version` 0. To change an event's shape, keep the old class (deprecated) and add a
new one (`ItemAddedV2`); event handlers and projections handle both. Renaming or moving a
stored event class breaks restore and replay. A stored row with another type version (written
through the removed `EV(...)` mappings) fails to read with `UnsupportedEventVersionException`;
`StoredDataCheck` counts such rows on a production copy before the upgrade.

### 2.4 Commands (`Command.scala`)

The five kinds are **abstract classes**, so a command is exactly one kind; the bus tells
them apart by class (`AggregateCommandBusActor.receive`).

| Kind | Members | State the handler runs on | Version check | On concurrent modification |
|---|---|---|---|---|
| `FirstCommand` | `userId`; since 1.0 optionally `chosenAggregateId` | `initialAggregateRoot` | expected = 0 | `AggregateConcurrentModificationError` (the chosen aggregate exists) |
| `Command` | `userId`, `aggregateId`, `expectedVersion` | the owner's state; the owner reloads first when the expected version is newer than its own (F19) | strict | `AggregateConcurrentModificationError` at once, without running the handler; also for an aggregate that does not exist (`was` = 0, F67) |
| `ConcurrentCommand` | `userId`, `aggregateId` | the owner's current state | current version | handler run again on the new state, at most 10 attempts, waiting 10 ms doubling to 500 ms, jittered (`AggregateOwner.conflict`, D37) |
| `RewriteHistoryCommand` | + `expectedVersion`, `eventsTypes` | the state and the events of `eventsTypes` | strict | error |
| `RewriteHistoryConcurrentCommand` | + `eventsTypes` | the current state and the events of `eventsTypes` | current version | run again like `ConcurrentCommand`, with the events read again (fixed F73) |

Mix-in `IdempotentCommand[IID]` with `idempotencyId: Option[IID]` makes a command take
effect once per key `IID.asDbKey` (`SagaStep(sagaId, step)` → `"sagaId|step"`); keys are
global across aggregate types. Since 1.0 (D12, fixed F9) the `Idempotency` module
(`core/commandhandler/Idempotency.scala`) owns the rules: the response is stored in the
persist transaction, a copy that finds the key taken rolls back and gets the stored
response, and so does a copy that meets a version conflict. Stored responses are removed
after the response state's retention period (default 30 days; each command bus runs the
clean-up hourly). A `FirstCommand` can name its aggregate in `chosenAggregateId` (an id
from `ReserveAggregateId`), so a resent creation cannot create a second aggregate.
Limits: only commands that changed state store a response, so a copy of a command that
failed or produced no events runs again; the info of a `CustomSuccessResponse` must be of a
class without type parameters; the host must call `PostgresCommandResponseState.initSchema()`
(its insert needs the unique index).

### 2.5 Command handlers and results

`commandHandlers: R => PartialFunction[Any, GenericCommandResult[Any]]`
(`AggregateContext.scala:36,44`). The function receives the current root (for a
`FirstCommand`, `initialAggregateRoot`) and returns one of (`CommandResult.scala`):

| Result | Effect | Response to caller (`CustomCommandResponse.scala`) |
|---|---|---|
| `CommandSuccess(events, info)` | events persisted | `SuccessResponse(id, version + n)`, or `CustomSuccessResponse(id, version + n, info)` when `info` is not `Nothing` |
| `CommandSuccess(Nil)` | nothing written at all, not even a statement (R9, `AggregateOwner.persistOrAnswer`) | `SuccessResponse(id, version)` |
| `CommandFailure(msgs)` | nothing persisted | `FailureResponse(msgs)` |
| `RewriteCommandSuccess(rewritten, events, info)` | past events overwritten, then new events persisted | as success |
| `AsyncCommandResult(Future[...])` | the future's result comes back to the owner as a message | as above |
| exception or unhandled command (`MatchError`) | logged with an errorId | `CommandHandlingError(name, errorId, commandId)` |
| no result within `AggregateContext.commandTimeout` (60 s) | a result that comes later is dropped: the command is not applied (since M3) | `CommandHandlingError` (F20, R5) |
| serial mode: `maxQueuePerAggregate` commands already wait | not run | `CommandRejected(id, reason)` (R8) |
| the aggregate's restore failed (§4.4) | nothing persisted | `CommandHandlingError` |
| no id available (the uid generator fails) | nothing persisted, the bus keeps running (F75) | `CommandHandlingError` with command id 0 |
| event handler failed before persisting, or the database refused the persist | nothing persisted | `EventHandlingError(...)` |
| the connection failed during the persist (`Errors.transient`) | not known; the owner reads the aggregate again | `CommandHandlingError` (F253) |
| version mismatch (memory or SQL) | nothing persisted | `AggregateConcurrentModificationError(...)`, or the stored response for an idempotent command whose copy won |
| idempotency key taken, but its response already removed by retention | nothing persisted | `CommandHandlingError` |

`AggregateContext` provides an implicit `Future[CustomCommandResult] → AsyncCommandResult`
conversion (`AggregateContext.scala:26-28`). A command sent to a deleted aggregate, or to one that does not
exist, fails with "is already deleted" (or "does not exist") and yields
`CommandHandlingError` (`AggregateOwner.runHandler`).

### 2.6 Event handlers

`eventHandlers: (UserId, Instant, R) => PartialFunction[Any, R]` (`AggregateContext.scala:38,42`).
They run in three places:

1. **Before persisting**, on a copy of the state (`AggregateOwner.nextRoot`). A failure
   aborts the command with `EventHandlingError`; nothing is written. After the commit the
   copy becomes the owner's state, so they run once per event (fixed F25).
2. **Restore** on the owner's first message, and again on every reload: after an SQL
   conflict, when a command expects a newer version than the owner holds (F19), and after an
   undo, a duplication event or a rewrite (`AggregateRestorer.restore`).
3. **Replay** during projection builds: the builder reads each aggregate whole and restores
   its states from its snapshot or history and the events after it (`ReplaySource`, §8.1).

Rules that follow:

- Handlers must be **pure and deterministic**. Restore and replay must reproduce live state;
  handlers get the same timestamp live, on restore and on replay (fixed F7: one timestamp
  per persist, truncated to microseconds).
- Return `null` to mark the aggregate deleted.
- Handle `UndoEvent` subclasses (they go through tryout; the test domain returns the root
  unchanged, `ShoppingCartAggregateContext.scala:32`).
- Handle `DuplicationEvent` subclasses by returning the given root unchanged: on restore,
  the base aggregate's events have already been applied (`:27`).
- Undone (noop) events are skipped on restore but still count towards the version
  (`AggregateRestorer.restore`).

### 2.7 `AggregateContext`: the binding unit

```scala
abstract class AggregateContext[R : ClassTag] {           // AggregateContext.scala:24
  def initialAggregateRoot: R                             // state before the first event
  def commandHandlers: R => PartialFunction[Any, GenericCommandResult[Any]]
  def eventHandlers: (UserId, Instant, R) => PartialFunction[Any, R]
  def rewriteHistoryCommandHandlers                       // optional; default throws
      : (Iterable[EventWithVersion[R]], R) => PartialFunction[Any, GenericCommandResult[Any]]
  val version: Int                                        // bump to force projection rebuild
  val commandTimeout: FiniteDuration = 60.seconds         // since 1.0 (R5): answer CommandHandlingError after it
  val snapshots: Option[SnapshotPolicy] = None             // since 1.0 (D30): performance snapshots, opt-in
  val commandProcessing: CommandProcessing = Concurrent    // since 1.0 (R8, D31): or Serial(maxQueuePerAggregate, Reject)
  val squash: Option[SquashPolicy[R]] = None               // since 1.0 (D47-D52, R11): squash events, automatic squash, the archive
  val placement: Placement = Placement.Local               // since M5 (D43): or Sharded(numberOfShards)
  val writtenFrom: Map[Class[_], String] = Map.empty       // since M5 (D67): new classes written once every node reads them
  val aggregateType: AggregateType = AggregateType.of[R]  // the root's class name; the routing key everywhere
}
```

- `aggregateType` keys the bus subscriptions and the `types_names` row. Renaming or moving
  the root class creates a **new** aggregate type; existing rows stay keyed by the old id.
- `version` decides which managed projections are built again: one that receives the
  context's states is rebuilt when it changes (D63, §8.2).
- The context is turned into a running component with
  `AggregateCommandBusActor(context, uidGenerator, eventStoreState, commandResponseState, eventBus, maxInactivityMillis = 12 h, keepAliveLimit = 200, failedRestoreRetryAfter = 5 s)`
  (`AggregateCommandBusActor.apply`).
- Example: `ShoppingCartAggregateContext.scala` (commands in `Commands.scala`, events in
  `Events.scala`, pure handler functions in `CommandsHandlers.scala` / `EventsHandlers.scala`).

---

## 3. Write path: command → events

1. **Routing** (`AggregateCommandBusActor.route`). The bus takes a `CommandId` (and, for a
   `FirstCommand` without `chosenAggregateId`, a new `AggregateId`) from pools of 10 000 that it
   asks `UidGeneratorActor` for ahead, when a fifth is left (`IdPool`, F23: no `Await`). A command
   that arrives while no id is at hand waits, with the ones after it, until the pool comes; the
   bus keeps answering other messages meanwhile. When a pool does not come, the waiting
   commands get `CommandHandlingError` (F75), and the next command asks again; a message the
   bus does not understand gets `Status.Failure` (F70). It sends `CommandEnvelope(respondTo, commandId, command)` to the aggregate's
   `AggregateOwner`, creating it if needed; an id just taken from the pool makes a *fresh*
   owner, which skips the restore query.
2. **Idempotency** (`AggregateOwner.attempt`). For an `IdempotentCommand` with a key, a
   synchronous `commands_responses` lookup returns the stored response instead of
   executing. Copies running at the same time are settled at persist (step 5).
3. **Version check.** A `Command` or `RewriteHistoryCommand` expecting a version above the
   owner's reloads first (another writer moved the aggregate on, F19); a mismatch is
   `AggregateConcurrentModificationError` at once, without running the handler. A
   `FirstCommand` expects version 0; the concurrent kinds run on the current version.
   **Serial mode** (`commandProcessing = Serial(...)`, R8, D31): the owner starts one command
   at a time, in arrival order, the next when the current one is answered; so every handler
   sees the latest state and nothing conflicts. The idempotency check runs when a waiting
   command starts; a command beyond `maxQueuePerAggregate` waiting ones is answered
   `CommandRejected` at once; a command's timeout counts from its arrival.
4. **Handler** (`AggregateOwner.runHandler`). The handler runs as a `Future` on the owner's
   state (an immutable value; a rewrite also gets the events of the classes it names, read
   before); an `AsyncCommandResult` is flattened, and the result comes back as a message. A
   timer per command answers `CommandHandlingError` at the context's `commandTimeout` (R5); a
   result that arrives later is dropped, so a timed-out command is never persisted.
5. **Persist** (`AggregateOwner.persist`). A command without events writes nothing (R9).
   When another command persisted since the handler started, a `ConcurrentCommand` (or
   concurrent rewrite) runs again on the new state after a `Backoff` wait (10 ms doubling to
   500 ms, jittered, at most 10 attempts, D37), and any other command gets the conflict error
   (after the idempotency check). Otherwise the event handlers run once, on a copy of the state
   (F25), and one `eventStore.localTx` on the owner's thread
   - optionally overwrites past events (rewrite commands),
   - calls `persistEvents` (`add_event` per event, or one `add_events` call for 2+
     plain/first events), with one timestamp truncated to microseconds (D10),
   - stores the idempotent command response in the **same transaction**
     (`INSERT … ON CONFLICT (key) DO NOTHING`; nothing inserted means the key is taken).
   - calls the context's outbox writer, if it mixes in `WithOutboxWriter` (R12, D33), with the
     aggregate, its new version and the events: rows of the application's own in the same
     transaction, so a failure rolls the events back, and a copy whose idempotency key is
     taken never reaches it. The transaction is an `AfterCommit` one, so cache updates made in
     it apply only after the commit.

   Any failure inside the transaction is thrown, so it rolls back whole (fixed F68).
6. **After commit** the copy of step 5 becomes the owner's state (undo and duplication
   events, and rewrites, re-read it from the store instead), the events are published,
   waiting `GetAggregateMinVersion` queries are answered, and the caller gets the response
   with the new version. Every other outcome is one answer as well: "Concurrent aggregate
   modification exception" from PostgreSQL → reload, then the conflict rule of step 5; a
   taken idempotency key → the stored response; a lost connection → `CommandHandlingError`, the outcome
   not known, and the aggregate read again (F253); anything else → `EventHandlingError`. If the
   re-read after an undo, duplication or rewrite fails, nothing is published and the owner
   enters the failed-restore state (§4.4); the caller still gets success, because the events
   are committed, and the outbox poller has them re-published later.

Ordering note: the state changes before the next message is processed (fixed F69), so a
command whose handler ran on the older state meets the version check of step 5. The SQL lock
(§4.2) still catches writers outside the owner.

---

## 4. Aggregate persistence (PostgreSQL)

Every table, sequence and function lives in the schema the connection's `search_path`
selects, and catalog lookups are limited to `current_schema()` (fixed F71), so one database
can hold several installations or copies in separate schemas. The test suite uses this: each
run works in a new schema (`TestDatabase`).

### 4.1 Event-store tables (`PostgresEventStoreSchemaInitializer.scala`)

| Table | Columns / keys | Role |
|---|---|---|
| `events` (`:29-41`) | `id` (from `events_seq`) PK, `user_id`, `aggregate_id`, `event_time TIMESTAMP`, `version`, `event_type_id`, `event_type_version` (always 0, D29), `event TEXT`, since M3 `metadata JSONB` (the envelope, D32; null when none); indexes `(aggregate_id)`, `(aggregate_id, id)`, and `(aggregate_id, version)`, unique since 1.0.1 (`events_aggregate_version_uidx`, F198: no aggregate has two events of one version), made at start on a small store and online by `buildIndexesConcurrently()` on a large one (F38), which keeps the plain index while `StoredDataCheck` reports repeated versions (an event's type and space are its aggregate's own row's: builds read by aggregate, D96) | append-only event log |
| `aggregates` (`:103-115`) | PK `(id, base_id)`, `space_id`, `creation_time`, `type_id`, `base_order`, `base_id`, `base_version`, since M3 `squashed_version` (null unless squashed, D49), since M5 `history_generation` (F119); indexes `(type_id)`, `(base_id)`, since M6 `(space_id, id)` (an organization's aggregates in id order, built online on a large installation), and since M7 `(type_id, id) WHERE id = base_id` (a type's own rows in id order, for the walks of builds, F173; built online on a large installation) | one row per (aggregate, ancestor) in its duplication chain; the own row (`base_id = id`) holds the **current version** used for locking |
| `noop_events` (`:75-81`) | `id` (= `events.id`) PK, `from_version` | events cancelled by an undo, effective from that version |
| `snapshots` (since M3) | `aggregate_id` PK, `version`, `context_version`, `schema_version`, `state TEXT`, `created` | the latest performance snapshot of an aggregate (D30, §4.3); disposable |
| `events_archive` (since M6) | `id` PK (the event's own), `aggregate_id`, `version`, `event_type_id`, `event_type_version`, `event TEXT`, `user_id`, `event_time`, `metadata JSONB`, `undone_from` (its undo mark), `archived`; index `(aggregate_id, version)` | the audit events squashes kept (R11, §4.6): read only by `GetArchivedEvents` and the stored-data checks, never by restores, re-publications or rebuilds |
| `aggregate_lineage` (since M6) | PK `(aggregate_id, copied_from)`, `at_version`, `detached`; index `(copied_from)` | the bases a detached copy read when it was detached (every detach writes them, D76, and so does a squash of the copy itself, F193): a complete rewrite of a base follows them to the copies that hold its values (§4.9) |
| `history_rewrites` (since M6) | `id` PK, `aggregate_id` (indexed), `user_id`, `at`, `change_class`, `classes`, `fields`, `events`, `archived` | one audit row per complete rewrite of an aggregate (D76): who, when, which change, the event classes and fields it altered, how many rows; never a value |
| `events_to_publish` (`:83-101`) | `event_id` PK, `aggregate_id`, `version`, `user_id`, `event_time`; index `(aggregate_id, version)` | **outbox**: events not yet confirmed by every subscriber |
| `schema_steps` (since M6) | `name` PK, `completed` | online steps that have completed (D69), and the operator's `build_hold_released` |
| `types_names` (`TypesNamesState.scala`) | `id SMALLINT`, unique `name` | class-name ↔ id dictionary (aggregates, events, subscribers, responses) |
| `commands_responses` (`CommandResponseState.scala`) | `id`, `key` (unique), `handling_timestamp` (indexed, for retention), `response`, `response_type_id`, and since 1.0 `info`, `info_type_id` (the info of a `CustomSuccessResponse`, F64), since M6 `aggregate_id` (indexed: the aggregate of the response, for a purge, R17) | idempotent responses (D12) |

### 4.2 Stored procedures and optimistic locking

`add_events(user, space ids[], aggregate, expected_version, aggregate type, event types[], time, events[], metadata, expected_generation)`,
used for the plain and first events of a command (since M3 one call per command, F31):

1. `UPDATE aggregates SET base_version = base_version + n WHERE id = agg AND base_id = agg RETURNING base_version - n, space_id, history_generation`.
   The row lock serialises concurrent writers to the same aggregate.
2. No row: when `expected_version = 0` and the first event's space id is `>= 0` (a first
   event), insert the `aggregates` row; otherwise raise.
3. When `current_version != expected_version`, raise "Concurrent aggregate modification exception";
   so too, since 1.0.1, when `expected_generation >= 0` and the aggregate's history generation is
   another (F195): a rewrite, an undo or a state-changing squash committed since the command's
   state was read, though the version is the same. The form of 1.0.0 without the generation
   stays, calling this one with -1, for nodes of that version during a rolling upgrade.
4. Insert each event into `events` (type version 0, the command's metadata) **and**
   `events_to_publish` with `version = current + i`; return the new version.

The event time is bound and read as UTC whatever the JVM's zone (fixed F65; the column stays
`TIMESTAMP`). Related functions:

- `add_event` is `add_events` with one element.
- `add_undo_event` inserts `noop_events` rows (`from_version = new version`) for the last
  `undo_count` not-yet-noop events (walking back the index on `(aggregate_id, version)`, F31)
  and for itself; refuses an undo that would reach `squashed_version` (D49); deletes the
  aggregate's snapshot (D30).
- `add_duplication_event` locks the base's chain rows (`FOR KEY SHARE`, in key order),
  refuses a base that does not exist or a `_base_version` below the base's
  `squashed_version` (D50), copies the base's `aggregates` chain rows, caps the base row at
  `_base_version`, and appends its own row with `base_order = n + 1`. The lock makes a
  duplication and a squash or permanent delete of its base wait for each other (§4.6).

Version checks happen twice: in memory (the owner) and in SQL. The SQL check is the real
arbiter for writers outside the owner: another node (M5), or a write made outside the
library. Two owners of one aggregate never run at once in one command bus: a new one starts
only after the stopped one terminated (§4.4).

Limits (`PostgresEventStoreState.scala:15-17`): `eventSizeLimit = 100000` characters
(overridable per class), `aggregateVersionLimit = 10000`, `fetchSize = 1000`. The size limit holds
for every event written, the version limit only for events that add a version, and never for a
permanent delete (F244): an aggregate at the limit can still be rewritten, squashed and deleted.

### 4.3 Reading state back

- **Restore** (`readAndProcessEvents`, `PostgresEventStoreState.scala:189-248`): join
  `events` to every `aggregates` chain row of the aggregate
  (`events.aggregate_id = aggregates.base_id AND events.version <= aggregates.base_version`),
  left-join `noop_events` to get the noop flag, order by `base_order, version`. Ancestor
  events rebuild the state but don't increment the version (`aggId == aggregateId` check).
- **The restore module** (`AggregateRestorer`): the state at the newest version, at a version
  or at an instant, and the events behind it; it hides the chains, the noop events and the
  snapshots. The owner restores through it, on its thread, on its first message and on every
  reload (§3); the command bus answers **historical reads** (`GetAggregateForVersion`,
  `GetAggregateAtInstant`, `GetEventsForAggregateForVersion`) with it in a `Future`, without
  an actor (since M3; before, each read started a temporary repository actor), and every event
  of an aggregate (`GetEventsForAggregate`) too, since M5: an owner on another node could not
  send a long history back (F121, §13.1). Restore reads
  stream the rows (autocommit off and a fetch size, fixed F22). A read at an instant first
  finds the aggregate's version at that instant in SQL, then reads up to that version, with
  events undone later still counted as applied then (fixed F39; before, all events were read
  and filtered in Scala, with today's undo flags). A read at a version takes the aggregate's
  squash point in the events' own statement, so the two are of one moment (B2, D51): a squash that
  commits meanwhile gives either the state asked for or a refusal; a read of its own remains
  only when that statement gave no row, and for a read at an instant. Projection builds restore with
  `restoreAt(id, version)`: the same, without reading the type and the history generation, which a
  caller that listed the aggregate by its type and keeps no snapshot does not need. Measured before snapshots: about 230k
  events/s, peak heap growing with the history (450 MB at 500k events, `baseline-M2.md`).
- **Snapshots** (D30, opt-in per context: `snapshots = Some(SnapshotPolicy(every, onPassivation,
  schemaVersion))`). Table `snapshots(aggregate_id PK, version, context_version, schema_version,
  state, created)`: the aggregate's latest state as its root's mpjsons JSON. The owner writes it
  right after a commit that reaches the next multiple of `every`, and when it stops if
  `onPassivation`, in a short transaction of its own on its thread; a failed write is only
  logged. A restore uses it when its context and schema versions match and it lies at or
  before the version asked for, then reads the aggregate's own events after it
  (`readAndProcessOwnEvents`; a duplicate's base events all come before its own); otherwise,
  and for reads at an instant, it reads every event, never failing because of the snapshot
  (R10). A snapshot also records the shape of its state class (`StateShape`: a digest of the
  fields' names and types of the class and of the classes it holds, by Java reflection), and one
  of another shape, or of none (written by 1.0.0), is not used (F196): mpjsons would read a missing
  field as zero, false or null. A restore reads the aggregate's type with its history generation
  (one row) and refuses an aggregate of another type than its restorer's (F197, unless
  `reactivecqrs.aggregate-type-check = log`), so an id sent to the wrong command bus is never
  restored, commanded or squashed there. An undo deletes the aggregate's snapshot, a rewrite those of the aggregate and of its
  duplicates, a squash the one at or below its point, a permanent delete its own, each in its
  transaction. Each of those that may make a state wrong (an undo, a rewrite of the aggregate or
  of its base, a squash or a detach that may change the state) also raises the aggregate's
  `history_generation`, which a restore reads before the history; a snapshot is written only
  while its aggregate is stored at that version and its history is at the generation its state
  was read at (F119), so an owner that stops after such a change, a stale one kept for the next
  owner by a shard, or another node's owner of a `Local` aggregate writes nothing. The guard
  locks the aggregate's row (`FOR SHARE`) and the changes lock it before they delete snapshots,
  so a snapshot write that read the generation before a change in progress waits for it and
  then writes nothing (F237). An owner whose history changed under it (a delete, a detach, a
  rewrite or state-changing squash of its base) is also stopped without writing one (F100).
  A command carries the generation its state was read at: the owner runs it again when the
  generation moved on while its handler ran, and the store refuses its events or its rewrite
  at the commit when the stored generation is another (F195).
- `GetAggregateMinVersion(id, v, maxMillis)` waits in the owner until the version is reached
  and is answered then; when `maxMillis` passes first, it is answered with
  `Failure(AggregateInIncorrectVersionException)` (fixed F81).
- A running owner does not see writes made around it (I1, one writer per aggregate). It reads
  again for a command or query that names a newer version (F19), before a query of a `Local`
  type on a node that is not alone (F131, §13.3), and after a write that was lost to another owner's or
  whose outcome it does not know (F290, §4.4).

### 4.4 Owner lifecycle

- Created lazily on the first command, query or re-publish request for an id: by
  `AggregateCommandBusActor` for a `Local` type, by its shard for a `Sharded` one (D43, §13.3).
  The first message restores the state; what waits in the outbox is re-published when the
  outbox poller asks (D8, F72). A command for an id just taken from the pool says so (`fresh`),
  and an owner that starts with it begins at version 0 without reading.
- **Failed restore** (F10, D11): the owner answers commands with `CommandHandlingError` and
  queries with `Failure(AggregateRestoreFailedException)`, and after `failedRestoreRetryAfter`
  (5 s) asks whoever keeps its messages to stop it (`OwnerPassivate` to the command bus,
  `Passivate` to its shard); the next request restores again in a new owner.
- **Stopping (passivation):** the command bus sends `StopOwner` and keeps the messages that
  arrive for that aggregate meanwhile; the owner answers the commands it started (and any
  waiting min-version queries) and stops; once it terminated, a new owner gets the kept
  messages. Reasons: reaping (below), a permanent delete, a failed restore, and
  `PassivateAggregate(id)` (operations, tests). When the store changed under the owner (a
  permanent delete; `HistoryChanged` from another owner after a rewrite or a state-changing
  squash of its base, or a detach) the bus sends `StopOwnerStale` instead, also to an owner
  stopping already: it writes no snapshot (F100). A sharded owner stops the same way through
  its shard (§13.3).
- **When a write is not this owner's (F290).** Another writer that committed first (another node's
  owner of a `Local` aggregate, or a change of the history) is seen by the refused append: the owner
  looks up the stored version and history generation once, reads only the events after its
  own version when the generation is the same, and restores otherwise; a concurrent command then runs
  again. A write whose answer was lost (the connection ended while it ran) may be committed: its caller
  gets `CommandHandlingError`, and the owner compares its version with the store's now, or before it next
  answers when the store is out of reach (F253). As the database may finish such a commit later, it looks again
  before each answer until `commandTimeout` has passed or a write of its own succeeds (F382). A command that got no connection stored nothing: its
  caller is told so, and the owner reads nothing again.
- **Dispatchers (F27, A6).** The library's `reference.conf` defines four, each a fixed number of
  threads. JDBC work has the first three (throughput 1), so that work which waits for a lock or a slow
  statement takes only its own kind's threads:

  | Dispatcher | Threads | Who runs on it |
  |---|---|---|
  | `reactivecqrs.blocking-dispatcher` | 32 | the owners, so persisting stays synchronous on the owner's thread (F69); and the library's short reads and writes, in futures: the command bus's (historical reads, the permanent delete, expired responses), the uid generator's, the saga state's, the outbox poller's, the squash scheduler's, a purge's and a rewrite's |
  | `reactivecqrs.projection-dispatcher` | 16 | the projections and their supervisors. Managed projections run there by themselves; the host makes the others with `Props(...).withDispatcher(BlockingDispatcher.projections)`, and one left on the default dispatcher logs a warning at start |
  | `reactivecqrs.build-dispatcher` | 8 | what may run for long: the builders (full, targeted, catch-ups), the drops of replaced builds and the online jobs. It needs a few more threads than `buildsAtOnce` and `repairsAtOnce` together |
  | `reactivecqrs.handler-dispatcher` | 32 | command handlers, the application's code, as futures: one that holds its thread for long slows the commands only, not the buses and sagas on the default dispatcher (F127; measured in `docs/SCALING.md` §8) |

  The sizes of the first three are estimates, not measured optima. The JDBC pool needs a
  connection for each of their threads, and for each of the `restoreThreads` of the builds that run
  at once: `PoolCheck` warns once per actor system when it has fewer (F272).
- **Reaping** of a `Local` type's owners (`LocalOwners.sweep`; a
  shard passivates the owners of a `Sharded` type itself): at most every 5
  minutes, and only when a message for some owner arrives. When more than `keepAliveLimit`
  (200) owners are tracked, the least recently used ones idle for more than 2 minutes are
  stopped; any owner idle for more than `maxInactivityMillis` (12 h) too; at most 200 per sweep, the rest a second
  later (F218).
- **Failures (AR7):** the owner never throws from `receive`: a failure that belongs to one
  command or query is answered to its caller; an unexpected failure of the owner itself is
  logged, and its state is read again from the store with the next message. The command bus's
  supervisor strategy stops a failed `Local` owner instead of restarting it (a restart would lose
  its pending callers); a shard restarts a failed entity, which the owner's guards leave nothing
  to do. The event bus, the projections and the outbox poller (M2) also answer or
  log a failing message. `DeathWatch`: the command bus on its owners, the event bus on its
  subscribers.

### 4.5 History rewrite and permanent delete

- **Rewrite** (`RewriteCommandSuccess`): `overwriteEvents` runs `UPDATE events SET event = ?`
  per `(aggregate_id, version)` in the same transaction (`overwriteEvents`), and only where the
  stored event has the same class: a rewrite to another class is refused (D17, F8). The handler
  gets only the aggregate's own events, never its base's (F103). Only new events are published;
  after the commit the owner reads its state again from the store, and the owners of its
  duplicates are stopped to read theirs again (`HistoryChanged`, F100). The test domain pairs
  each rewrite with a compensating event (`CartNameRewritten`); one without a new event is
  stored too, keeping the version and publishing nothing (F146, since M6). The complete rewrite,
  for erasure, is §4.9.
- **Permanent delete**: the bus names the version of a `PermanentDeleteEvent` in its
  acknowledgement (`permanentDeleteAt`); the command bus then calls
  `EventStoreState.deleteAggregatePermanently` and stops the owner, whose state is gone. In one transaction it locks
  the aggregate's chain as a squash does (§4.6), detaches its duplicates (F76, fixed in M3:
  each one's first event becomes the type's squash event of its state at version 1, the
  replaced event archived first when its class is kept, R11), and
  clears the info of its `commands_responses` (by `aggregate_id`, F167; their keys stay until the retention ends, so a retried keyed command gets the old answer, F261), deletes the `aggregates`, `events_archive`, `noop_events` (before `events`, so its sub-select still matches),
  `events`, `events_to_publish`, `snapshots`, `subscriptions` and `aggregate_lineage` rows (as copy or
  as base; the `history_rewrites` audit stays). It deletes nothing and
  gives the reason while a subscription of the aggregate is failed (`subscription_failures`,
  D20a) or when a duplicate was made after the command bus listed them; the event's outbox
  row stays and the next re-publication's ack tries again. A type with duplicates and no
  squash event cannot detach them: the command bus logs an error and the delete waits. In-memory caches are not
  touched.

### 4.6 Squash (D47–D52)

- **Opt-in per context:** `squash = Some(SquashPolicy(toEvent, automatic, keep))`. `toEvent` makes
  the context's squash event from a state: an ordinary `FirstEvent` class of the context,
  handled by its event handlers and projections like any other; the history never holds raw
  state (D48). `keep` names the audit event classes a squash archives instead of deleting (R11).
- **Request:** `SquashAggregate(id, upTo, userId, metadata)` to the command bus, which passes
  it to the owner; the answer is `AggregateSquashed` or `SquashRefused(reason)`. The owner runs
  it on its thread between commands; its version and state stay as they are.
- **The check (D85):** the squash event, and each event that detaches a duplicate, is built
  and checked by the restore module (`AggregateRestorer.squashEvent`, `detachEvents`): the
  event handlers apply it to the initial state as a restore will (by the user it is stored by,
  at the time of the event it replaces), and the result must equal (`==`) the state it
  replaces, or the squash is refused (a permanent delete waits, F76). A class that mixes in
  `SquashMayChangeState` may differ on purpose: it is only applied, not compared; the store
  then deletes every snapshot of that aggregate and of the duplicates still reading it, the
  owner reads its state again, and it asks the command bus (`HistoryChanged`) to stop the
  owners of all its duplicates, which read theirs again (F101). Projections are not told (D51).
- **Preconditions (D51)**, checked by the owner first and again in the transaction
  (`squashBlocker`): not squashed that far already; no outbox rows at or below `upTo`; no
  failed subscription; no undo after `upTo` that undid events at or below it; and, for each
  duplicate the squash detaches, its first event not undone (F105), no outbox row at its
  version 1 and no failed subscription (the detach changes that event).
- **The transaction** (`EventStoreState.squash`): locks, in one statement and in key order,
  every chain row of the aggregate and of each aggregate that reads it (`ORDER BY id, base_id
  FOR UPDATE`; F104: so it cannot deadlock with a duplication, which locks the same way); checks the
  preconditions, and that the duplicates reading it below `upTo` are those the owner
  prepared (else "changed meanwhile", nothing changes); detaches them (D50: the version-1
  event becomes a squash event of the duplicate's state at version 1, its noop rows and its
  chain rows to other aggregates go, the replaced event archived first when its class is kept);
  archives the events of the `keep` classes at or below `upTo` with their undo marks (R11);
  deletes the noop rows at or below `upTo`, the events
  below it, the outbox rows and snapshot at or below it and its own chain rows to its bases;
  replaces the event at `upTo` with the squash event (keeping its id and time, with the
  request's user and metadata); records `aggregates.squashed_version`.
- **After a squash:** an undo that would reach the squash point is refused by
  `add_undo_event` (D49), a duplication below it by `add_duplication_event`; historical reads
  below it fail with `AggregateSquashedException`, checked after the read so a squash during it
  is seen, and so does a read at an instant before the squash event's time (F102); a
  `RepublishRange` from below it starts at
  the squash event; a restore and a rebuild read the squash event first. Versions come from
  the stored events, so they stay as they were.
- **The archive (R11):** `GetArchivedEvents(id)` to the command bus is answered from the store
  in a `Future`, like the historical reads: `Success(ArchivedEvents(id, events))`, oldest first,
  each with its `EventInfo` (version, event, user, time, metadata), its undo mark (`undoneFrom`:
  the version of the undo that cancelled it) and when it was archived. The event at the squash
  point is archived as it was before the squash event replaced it (under the same id). Restores,
  re-publications, historical reads and rebuilds never read the archive: what projections derive
  comes from the squash event on (D51). A permanent delete deletes it with the aggregate (§4.5);
  the purge, the export and the complete rewrite cover it (M6). `StoredDataCheck` reads it like
  `events`, and `StoredDataCheck.usersOf(className)` lists the aggregates that still have events
  or archived events of a class: an empty list means the class can go from the code (D29).
- **Scheduler (D52):** `SquashScheduler(eventStore, targets, options)`, started by the host,
  one per system (a cluster singleton in M5). Each run reads, per type, up to `perRun`
  aggregates that `AutomaticSquash(afterEvents, keepLast, keepNewerThan)` selects
  (`squashCandidates`: on the own row, `base_version - keepLast - coalesce(squashed_version, 0)
  >= afterEvents`; with `keepNewerThan` the point is below the aggregate's first event not older
  than that age, by its own events' times (R11, F246: an import keeps old times under new ids, so no
  boundary over all event ids holds)), going
  on after the last id of the run before, and asks the command bus to squash them one at a
  time (`answerTimeout`); `GetSquashStatus` counts the answers. Its squash events carry the
  actor `system:squash-scheduler`.
- **Costs and operations:** each detached duplicate is restored at version 1 before the
  transaction, which reads its base's history; long duplication chains are an M3 risk to
  measure with release-freezing data. Disk space comes back through (auto)VACUUM; shrinking
  files needs `pg_repack` or `VACUUM FULL`. Contexts with audit duties name their audit
  event classes in `keep` (R11, M6).

### 4.7 Purge of an organization (R17, M6)

`new SpacePurge(eventStore, commandBuses, projections, hooks, options).purge(space)`
(`space/SpacePurge.scala`) removes an organization. The host runs it once, from one node, while
the organization is quiet. Every step is idempotent: a purge that stopped or failed is run again.
It answers a `PurgeReport`: the rows deleted per table, the copies detached, the projections that
cleared the space, what failed or refused, what remains (`complete` when nothing did).

1. **Plan**, reading only: the space's types (`spaceTypes`) and the aggregates of other spaces
   that read the space's (`duplicatesInOtherSpaces`; a copy's chain rows carry the copy's own
   space). It refuses, before a row changes, when a type has no command bus given, or a projection
   refuses `PurgeCheck` (it does not implement `clearForRebuild`; a managed one is building). It
   refuses the platform's space (0) and the legacy one (-1, what was stored before spaces) at once
   (F200).
2. **Detach**: `DetachDuplicates(base, copies)` to the type's command bus, which builds the
   detach events as a permanent delete does and calls `EventStoreState.detachDuplicates`: only
   those copies, under the chain lock, with F143's checks for them. Each copy is detached once,
   through its first base; one refusal ends the purge before a row is deleted.
3. **Delete**, page by page of the space's aggregates, newest first (`spaceAggregates`, on
   `aggregates (space_id, id)`), in batches of at most 1 000 aggregates and 100 000 events (by
   version; a larger aggregate alone), one transaction each: `lockForPurge` locks the batch's
   chains and leaves out an aggregate that a copy of another space reads (a duplication made after
   the plan: the next pass detaches it); the host's `PurgeHook`s delete its rows; `purgeAggregates`
   deletes `noop_events`, `events` (their keys go by the cascade), `events_archive`,
   `events_to_publish`, `snapshots`, `subscriptions`, `subscription_failures`,
   `commands_responses` (by `aggregate_id`) and `aggregates`. Then each type's command bus stops
   the owners (`ForgetAggregates`, without a snapshot; a sharded type's shard starts an owner only
   to stop it, without a restore) and each projection forgets them (`PurgedAggregates`, §6.1);
   their answers pace the batches.
4. **Passes** repeat while one purged aggregates, at most three.
5. **Sagas** tagged with the space (`SagaDefinition.spaceOf`, stored in `sagas.space_id`) are deleted.
6. **Projections** get `PurgeSpace(space)`: `clearForRebuild(OneSpace(space))` in one
   transaction. A purge run again clears them again, even when it finds nothing to delete.

What it does not reach: a `Local` owner of a purged aggregate on another node keeps the state in
memory until its next use (which finds no stored row, F145) or its idle passivation; responses
stored before M6 have no `aggregate_id` and expire with the retention (30 days by default); sagas
started before M6, or of a saga that does not implement `spaceOf`, are not tagged; legacy
aggregates with space `-1` belong to no organization (`backfillSpaces` first); a host table
without a hook. `StoredDataCheck.spaceRows(space)` counts what a space still has, to verify.

### 4.8 Moving an organization: export and import (D40, M6)

`new SpaceExport(eventStore, contexts).write(space, writer)` (`space/SpaceExport.scala`) writes one
organization as JSON lines (`SpaceFormat`): a header (format, source installation, space, time), one
line per aggregate (id, root class, version, squash point, creation time, its chain within the
space), the events in commit order (aggregate, version, class name, the stored JSON, user, time,
metadata JSON, undo mark), then the archived events, then (format 2, F199) a trailer with the counts
and the SHA-256 of every line before it. Classes are named, never numbered. It reads only, streaming
the events, every row in one `REPEATABLE READ, READ ONLY` transaction (F198): a command that commits
meanwhile is in the file whole or not at all (the snapshot holds back vacuum while it runs). An
aggregate whose chain reaches a base outside the space (found by a join, F225) is written detached:
its version-1 event is the type's squash event of its state at version 1, made when its row is
reached, outside the snapshot (a base changed meanwhile gives the same state, D85, or an erased one),
and checked as a detach checks it (D50, D85); it has no chain. A type without a squash event, or
whose context is not given, refuses the export before it writes, as does an id below 1001 in the
space; a squash event that does not give back the state stops the file without its trailer. The
`ExportReport` counts the space's outbox rows (export a quiet organization).

`new SpaceImport(eventStore, uidGenerator, contexts, rewriters).read(file, into)` writes it into
another installation's empty space `into`, in three passes over the file:

1. **Check**, writing nothing (F199): the format (format 1, without a trailer, only with
   `acceptFormat1`), the trailer last with matching counts and digest, an empty target space; every
   class present, looked up without being initialized, an event class an `Event`, a root class one
   of `contexts`; each aggregate's events its versions from its squash point to its version, each
   once, in order; archived events at most its version; its chain's orders 1..n, its chain's and
   lineage's bases in the file and read at most up to their versions; every aggregate within this
   store's version limit. Each exported id this installation has already, and each in the range of
   its aggregate ids' sequence (a pool may hold it, the sequence reach it, or a client choose it,
   F248), gets a fresh one from its pool (`GetNewAggregatesIdsPool`); the sequence is never moved.
2. **Map**, writing nothing: every event read and rewritten as it will be written, checked against
   this store's size limit after its ids are mapped.
3. **Write**: the aggregates' own and chain rows (bases mapped), then the events in the file's order
   under new ids from `events_seq` (so their relative order is kept), each with its undo mark and
   its key, in transactions of at most 10 000 events and 16 MB (F226), then the archived events. Each event is read by
   an `MPJsons` of the import's own (`newMPJsons`, set up like the host's) whose post-deserialization
   transforms map `AggregateId` and `UserId` to the new ids and the exported space to `into`, then
   passed to its type's `ImportRewriter` for references the codec cannot see, and written by the
   store's serializer. No outbox rows: the host rebuilds the space's projections
   (`RebuildAggregates(OneSpace(into))`).

The `ImportReport` gives the counts, the ids remapped, the references to aggregates neither exported
nor in the target, and the reasons it refused or where it stopped (then the host purges `into` and
imports again). Snapshots, outbox rows, subscriptions, command responses and sagas do not move.
A detached copy's lineage moves with it when its base is in the space too, and so does the base of
a copy the export detaches (D76).

### 4.9 The complete rewrite (D76, R15, M6)

For erasure: a change applied everywhere the library keeps an aggregate's values.

- **The change is data**, a `HistoryChange` (`EraseCustomer(id)`); the context says what it does
  with `historyChanges: HistoryChange => PartialFunction[Event[R], Event[R]]` (the events it does not
  match stay) and, for envelopes, `metadataChanges`. A change must be idempotent.
- **One aggregate, in its owner**: `RewriteEverywhere(id, change, userId)` to the command bus runs in
  the owner between commands, like a squash (§4.6). `EventStoreState.rewriteEverywhere` reads the
  aggregate's own events and archived events (streamed, the changed ones held), applies the change,
  and refuses, writing nothing, when it makes an event another class (D17) or alters an undo or a
  duplication event; otherwise, in one transaction under the chain lock, it writes the changed rows
  again in batches (size checked), raises the history generation of the aggregate and of the
  duplicates reading it (their snapshots go, F119), and inserts the audit row; the owner calls the
  host's `OutboxWriter.rewrite` in the same transaction. After the commit the owner has the bus
  stop the duplicates' owners, every time, so a run again repairs a notice a failure lost (F194),
  and reads its state again when the change wrote something or the stored version or generation
  is not the one it holds (a rewrite of a base it reads). The version does not change and nothing
  is published. Answered `HistoryRewritten(id, events, archived, fields, unreadable)` or
  `RewriteRefused`. An event that cannot be read is changed as text by the change's
  `inUnreadableEvent` (counted in `unreadable`), or refuses the rewrite when the change has no
  text form (F245); the owner of an aggregate that cannot be restored runs the rewrite too.
- **Copies**: `HistoryRewriter.rewrite(id, change, userId)` (`core/rewrite`) walks breadth first
  from the aggregate to `EventStoreState.copiesOf` (the duplicates reading it, from the chain rows,
  and the copies detached from it, from `aggregate_lineage`), each once, one owner at a time, then
  has each projection given rebuild every aggregate it visited, changed or not, with
  `RebuildAggregates(OneAggregate(id))`: a copy that reads a changed base shows its values without a
  change of its own (F194), and a run again must rebuild what an earlier run could not (F192).
  Its `RewriteReport` names the aggregates rewritten, unchanged and refused, the bases the first
  one reads (`basesOf`, left alone: the value may come from there), and the projections rebuilt or
  not. Run again, it does the rest.
- **Not reached**: other aggregates' events that copied the value, saga orders, stored responses
  (they expire), projections not named, `events.user_id` (identifiers), exported files.

### 4.10 Ephemeral aggregates (D77, R16, M6)

Aggregates that live in one node's memory: drafts, written and published nowhere until kept.

- **The bus**: `AggregateCommandBusActor.ephemeral(context, persistentBus, uidGenerator, mpjsons, ...)` is
  the command bus with an `EphemeralMode`: its owners are its children whatever the context's
  placement, its store an `EphemeralEventStoreState`, its responses a `MemoryCommandResponseState`, and
  its event bus one of its own without subscribers, which acknowledges every publication at once. The
  owners are the usual `AggregateOwner`s: commands, events, versions, timeouts and queries work as
  for stored aggregates, except that a context's outbox writer (`WithOutboxWriter`) is not called for
  them (F256). A message whose handling throws is logged and dropped, never restarting the bus and
  with it every draft (F257); should it restart all the same, it starts anew: a new store, token and
  block of ids.
- **The store** is the in-memory store without its commit-order list (`commitOrder = false`), so
  dropping an aggregate does not walk every event. It refuses what PostgreSQL refuses (an event's JSON
  longer than its class's limit, written by the host's `MPJsons`; more events than the version limit)
  and what ephemeral aggregates do not do (copies, squash, rewrites); a permanent delete forgets the
  aggregate. One lock guards it; nothing under it does I/O. As every in-memory store, it rolls back
  what a `localTx` that throws wrote to its aggregates (F256), so a keyed creation that loses the key
  leaves no draft.
- **Ids**: `-(token × 2^24 + n)`, with a random 29-bit token drawn when the bus starts and one block of
  2^24 ids per start (D39: |id| below 2^53). A message for an id of another token is answered
  `EphemeralAggregateLost` (a query: `Failure(EphemeralAggregateLostException)`), one for an id the
  bus does not hold `EphemeralAggregateUnknown` (`Failure(NoEventsForAggregateException)`), before
  any owner starts. When the block is spent, new aggregates are answered `CommandRejected`, also one
  that waited for a command-id pool meanwhile (F236).
- **Materialize(id, userId)**: the owner refuses without a squash policy or while commands are under
  way; otherwise it makes its state's squash event, checked as a squash checks it (D85), rejects
  commands (`CommandRejected`) until the outcome is known, and asks the persistent bus to store
  `StoreFirstEvent(userId, event, MaterializationKey(id, start))`: a library first command that the
  owner writes as given, idempotent under the ephemeral id and a random UUID of the bus's start, as
  ids repeat across starts (F209). On `SuccessResponse(newId, _)` it tells its bus
  (`EphemeralMaterialized`), which drops the aggregate, and answers `Materialized(id, newId)`; on
  another answer `MaterializeRefused`, and the aggregate stays. With no answer within the command
  timeout the outcome is not known: the callers are answered `MaterializeRefused` saying so, and the
  aggregate stays frozen while the owner sends the same request again (1 s doubling to 30 s) until an
  answer comes; a `Materialize` meanwhile joins it, and a passivation waits for it (F208).
- **Bounds**: at most `maxAggregates` (new ones are answered `CommandRejected`; creations in flight
  are not counted); every `sweepEvery` the bus drops the aggregates unused for `idleTime` and for
  the context's command timeout (a command persists within its timeout or never, R5, so none can
  write into a dropped aggregate); metrics `reactivecqrs.ephemeral.dropped` and `.materialized`.

---

## 5. Event publication

The delivery module of M2 (D3, D4, D7, D8, D15, D20a–c; design in `docs/design/M2-delivery.md`).
Contract: at least once, in order per aggregate, applied exactly once; failures and silence
are bounded, visible and repairable; the bookkeeping returns to zero when idle.

### 5.1 The outbox: `events_to_publish`

Lifecycle of one event:

1. Inserted by `add_event` in the command transaction, so it is never lost.
2. After commit the owner publishes it with its state (`PublishEvents`).
3. When every subscription has acknowledged or failed it, the bus sends
   `PublishEventsAck(aggregateId, versions, permanentDeleteAt)` to the actor the owner
   published on behalf of: its command bus (`publicationAcks`), which outlives the owner, so
   an owner reaped meanwhile loses nothing (F91).
4. The command bus hands the versions to `EventStoreState.deletePublished`; the PostgreSQL
   store deletes the rows of many acknowledgements in one statement (two arrays through
   `unnest`, up to 5 000 rows), on one background thread shared by every store, at most 20 ms
   late (`OutboxDeletes`, F26). A failed delete is logged and only means a later, harmless
   re-publication. When `permanentDeleteAt` is set it deletes the whole aggregate instead
   (§4.5). A live owner gets the acknowledgement too, to continue re-publishing its outbox.

**Re-delivery** has a single owner, the `OutboxPollerActor` (D8). Every 30 s (the first poll
10 s after start) it reads the aggregates with waiting rows for all types at once (`readOutbox`,
F37), at most 100 000 of them, those waiting longest first, so what it holds does not grow with the
outbox (`maxTracked`, F122). Nor does the read (F300): it takes at most `outboxRowsRead`
rows (1 000 000, a parameter of `PostgresEventStoreState`) from the outbox's old end, by primary key,
and groups those. When there are more aggregates or rows, it reads the newest `maxTracked / 2` from
as many rows at the new end too, so aggregates that wait for a subscriber that stays away cannot hide a
newer lost delivery (F260), and goes on through what waits between the two (F403): from the row it reached at the
poll before, the next `maxRepublishPerPoll / 4` aggregates that are at neither end, each at its oldest row. A poll
re-publishes at least that many beside the retries of those given up, so what the walk passes gets its turn, unless
more is due than a poll re-publishes; then it does at a later round. A round ends at the newest row there was when it
began, and the next begins at the oldest again; so does a restart. Rows of an aggregate the store does not have are
passed by. The poller remembers the re-publications of the last `retryGivenUpEvery` also of aggregates that a poll did
not read, so none is re-published again before its time. The database ends a read that is slow (each of its at most five
statements may run a fifth of `readTimeout`, 5 minutes); a read whose connection was lost and that never ends is
given up after `readTimeout`, logged, and read again (F186). The pure `RedeliveryPolicy`
decides (an aggregate first seen late, re-published once for all its attempts, is given up only as
long after that as the last attempt gets, F268):

| Rows | Re-publication | Then |
|---|---|---|
| written while the process runs (the live publication was the first attempt) | 3 and 6 minutes after it | at 10 minutes "undelivered", logged once; then every 30 minutes again, as the subscriber may be back without a restart (F123) |
| written before the process started | at the first poll, then 3 and 6 minutes later | the same, 10 minutes after the first poll |
| written before a node of the cluster was lost (removed without having left; its bus may have been delivering them), and not tried since (A5) | at the next poll, once, then 3 and 6 minutes later | the same, 10 minutes after that poll; one given up already stays so |
| a newer oldest version (the older rows were delivered) | a fresh set of attempts | |

At most 1 000 aggregates are re-published per poll, the longest waiting first, so a backlog
after an outage does not start every owner at once; while others are due, retries of given-up
aggregates take at most half of them (F141). The poller sends `Republish(type, id)`
to the bus, which passes `RepublishOutbox(id)` to the type's command bus (registered with
`RegisterPublisher`), which passes it to the owner (creating it if needed; re-publications
count as activity for reaping). The owner re-publishes from its oldest outbox version to its
current version, with its current state, so a state-receiving subscriber always gets a
consistent range. A range longer than 1 000 events or 16 MB of stored events goes in parts
(F83, F126; the store cuts a range by the events' stored sizes, `readPart`): the owner sends
the next part of its outbox when the bus acknowledges the previous one, and a subscriber
filling a gap asks for each next part itself; parts before the last carry the current state too.
`GetOutboxStatus` reports the waiting and the given-up aggregates (the 100 waiting longest, and
how many: an answer stays within a message between nodes, F228), and while the outbox cannot be read, why and
since when (`unread`, F383); the log names at most 10 of
them per poll.

### 5.2 `EventsBusActor`

**Start-up (D15).** The host sends `RegisterSubscribers(subscribers)`. The bus watches each,
asks it for its subscriptions (`GetSubscriptionRequests` → `SubscriptionRequests`), and
stashes everything else until all have answered, logging the missing ones on each tick. A
publication is not stashed (F188): the bus keeps its aggregate only (at most 100 000), and once it
starts has their owners re-publish their outboxes (`RepublishOutbox`), 200 a tick, so 40 a second
(F299: each may have to restore its aggregate first); the outbox
poller re-publishes what did not fit. One that answers with a failure is logged and asked again at
the next tick, as one whose answer was lost. The bus does not wait forever (D87): a subscriber that
has not answered within `registrationTimeout` (2 minutes) is left *unanswered* and the bus starts
(an error names it); one that stops before it answered is left unanswered at once (F255). While any
is unanswered, every delivery is incomplete (its outbox rows stay, as for a stopped subscriber) and
its aggregate is kept; when the last one answers or is removed, the kept aggregates are
re-published. A singleton that starts only once the oldest node runs the new release (a
projection added by it, F187) thus no longer keeps the new nodes unready during a rollout. A second `RegisterSubscribers`
before the start adds to the first; one after the start registers its subscribers the same way,
asked every tick until they answer, and they miss what was published before (F162, logged).
Managed projections add and remove their builds' subscriptions (`AddSubscriptions`,
`RemoveSubscriber`, D57).

**Routing.** Every subscription of the event's aggregate type gets it (since M3 there are no
subscription classifiers, AR8: the sequence gate needs every version):

| Subscription request | Message sent | Listener kind (§6.2) |
|---|---|---|
| `SubscribeForEvents` | `IdentifiableEvents(type, id, events, startsAtSquash)` | `EventsListener` |
| `SubscribeForAggregates` | `AggregateWithType(type, id, lastVersion, versions, root, startsAtSquash)` | `AggregateListener` |
| `SubscribeForAggregatesWithEvents` | `AggregateWithTypeAndEvents(type, id, root, events, startsAtSquash)` | `AggregateWithEventsListener` |

`root` is the aggregate state after the delivered batch. `startsAtSquash` is set when an
owner re-publishes from the aggregate's squash point (`PublishEvents(startsAtSquash = true)`)
and the subscription gets that first event: a subscriber that never saw the aggregate starts
there (F98, §6.3).

**Deliveries (D7, D20b).** The bus keeps no cursor. It keeps one delivery per event with the
subscriptions it waits for, one per (subscriber, `DeliveryKind`): a projection with an events
listener and a state listener of one type answers for each kind (F84). A delivery ends when
each has answered `MessageAck` or `MessageFailed` (both carry the kind), when the deadline
passes (10 minutes: "undelivered", no ack, logged and listed by `GetDeliveryStatus`), or when
the subscriber stops (watched). A stopped subscriber keeps its subscriptions, marked stopped:
the deliveries it would take end without an owner ack, so their rows stay in the outbox
until the next start (F87); `DeliveryStatus.stopped` lists it. The stop is logged as an error
only when nothing replaces the subscriber before the next start: one that stops as its node
shuts down (a coordinated shutdown runs, or the node's cluster has ended, as it does a moment
before when the node is downed, F182), or while the registered subscriber that answered with it is
asked again (the instance behind a singleton's proxy or a managed projection's supervisor), is
logged at INFO (F176).
Only a delivery ended by acks and failures acknowledges the owner, grouped per owner and
aggregate; one ended by the deadline or a stop keeps its outbox rows. An event published
again while its delivery waits goes only to the subscribers it waits for. A re-publication
to one subscriber (`PublishEvents(onlyTo = Some(s))`) never acknowledges the owner, so it
cannot delete rows that others still wait for; a full publication of an event whose delivery only
such a re-publication made adopts it, as a new event, so its owner is acknowledged (F264). Events nobody subscribed to are acknowledged
at once. A delivery waiting longer than a minute is logged once (at most 10 lines per tick),
and waiting deliveries are summed up every 5 minutes (F92). The deliveries are kept in first-sent
order with their last sends, also in order, and a count of the held ones (`eventbus/InFlight`), so a tick
visits only what expires or stalls (F212); a delivery that is answered leaves nothing behind (F330).
A managed projection's instances are named after the
projection (`<name>-build-<n>-<k>`), which the status and the logs use (F258); the gauges use the name it was
started under, so a projection keeps one series across its builds (F335). Timers are `Tick` messages to the
bus (F79).

**Subscribers that come and go (M4).** After the start, a projection's supervisor adds the
subscriptions of a build it starts later (`AddSubscriptions`, answered with `SubscriptionsAdded`;
adding twice changes nothing, so it is sent again until answered, F364) and removes those of a build it
retires (`RemoveSubscriber`, or `RemoveOnceAnswered` at a switch, which first lets it answer what it was sent, F406; answered with `SubscriberRemoved`): the deliveries that waited for
a removed subscriber end for it, and one it was the last to answer acknowledges its owner, so no
outbox row waits for a retired build (unlike a subscriber that stops, whose rows stay). An
instance that stopped by itself is removed only once its replacement is subscribed, and with
`keepOutbox = true`: its deliveries end as a stopped subscriber's do, so their rows stay in the
outbox and are published again to the replacement (F110).

**Re-publish requests.** `RequestRepublish(subscriber, type, id, from)` from a subscriber
with a gap or a retry goes to the type's command bus as `RepublishRange(id, from,
subscriber)`; the owner re-publishes `from` to its current version to that subscriber only
(D20c).

**Flow control (F93, F126; `eventbus/FlowControl`).** A subscriber is sent at most
`DeliveryOptions.window` events (10 000) and `windowBytes` (64 MB) of their stored sizes in
messages not yet answered: its mailbox holds them, so the window is the subscriber's, across its
kinds. The owner passes the sizes the store reported (`PublishEvents.sizes`); one not known
counts as 1 KB. Each message sent is recorded by aggregate, first version and kind, and the
answer naming them takes it off. A record older than the deadline is presumed in the mailbox: it
still counts until the subscriber answers a message sent after it, which it can only have reached
past it (one sender's messages keep their order), so a subscriber that answers nothing gets no new
window every deadline (F221). With nothing in flight one message goes whatever its size, a live
publication or a pull of what is held (F298), so lost messages cannot keep the window shut: a stalled
subscriber gets one message per deadline. To a state listener on another node, each message carries its own
copy of the state, whose size counts in the window too (F222): an estimate (`SizeEstimate.likely`), counted no
further than the limit of a message, so the bus never serializes a state on its own thread (F331). A
live publication that does not fit is **held** for that subscriber: its deliveries wait for it as held,
not sent, and its aggregate is behind for it, so every later event of that aggregate is held too and the
subscriber never sees a gap of the bus's making. Once at most half the window is in flight, the bus
**pulls** the aggregates behind, oldest first: it sends `RepublishRange` to their owners for that
subscriber, at most 100 at once and about as many events and bytes as the window has room for, counting
each as a part of the owners' size (its share of the bytes held). What pulls asked for counts as in
flight until it comes, and while aggregates are behind a live publication takes at most half the window,
so the pulls always find the other half and the oldest held move however busy the rest is (F130). A part
that ends before the last held version leaves the rest behind; a pull unanswered within a minute is
asked again; an aggregate last held a deadline ago is dropped (its held deliveries have ended). A
re-publication to one subscriber, a pull or a gap fill, goes whatever the window, in runs of consecutive
versions (F128). A held delivery completes when the subscriber answers the pulled part, so the owner is
acknowledged and its outbox rows go as soon as the slow subscriber has them; the payloads in between
stay in the store, and the bus keeps keys only. `DeliveryStatus.held` and `.behind` show it, and the
summary line names the subscribers behind. The window is one bus's: a subscriber that takes events from
the buses of several nodes (a projection's singleton) can hold one window from each.

**Deliveries by reference (F365).** A state that would not fit a message between nodes (§13.1) is not sent to a
subscriber on another node. The bus sends `DeliveryByReference(type, id, from, to, kind, startsAtSquash,
oldestAt)` instead: which versions there are, not what is in them; it counts 1 KB in the window. The cluster
serializer does the same for a delivery that is over the limit after all: a single large event, or a state the
estimate took for a smaller one. The subscriber (a projection) reads the versions from the store, off its own thread and at most four
aggregates at a time, with the state restored at the version delivered, and only for the last delivery of a batch.
Later deliveries of the aggregate wait for the read; they are no gap. `DeliveryContents` knows how to read a type: each
command bus registers its own on its node, and `Projections` those of `ProjectionsSettings.contexts`, so a node
without the type's command bus reads it too. When the store no longer has the versions (a squash or a delete came
between) the subscriber tells the bus so (`MessageGone`: its window is freed, the publication is not acknowledged,
F379) and asks the owner for them again. A read the database refuses is tried again as any
other work (§6.3, step 4); an aggregate that cannot be restored, or a type this node has no reader of, is a
failed subscription that says so. A delivery that removes its aggregate always goes as it is.

**Failures inside the bus (AR7).** A message the bus fails on (a malformed one) is logged and
dropped. A restart would lose every delivery and the subscriptions.

### 5.3 What subscribers can rely on

- **At least once**, through the outbox, the live publication and the poller's
  re-publications; deliveries can repeat, overlap or arrive after later ones.
- **In order per aggregate on the live path** (one owner per aggregate, Pekko's per-sender
  ordering).
- **Applied exactly once** by `ProjectionActor`, through the sequence gate on the stored
  subscription version (§6.3); a gap is asked from the owner. A `noDBSession` listener runs
  before its version is written, so it sees a batch again if that write fails: at least once.
- **Flow control on the live path** (F93, since M5): a subscriber's mailbox holds at most its
  window; what waits beyond it stays in the store and is pulled for it as it catches up. The
  bus still keeps a delivery (keys only) per event held, until the deadline.
- A delivery that nobody answers ends at the deadline; the poller tries again, then every
  30 minutes.

---

## 6. Projections and listeners

### 6.1 The `ProjectionActor` contract (`ProjectionActor.scala`)

```scala
class MyProjection(val subscriptionsState: SubscriptionsState, store: DocumentStore[Doc])
    extends ProjectionActor(ProjectionActorOptions.DEFAULT) {
  protected val projectionName = "MyProjection"   // in logs and the status
  protected val listeners = List(EventsListener(onEvents), AggregateListener(onAggregate))
  protected def receiveQuery: Receive = { case MyQuery(..) => sender() ! ... }
}
```

The projection is passed to the bus in the host's `RegisterSubscribers` list; it answers the
bus's `GetSubscriptionRequests` with one request per listener (D15). Progress in
`SubscriptionsState` is keyed by **`this.getClass.getName`**, not `projectionName`, so
renaming or moving the class resets an unmanaged projection's progress. A managed projection
(§8.2) is keyed by its build instead, and the version given to `Projections.start`
decides when it is built again.

### 6.2 Listener kinds

| Factory | Callback | Receives | Notes |
|---|---|---|---|
| `EventsListener(f)` | `(AggregateId, Seq[EventInfo[R]]) => DBSession => Unit` | new events of type `R`'s aggregate | `EventInfo(version, event, userId, timestamp)` |
| `AggregateListener(f)` | `(AggregateId, AggregateVersion, created: Boolean, Option[R]) => DBSession => Unit` | latest state; `created` is true when the first new version is 1 (`:694`) | `None` = deleted; cannot see individual events or undo |
| `AggregateWithEventsListener(f)` | `(AggregateId, AggregateVersion, Option[R], Seq[EventInfo[R]]) => DBSession => Unit` | state + new events | |
| `*.noDBSession(f)` | same, without a session | run outside a transaction; the subscription update uses `autoCommit` | for in-memory or side-effect-only listeners |

- Keys are the aggregate root type; **one listener per kind per aggregate type** (`toMap`
  silently keeps the last, `:180-196`). `Any`/`Nothing` types are rejected (`:200-204`).
- The callback's `DBSession` is the transaction that also writes the subscription version,
  and other aggregates' batches with it (§6.3). Pass it to the document store so the read
  model and progress commit atomically.
- Event listeners receive `UndoEvent`s like any other event; undoing is the projection's
  job (the test domain does not, `ShoppingCartsListProjection.scala:59`). Aggregate
  listeners get the corrected state automatically.

### 6.3 Per-message algorithm (same for all three kinds)

Since M2 every delivery goes through one path (`receiveDelivery`, `drain`, `afterBatch`).
Deliveries are queued per **(listener kind, aggregate)**; a queue exists only while it has
work and is removed when idle (F15). Acknowledgements and failures carry the kind (F84).
Draining a queue, with `applied` the subscription's stored version:

1. The waiting deliveries are taken in the order of their first versions. One at or below
   `applied` is acknowledged at once. For the others the `SequenceGate` (D4) decides against
   the running version: **apply from–to** → its new versions join one batch (a partly
   applied delivery adds only its new part, F5); **already applied** (all its versions lie
   in the batch) → it is acknowledged with the batch (F86); **gap** → it and everything after
   it wait. A delivery that starts at the aggregate's squash event (`startsAtSquash`) is no gap
   for a subscription below it: nothing before it exists any more, so the subscription starts
   there (F98).
2. The batch runs `listener(...)` and `newVersion(subscriber, kind, id, applied, to)` in one
   `localTx` (a `noDBSession` listener runs first, then the version is written in
   `autoCommit`). State-receiving listeners get the state of the delivery holding the last
   version, and `created` when the subscription starts with the batch (at version 1, or at a
   squash event). On success every delivery of the batch is acknowledged with all its versions.
   One batch per queue runs at a time; in parallel mode a scheduled drain during a batch is
   left to the batch's end (F89).
   **Groups** (D61, F93): without parallel processing, the queues that get deliveries while
   deliveries keep arriving are drained together: once the deliveries already in the mailbox
   are taken (a `FlushGroup` sent after them), when `maxBatchesPerTransaction` (100) queues
   are due, or before any other message, so a query, a chunk, a reset or a retirement sees
   every delivery taken before it. Their applied versions are read at once, one read per
   listener kind (`lastVersions(..., cache = true)`, which caches them as `lastVersion`
   does), and their batches run in transactions of up to `maxBatchesPerTransaction`. A batch
   stays its queue's batch at work until its group runs. A group that fails runs again one
   batch at a time, so only the failing aggregate retries and fails (step 4); one the database refuses
   for a reason that holds for any work (no connection, say) waits whole instead, and no batch
   of it is tried alone (F303). A `noDBSession`
   listener's batch runs alone: another aggregate's failure must not repeat its side effects.
   A gap check reads its version at once.
3. A gap is asked from the owner: `RequestRepublish(self, type, id, from)` to the bus. An
   unanswered request is repeated after `gapRequestRepeat` (10 s), doubling up to 5 minutes,
   however many deliveries arrive meanwhile (F83); a long gap comes in parts of 1 000 events,
   each next part asked at once. The re-publication arrives as a normal delivery; the waiting
   ones then become already applied (D20c, F45). A gap still open after `gapGiveUpAfter`
   (10 minutes) is recorded as a failure at its first version (F90).
4. A batch that throws is retried with `options.retries` (`Backoff` 1 s doubling to 30 s,
   nine attempts, about two minutes); deliveries arriving meanwhile wait. After the last
   attempt the failure is recorded in `subscription_failures` (first version not applied,
   error, since); only then are the waiting deliveries and every later one of that aggregate
   and kind answered `MessageFailed`, and other aggregates keep flowing (D20a, R1). While the
   failure cannot be stored, nothing is answered and the batch is tried again every 30 s (F85).
   **Refused by the database** (C8, F254). A failure that is the database's (`DatabaseFailure.of`, the
   table below) is not an attempt: the batch is tried again every `options.retries.max` (30 s), with a
   warning at most once a minute. `GetProjectionStatus` shows the aggregate at once
   (`waitingForDatabase`) and what the database says (`databaseFailure`: the kind, the error, since
   when, how many aggregates). A batch that is still refused when it is tried after `databaseGiveUpAfter`
   (1 hour, counted from the first refusal of its own work, F377) is recorded as the aggregate's failure, "the
   database refused it for 1 hour: …" (F301); before,
   a statement that always timed out was tried for good, and nothing said so. While the database takes
   no work at all, that record cannot be stored either, and the batch waits on. A batch whose own
   statement was refused does not keep the others waiting (F303): it goes alone from then on, and after three
   refusals in a row, or one that holds for any work, the rest of that round waits for the next
   one, which starts with those tried longest ago.
5. A store that cannot be read (the version) is retried every 30 s without becoming a
   failure.
6. **History and live events** (F259, F302). When a subscription that has nothing of the aggregate gets
   its history from the owner, the first version that was delivered live is kept (`historyBelow`): the
   versions below it are applied as history (`rebuilding` true, so no pushes), and a re-publication that runs
   past it is cut there, its live part applied next as live. Only a real history is one: the aggregate was
   reset by this instance (a targeted rebuild), or, for an events listener of an unmanaged projection,
   its first missing event was stored more than an hour before the instance started. An event that
   overtook the one before it (two nodes publish), and a failure at the first version that is retried,
   are applied as live.

| `DatabaseFailure` | SQLState | Holds for any work |
|---|---|---|
| `NO_CONNECTION` | class 08, 57P, 53300, or none (the pool gave no connection) | yes |
| `NO_SPACE` | 53100 | yes |
| `READ_ONLY` | 25006 | yes |
| `NO_RESOURCES` | the rest of class 53 | no |
| `TIMEOUT` | 57014 and the rest of class 57 | no |
| `LOCK` | 55P03, 40P01 | no |
| `CONFLICT` | the rest of class 40 | no |

**Failed subscriptions** (D20a). `GetProjectionStatus` → `ProjectionStatus(name, failures,
retrying, waitingForGap, failuresTotal, waitingForDatabase, databaseFailure)`: the oldest 100 failures, errors cut to 500 characters,
and at most 1 000 aggregates per list, so the answer crosses nodes (F228; `DeliveryStatus` lists the
latest 100 undelivered only, the log counting the rest). `RetryFailedSubscription(id)` asks the owner for each failed
version again, repeated like a gap, and clears the failure once a batch reaches that version
(F88); `RetryAllFailedSubscriptions` does it for every failure, 20 per second
(`failureRetryInterval`); `SkipFailedVersion(id)` marks each failed version as applied without
applying it, from the version the subscription has (below the one before the failure when it
failed at a squash start, F113), and asks once for the versions after it; a failure of
"versions from N are missing" marks nothing (they may not exist yet) and asks from N again
(F201). A failure that is being retried is skipped too, unless a batch of it is being applied, when the answer is 0 (F401);
a retried hole of the store that does not fill is recorded as that again, with its end (F402). Failures recorded before a start are loaded when the bus registers the projection (a
load that fails is tried again) and retried the same way (`retryFailuresOnStart`). F201: a
failure whose version the subscription has already applied (its record outlived the batch that
applied it) is cleared when it is retried, and a retried failure keeps its place until its
record is deleted; an owner asked for versions beyond its own answers `NothingToRepublish`,
which closes the gap and clears a failure of versions that never existed. `ServeUnchanged`
keeps the failures.

A listener that overflows its stack fails its batch like any exception (F387); so does an event, a state or a message nested too
deep to be written or read, which fails its command, its restore or itself (F395). Other fatal errors end the node, as Pekko does.

**Failures of the actor itself** (AR7, F80). A message the projection fails on, a query
included, is answered with `Status.Failure` and never rethrown, so the actor keeps its
queues. The parallel pool is shut down when the actor stops.

**Fed by a builder** (M4, D58, D61; the builder itself is described in §8). The projection
takes deliveries from any sender and answers that sender, so a builder that reads the event
store can feed it directly, through the same gate, failure records and status:

- `ApplyChunk(id, items)`: versions of many aggregates, each whole (D96), one `ChunkItem` per
  subscription (kind) and run of versions, with the events and the state after the last
  version; `startsSequence` marks an item that needs nothing before it (a squash event, or a
  whole state, D62). The gate decides each item against the version the chunk left its
  subscription at, and every decided batch runs in **one transaction** with its versions
  (`SubscriptionsState` lets one transaction move a subscription several times). The answer,
  `ChunkApplied(id, gaps, handedOver)`, lists the subscriptions with missing versions (the rest
  of that aggregate in the chunk waits). A subscription with deliveries at work takes its items
  in its queue; a chunk that fails is handed to the queues whole, which apply, retry and record
  failures one aggregate at a time (D20a); each handed-over item is answered to the builder
  with `MessageAck` or `MessageFailed`. Items of a failed subscription are left out until a
  retry.
- `BuildFromStore(builder)`: while the projection is built (D57), deliveries from the bus are
  acknowledged without being applied, as the builder reads their events from the store, and
  missing versions are asked from the builder instead of the owner. A delivery that removes its
  aggregate (a permanent delete event, or no state for a state listener) is applied through the
  gate even then: a permanent delete takes the events out of the store once every subscriber
  has it, so no builder could give it later (F111). `GoLive` ends that, retries the failures
  recorded meanwhile, and is answered with `ProjectionLive`.
- **Purge** (R17, §4.7): `PurgeCheck(space)` is answered `PurgeCheckAnswer`, refusing when the
  class does not implement `clearForRebuild` (the method's declaring class is `ProjectionActor`).
  `PurgedAggregates(space, ids)` resets their versions, answers their waiting deliveries and drops
  their queues and failures, and keeps the ids (a sorted array of longs) for `purgedDropWindow`:
  meanwhile a delivery of one is acknowledged without being applied, as it may have been on its way
  (in a mailbox, or from another node's bus) when the rows went; a targeted rebuild takes the
  aggregates it resets out of it. `PurgeSpace(space)` runs `clearForRebuild(OneSpace(space))` in
  one transaction and answers `SpacePurged`, or `Status.Failure`.

**Managed by a supervisor** (M4, §8.2). `BindSubscriber(subscriber)` gives the instance its
build's subscriber identity (otherwise its class name); `ConnectedTo(bus)` tells it the bus that
delivers to it (it then retries the failures recorded before, as at a start). `rebuilding` is
true from `BuildFromStore` until `Activate`, when the built instance starts to serve and
`onActivated()` runs, and whenever a listener applies what a builder gives a live instance (a
targeted rebuild's chunks and handed-over items, F114): a listener with side effects checks it,
as the events it is given then are history. `Retire(successor)` ends a retired build's instance: `onRetired(successor)` runs (a
`SubscribableProjectionActor` handed its push subscriptions over by then, §6.6), parked queries are answered with
`None`, and it stops.

### 6.4 Options (`ProjectionActorOptions`)

| Option | Default | Effect |
|---|---|---|
| `groupUpdatesDelayMillis` | 0 | when > 0, live deliveries whose first version is ≥ `minimumDelayVersion` wait that long before their queue is drained, so they are applied together; a delivery that must not wait drains the queue at once |
| `minimumDelayVersion` | 1 | lower bound for that grouping |
| `eventsToProcessImmediately` | ∅ | event classes whose deliveries never wait (event-carrying listeners only) |
| `parallelUpdateProcessing` | 0 | when > 1, batches run on a fixed pool of that many threads, one batch per queue at a time, so each aggregate keeps its order. Listeners must be thread-safe; the connection pool must have at least that many connections |
| `eventsLogger` | None | verbose per-delivery debug logging |
| `retries` | `Backoff(1 s, 30 s, 9 attempts)` | the retries of a failing batch before the failure is recorded (D20a) |
| `retryFailuresOnStart` | true | retry the recorded failures at start, 20 per second |
| `gapRequestRepeat` | 10 s | how long a request for missing versions waits before it is sent again, doubling up to 5 minutes |
| `gapGiveUpAfter` | 10 minutes | how long missing versions are asked for before the gap is recorded as a failure |
| `failureRetryInterval` | 50 ms | the pace of retrying many failures (at start, `RetryAllFailedSubscriptions`) |
| `maxBatchesPerTransaction` | 100 | how many aggregates' batches one listener transaction applies when deliveries keep arriving (D61); 1 applies each alone |
| `purgedDropWindow` | 30 minutes | how long, after a purge's last batch, deliveries of the aggregates it removed are acknowledged without being applied (R17) |
| `databaseGiveUpAfter` | 1 hour | how long an aggregate's deliveries that the database refuses for a reason of its own are tried again before that is recorded as its failure (F301) |

### 6.5 Delayed queries (read-your-writes for queries)

`delayIfNotAvailable[Async|AsyncCustom](respondTo, search, maxMillis)` answers when `search`
succeeds, otherwise parks the query and re-runs it after applied updates (once per burst,
F28); at its deadline it answers a last search's result (the custom variant its `T`). An async
search under way when an update is applied (counted, `updatesApplied`) runs again when it
answers, rather than being parked (F163). A search that throws is answered with the
failure (F80). This lets a caller query a document right after a command, before the
projection has caught up.

### 6.6 `SubscribableProjectionActor`

Adds push subscriptions for clients: `handleSubscribe[DATA, UPDATE](id, listener, filter)`
and `sendUpdate[DATA](u)` deliver `SubscriptionUpdated(id, update)`. Subscriptions expire
after 10 minutes without `RenewSubscription`; an optional `updatesCacheTTL` replays recent
updates to new subscribers. Subscriptions live in the instance's memory: a replaced build hands
them to its successor (below), but an instance that stops (a singleton that moves) loses them, and a
renewal of a subscription the projection does not know is answered with
`ProjectionSubscriptionsCancelled(List(id))`, so the listener subscribes again (F133). Subscriptions are kept per
type in insertion-ordered sets, the listeners watched (one that stops loses its subscriptions), at most 100 000 of
them and 10 000 cached updates (F216). Listeners may call `sendUpdate` from pool threads (parallel mode):
the update reaches the subscriptions through a message to the actor, sent once the listener's
transaction has committed (`ProjectionActor.afterCommit`, kept per thread for the attempt at
work): an attempt that rolls back pushes nothing (F161). Pushes are at most once; the store is
the truth. Each subscription's filter runs on its own, and an id used again replaces its
subscription, telling the listener it replaced. The one-minute tick that expires subscriptions
also trims the cache, and stops with the projection (F95).

**At a switch (F406)** the replaced build and the new one run side by side for a moment, usually milliseconds. The supervisor
sends the new one `Replaces(old, within)` before `Activate`, and the old one `ReplacedBy(new)`: it sends
`SubscriptionsHandedOver`, with the filters, which must not use its stores, and goes on pushing. Only once it answered `HandedOver` do the buses get `RemoveOnceAnswered`:
the old one is sent no new event, and is removed when it answered all that was sent to it or held for it (F93). So an event
either reaches the old build, which pushes it, or comes to the new one after the subscriptions did. The new one pushes at once to the
subscriptions made with it, and holds its updates for those handed over until the old one has pushed all it had (`PushedAll`, sent as it retires): updates may come twice, the newest last. It holds them for at most `handoverWithin` (30 seconds)
and 10 000 of them (`MaxHeldUpdates`). Then, or when the old one stops before it is done, it closes the old one's `PushGate` (F407): each push of an
instance goes through its gate, and both run in one JVM, so the old one pushes nothing from that moment, even held up in a listener. It pushes what it held, and sends
those subscribers `ProjectionSubscriptionsCancelled`, as the old one may have had updates that nobody pushes now: they subscribe again and reload. Renewals and
cancels that come before the subscriptions wait for them and are answered then (F408); the subscriptions handed over count to `MaxSubscriptions`, those renewed last first (F409). The supervisor tells an old build's successor so too (`HandoverEnds`), and takes one that did
not finish by then off the buses at once (`RemoveSubscriber`, repeated until each answered). Outside a switch this costs a check whether one is under way.

### 6.7 `AggregateListenerActor`

A `ProjectionActor` with an empty query handler (`AggregateListenerActor.scala:3-13`), for
side-effect listeners such as integrations or notifications. It uses the same subscription,
ack and dedup machinery.

---

### 6.8 Document store (`PostgresDocumentStore.scala`)

Read models are stored as JSONB documents in `projection_<name>` tables (`space_id`, `id`,
`version`, `document`), with optional indexes on JSON paths created at start-up. The table and
its column migrations are made in one transaction (F43). A name whose table name, or the name of
one of its indexes, would pass PostgreSQL's 63 characters (which it would cut silently) is
refused at once (F118); a managed projection's tables carry their build's suffix (§8.2).

- **Paths and limits.** Every JSON path (conditions, sorts, parts, index definitions) is written by
  `JsonPath.literal` as a text-array literal, each element quoted as PostgreSQL quotes it, so a name
  cannot end the literal or split in two (F210); paths stay literals, not parameters, so the
  expression indexes match. A query without a limit reads at most `maxRows` + 1 rows (100 000 by
  default) and fails with `TooManyDocumentsException` beyond (F211); `DocumentStoreQuery.Unbounded`
  and `findAll()` have no bound. `MemoryDocumentStore` filters, sorts, pages and limits the same way
  (F273), texts by code point.

- **Optimistic updates.** `updateDocument` and `updateExistingDocument` read the document
  (from the cache or the table), apply `modify` and write the next version
  (`UPDATE … WHERE version = ?`). When another writer changed it first, they evict the cached
  copy and start again from fresh data, at most 10 times, then throw
  (`updateWithRetries`, fixed F21). So `modify` must be pure: it can run more than once.
- **Cache after commit.** Inside an `AfterCommit.localTx` (what `PostgresSubscriptionsState`
  uses for every listener transaction) cache entries are removed at once and stored only
  after the commit, so a rollback never leaves the cache ahead of the table (fixed F16).
  In any other session cache updates apply immediately. The open transactions sit in a concurrent map by session
  identity, so transactions share no lock (F219).
- Writes need the listener's session: without one, the store opens a read-only session.

## 7. `SubscriptionsState` in depth (`SubscriptionsState.scala`)

**Stored data** (`:142-165`). Table `subscriptions(id, subscriber_type_id, subscription_type, aggregate_id, aggregate_version)`,
unique on `(subscriber_type_id, subscription_type, aggregate_id)`, plus an index on
`aggregate_id`. `subscriber_type_id = types_names id of the projection class name`;
`subscription_type`: 1 = AGGREGATES, 2 = EVENTS, 3 = AGGREGATES_WITH_EVENTS (`:15-33`).
One projection can therefore keep three independent cursors per aggregate. A new table is made with room for updates in each
page and an early autovacuum (S1); an older one gets the same by the statements in [SCALING §4](SCALING.md).

**API.** `lastVersion(subscriber, subscriptionType, id)` and
`newVersion(subscriber, subscriptionType, id, expectedLast, newVersion)(session)`, which is a
**compare-and-set**: a mismatch throws `OptimisticLockingFailed` and rolls back the
listener transaction. An unknown subscription is at version zero.
`lastVersions(subscriber, subscriptionType, ids, cache)` reads many aggregates' versions in
one query for those not cached: a group of live deliveries caches them (`cache = true`, with
every subscriber's versions of each aggregate, as `lastVersion` does); a builder's chunks and
pages leave the cache alone, so a build does not push out what live delivery needs. A read
that fills the cache is not cached when a commit changed the aggregate's versions while it ran:
it may have missed that change (F115).

**One mode** (since M4, F3): the database is the source of truth. `newVersion` INSERTs when
`last == 0`, otherwise `UPDATE … WHERE aggregate_version = last` with a rowcount check, in the
listener's transaction, so the version and the listener's writes commit together; the cache
advances only after the commit (`AfterCommit`, F18). The 0.12 in-memory mode and its `dump()`
are gone (D61). One transaction may move a subscription several times (a batch of many
aggregates, D61): each move is checked against the version the transaction
gave it before (`AfterCommit.local`, values that live as long as the transaction), then the
committed cache.

**Caches and concurrency.** `perAggregate` caches one map per touched aggregate. Cache misses
load from the DB outside the main monitor, with 64 striped single-flight locks. The cache is
an LRU of at most `maxCachedAggregates` (10 000) aggregates (F29); the database stays the
source of truth, and a failed compare-and-set in the database evicts the aggregate's entry,
so the next attempt starts from the stored version (F77).

**Clearing.** `clearSubscriptionsInfo(subscriber)` deletes that subscriber's version rows and
failures and removes its cached versions (F6). `clearVersions(subscriber, after, limit)` deletes the
versions a page at a time, each page starting where the last one ended in the unique index, and is what
a replaced build's drop uses (§8.2, B5). `MemorySubscriptionsState` is a test double
with the same contract (F14).

**Failures (D20a).** Table `subscription_failures(subscriber_type_id, subscription_type,
aggregate_id, aggregate_type_id, failed_version, error, failed_since)`, primary key on the
first three, index on `aggregate_id`: one row per subscription that gave up on an aggregate,
replaced by a later failure of the same subscription. `recordFailure`, `failures(subscriber)`
and `clearFailure(...)(session)`; a permanent delete waits while the aggregate has a row
here (§4.5).

**Related.** `components_versions`, the 0.12 rebuild's record of the versions it built, is only
read, to adopt the projections 0.12 built (§8.2).

---

## 8. Replay / projection rebuild

M4 replaced the 0.12 replayer with managed projections (§8.2): each runs under a
supervisor that builds new versions from the event store with a builder that feeds one
projection directly (§8.1), while the active version serves, and switches in one update
(design: `docs/design/M4-rebuild.md`). One aggregate, type or organization is rebuilt in place.

### 8.1 The builder (`rebuild/ProjectionBuilder.scala`, M4)

`ProjectionBuilder(target, subscriberName, plan, eventStore, subscriptionsState, sources,
positions, reportTo, settings)` builds the projection `target` (D58: no bus, no other
subscriber). `BuildPlan` lists its subscriptions (the projection answers `GetListeners`);
`ReplaySource.of(contexts, eventStore)` gives each aggregate type's restorer and event
handlers. It runs on the build dispatcher (§4.4) and reads synchronously on its own thread.

1. **Bulk pass (D96).** The plan's types go one at a time, in the order of the projection's listeners (the order
   a projection may rely on, as 0.12's replayer had it; the order of aggregates it may never rely on, live or in a
   build). For a type, `aggregatesOf(Seq(type), after, pageSize, scope)` pages through its aggregates' own rows by
   id (`aggregates (type_id, id) WHERE id = base_id`, in an organization with its space). Each aggregate is read
   whole, for each listener kind from its first version (or its squash event, F98): `readPart` by version
   through `events (aggregate_id, version)`, in parts of at most `chunkEvents` events and `chunkBytes`, its own
   events only (a duplicate's, not its base's), undone events and undo events included (D60); a state listener
   gets its final state instead (`ReplaySource.stateAt`: snapshot plus tail, D30, D62), and so does an events
   listener with states, after the last part. A state costs one read of the store beside the snapshot's
   (B2: `restoreAt`, §4.3). D97: an aggregate whose versions fit one part, when its listeners take
   events and a state, is read once (`ReplaySource.reading`: `AggregateRestorer.restoreReading` folds
   the history `EventStoreState.readHistory` gives, with each event's undo mark at the listed version
   and its size, handing the aggregate's own events on); a longer one gets its state first (snapshot
   plus tail, at the listed version) and its parts after, a part a step, from `work` (`AggregateRead`,
   `Reading`), before the page's chunks go, so the build holds a part of an aggregate, never its
   history; an aggregate whose state cannot be restored is read whole, as before. `restoreThreads` (4)
   threads of the builder's own read aggregates, each with its connection and each taking the next one
   as it is free, so a long history holds up its own thread only (B3), at most eight aggregates a reader ahead of the
   one the builder waits for; the items are made on the builder's thread, in the aggregates' order. The builder waits
   `restoreTimeout` (2 minutes) for an aggregate, then gives the page up, interrupts its reads and reads it again,
   waiting twice as long each time in a row, up to 64 times (F404): a dead connection holds up nothing for long, and an
   aggregate that only takes long is read in the end. A driver need not heed the interrupt; its read then keeps one of
   the pool's threads until it ends, so set `socketTimeout` too; when such reads hold every thread, the log and the status name
   them, not the aggregate that waits for a thread (F410). A page is at most `pageSize` aggregates and about
   `pageBytes` (64 MB), which reads under way at once can exceed; a page its bytes cut short is not the type's last. A
   chunk is at most `chunkEvents` (1 000) events and `chunkBytes` (16 MB), at least one event each
   (F126), and ends before an item that would not fit (F140). In both, events count with their stored
   sizes and a state with about its own (`SizeEstimate.likely`, B1), so large states no longer make a
   chunk many times its limit; an item larger than a chunk goes alone, and the log says so. Chunks go
   two in flight, so the next page is read while the projection applies a chunk in one transaction (D61,
   §6.3). The projection acknowledges the bus's deliveries without applying them meanwhile
   (`BuildFromStore`). Until D96 the pass followed commit order across types (D59), with a cache of
   replay states and, from M6, event keys (F124, D95) to find a type's events; reading by aggregate
   needs neither.
2. **GoLive.** Once the pass is read and every chunk is answered, the builder sends `GoLive`;
   from the projection's `ProjectionLive` on, it applies the bus's deliveries.
3. **Reconciliation.** `aggregatesOf` pages through every aggregate of the plan's types, and
   `SubscriptionsState.lastVersions` reads the projection's versions of a page at once; an
   aggregate behind gets its missing versions, read by version in parts of a chunk (a range from
   below the squash point starting at the squash event, F98; a part left empty by a squash since
   the aggregate was listed goes on from the new squash point, F139), each part with the state at
   the range's end, restored once (F140).
   This covers the events committed after the bulk pass read their aggregate. Then the builder
   sends `BuildCaughtUp` to `reportTo`.

**Missing versions.** A part ends before a version the store does not hold (the read goes on from it, and versions
the store has lost fail the subscription there, CR-6, D92); the projection reports a gap it finds anyway
(`ChunkApplied.gaps`, or `RequestRepublish` from a queue while it is built), and the builder reads it
again by version, ahead of everything else. The reconciliation and the gaps queue what is missing per
aggregate and read it when nothing else is ready to send, a chunk's worth of aggregates at a time, so
memory holds a few chunks, not every missing event of a page (F223).

**Resume (D61).** After each applied chunk of the bulk pass, its position (the type's index in the plan,
`type_index`, and the last aggregate it holds whole; one cut in parts is read again) is saved through
`BuildPositions`; once the pass ends, that it ended. A builder started again continues from there (or goes straight to GoLive and the
reconciliation), and repeats at most the chunks that were in flight, which the projection's
stored versions make harmless.

**Failures.** A store that cannot be read is tried again after `retryAfter` (5 s); a chunk the
projection could not take is sent again. A row that cannot be read, or an aggregate whose state
cannot be restored, fails its subscription at that version (D20a, visible in the projection's
status) and the build goes on (F82); the events before it are delivered. A transient error (F117) is read again later.

**Status (D98).** `BuildStatus` says how far the pass at work is and whether it moves. `aggregatesRead` of
`aggregatesTotal`: the aggregates of the plan's types its pages have read, of those `EventStoreState.aggregatesCount`
counted in the builder's scope when a status was first made in the pass (through `aggregates (type_id, id)` of the own
rows, as a page is listed; a store that cannot count is asked again at the next status, and the build goes on). A bulk pass
that continued counts those before its position as read; the reconciliation counts anew. `lastProgressAt`: the last chunk
the projection applied or page the builder read. `retrying`, `retryingSince`: the store could not be read, or the
projection could not take a chunk, and the builder tries again after `retryAfter`; empty once it moved. Without a builder,
the supervisor's `Waiting` status carries them when the builder or the build's instance stopped and starts again after
`restartAfter`, with what the stopped child failed with; `retryingKind` is the `DatabaseFailure` (§6.3) when it is the
database's. What a build waits for otherwise is in `GetBuilds` (§8.2). How long each phase took is measured
(`reactivecqrs.build.phase`, §14).

### 8.2 Managed projections: the registry and the supervisor (`rebuild/Projections.scala`, M4)

**Wiring.** The host creates one `Projections(actorSystem, ProjectionsSettings(eventStore,
subscriptionsState, registry, contexts, builder, buildsAtOnce = 2, restartAfter = 10 s, holdBuilds = None, dropOrphans =
true, dropRetryAfter = 10 minutes, repairsAtOnce = 2, handoverWithin = 30 s))` and starts each managed projection with
`projections.start[P](name, version, actorName) { build => new P(...) }`. The result is the
projection's **supervisor**, whose `ActorRef` the host uses where it used the projection's:
queries, the REST layer, `RegisterSubscribers`. `create` makes an instance of the projection for
one build; it names the build's tables with `build.documentStore(table)` (the table name of a
document store), `build.table(name)` and `build.sequence(name)` (the projection's own state).
`contexts` are the aggregate contexts whose states projections receive. A projection that must
never be rebuilt from history (a listener with side effects) is not started this way: created
as before, it behaves as before, and no build delivers to it (D58).

**The registry** (`ProjectionRegistry`, `PostgresProjectionRegistry`, D70): `projections` holds
per projection name the active build and the build in progress; `projection_builds` holds each
build's number, version, table suffix (`_v<version>`, then `_v<version>_b<build>` for a later
build of the same version), subscriber identity (`projection:<name><suffix>`, independent of
the class), the context versions (D63), the types it receives and of which its position
(D61), how long its builder worked and how many records were skipped in it (`types`, `worked_ms`, `skipped`);
`projection_build_objects` holds every table and sequence a build named; `projection_history` keeps one row per build that
switched in, also after it is dropped: from which version, how many aggregates it read, how long it worked,
its tables' size, when it began and ended (O4). The switch is
one update of the projection's row. Build 0 is a projection 0.12 built, adopted as it is (no
suffix, its class name as subscriber, D81): at the version `components_versions` recorded (the
0.12 rebuild's bookkeeping), or at the code's version when only its subscription rows exist.

**The supervisor** (on the projection dispatcher, §4.4) reads the registry at start and runs one
instance (a child) per build it needs: the active build, and the build in progress. A build
starts when the code's version differs from the active build's, when the version of a context
whose states the projection receives differs from the one the active build recorded (D63), or
on `RebuildProjection`; a build of a version the code no longer has is abandoned and dropped. When the active build
served unchanged meanwhile (`ServeStale`), it then catches up (F202): first it clears the aggregates it has
subscription rows of that the store no longer has (deleted for good meanwhile, F311: a permanent delete leaves the
rows that are behind the last version), then a reconciliation-only builder gives it what it lacks. The catch-up is
owed from before the abandon is committed, as the line `catch-up` of the projection's pending targets (F363), and
purges are refused until it ends (F313).
A projection that cannot clear them (no `clearForRebuild`) reconciles what is left and then needs to be built again (F405):
it says so (`ReplacementRequired`) unless a build is in progress, keeps its line, so purges stay refused, and takes no
turn from others. The switch of a new build ends it; a start tries the clearing again.
It binds each instance to its build (`BindSubscriber`), subscribes the instances that take
deliveries (`ConnectedTo`, answering the bus's `GetSubscriptionRequests`, or `AddSubscriptions`
once the bus runs), puts the build in progress into `BuildFromStore`, and runs its
`ProjectionBuilder` when one of the runtime's build slots is free (`buildsAtOnce`, 2; among the waiting ones the highest
`priority` of `start` first, then the order they asked, D99) and no `BuildHold` holds full
builds (D89: the slots grant none until its check, run on the build dispatcher every `checkEvery` while a build
waits, answers None, such as the store's `buildReadiness`; the held supervisors keep the reason for `Builds` and
`BuildStatus`). Rebuilds of a type or an organization in place and catch-ups wait for slots of their own
(`repairsAtOnce`, 2, B4), an organization before a catch-up before a type; they are not held, and the rebuild of one
aggregate waits for nothing. Every
other message goes to the instance that **serves**: the active build, or a new projection's
first build, which serves while it is built. While a new version builds, the active build keeps
applying live events with the current code (`ServeLive`, so parked queries keep working) or
serves its tables unchanged (`ServeStale`). Its instance's `ProjectionBuild` is not `current`
(its version is older than the code's): its document stores keep the indexes their tables have
(`OutdatedTables`), as the code's may not fit the older documents, a unique one above all (F189). For a build begun at run time (`RebuildProjection`)
the active instance, subscribed already, leaves the buses once the new build joined them, and
answers the deliveries still on their way unapplied (`ServeUnchanged`, F153).

**The switch.** When the builder reports `BuildCaughtUp` and the build has no failed
subscription (else it is checked again every 30 s; `ToBuildInProgress` reaches its instance for
a retry or a skip), the registry switches, the new instance gets `Activate` (`rebuilding` ends,
`onActivated()` runs), and the old instance hands its push subscriptions to the new one, leaves the bus once it
answered what it was sent (`RemoveOnceAnswered`, F406, §6.6: no delivery
waits for it any more, so no outbox row does), is retired (`Retire`: its parked queries are answered with `None`) and stops; then its tables,
subscription versions and failures are dropped (F94).

**What replaced builds leave** (B5, F217, `rebuild/Retirement`). The supervisor passes every query of its projection on,
so it never drops anything itself: a child on the build dispatcher does, one drop at a time in the order asked. The
subscription versions go first, 10 000 a transaction (`clearVersions`), then the failures and the records of failed
restores, then the tables with the registry's rows, in one transaction with a lock timeout. The registry refuses, by the build's number,
to drop one that serves or is being built. A drop that fails (a view that depends on the table, a session
that holds a lock on it) is reported and done again every `dropRetryAfter` (10 minutes); one a stop interrupts is done at the
next start. The same child drops the tables named after the projection's stores that no build records (F353), where
something proves they were its own.

**What a projection is doing** (O1). `GetBuilds` → `Builds(name, active, building, caughtUp, heldBy, waitsFor, waitsSince,
activeWork, notDropped)`. `waitsFor` names what a build in progress waits for; it is `None` while its builder works, and
while something fails and is tried again, which the build's `BuildStatus` says (`retrying`):

| `BuildWait` | The build |
|---|---|
| `Turn` | waits for one of the `buildsAtOnce` turns |
| `Hold(why)` | is held by `holdBuilds` |
| `BusConfirmation(nodes)` | waits for the event buses of these nodes to confirm its subscriptions |
| `MissingContext(types)` | cannot be built: `Projections` was given no context of these types |
| `FailedRecords(failed, retrying, database)` | caught up, and switches in once its failed records are retried or skipped |
| `TargetedRebuilds(count, failure)` | caught up, and first does the targeted rebuilds asked for meanwhile; `failure`: why the last one failed |
| `ChangedRegistry` | cannot switch in: the registry has another build in progress now |

`activeWork` is what the serving build does beside live events: `CatchingUp` or `RebuildingPart(target, waiting, …)`,
each with what it last failed on and whether it waits for a turn, or `ReplacementRequired(reason)`, when it has to be built
again. `notDropped` lists the builds and tables that could not be
dropped, with their size and why. `GetProblems` (§16) turns all of it into an operator's list.

**What an update will build** (O4, `rebuild/UpdatePlan`). `UpdatePlan.read(code, contexts, recorded)`, with a `ProjectionCode(name,
version, legacySubscriber)` for each managed projection (and in `recorded` the versions 0.12 left, for a host that
completes them before the first start; else they are read from `components_versions`), answers which of them the next start builds and why, without
starting anything and without writing: `BuildReason.First`, `OtherVersion(from)`, `ChangedContexts(types, certain)` or
`Unfinished(build)`; with how many aggregates each has to read, its tables' size now, and its last build from
`projection_history`, whose time per aggregate gives an estimate. The supervisors decide with the same functions. It reads a 0.12
database, and one of an earlier 1.0, too; `certain` is false where the build recorded no types.

**Failures.** A builder that stops before it caught up is started again after `restartAfter`
(10 s) and continues from the saved position; a store that fails for a moment (a lost
connection, a restart) is read again, and only what cannot be read at all fails a subscription
(F117). An instance that stops by itself is replaced after `restartAfter` (F110): the build
in progress alone, while the active build serves on (D57); the active one with every other
instance, the supervisor starting again. The bus keeps the stopped instances as stopped
subscribers until their replacements are subscribed, so what they did not take stays in the
outbox and is published again to the replacements; then they leave it without acknowledging.
Each child has a name of its own, and a supervisor holds or awaits one build slot at most. The
supervisor itself never restarts (AR7): a message it fails on (the registry
or the store unavailable) is logged and answered with `Status.Failure`, as a restart would
stop its instances and lose what it holds. A switch that
fails in the registry is tried again after `restartAfter`; a context check or a targeted rebuild
the registry could not record waits for the next start. A supervisor drops at its start every build
of its projection that is neither active nor in progress, so a stop between a switch and the
drop leaves nothing behind (F116). `Projections.retire(name)` drops every build the registry has
of a projection removed from the code; while a member of the cluster runs an older app-version,
which may still serve it, it waits, and drops them once every member runs this version or a later
one (F132).

**Targeted rebuild** (D63, R14). `RebuildAggregates(target)` rebuilds in place, on the active
build, what the projection derived from one aggregate (`OneAggregate`), one of its aggregate types
(`OneType`) or one organization (`OneSpace`, by `aggregates.space_id`). It is never refused for work
in progress (F192): the supervisor keeps a queue of jobs, one at a time, each for the active build
or for the build in progress, recorded in the registry (`pending_target`, one line per job: a stop
loses none, and those of a build no longer in progress are dropped at the start). A request makes a
job for the active build, and one for the build in progress, which runs once that build caught up
and holds its switch until done: its bulk pass reads by event id and may have read the target's
rows before they were rewritten in place. The requester is answered when the job of the build
that serves is done. Under `ServeStale`, while another build is in progress, the active build only clears the
target (it is told `ServeUnchanged` first): the code may not fit its documents. In a first build the instance that
serves is the one being built, and takes events on (F281); the job runs at once and again once the build caught up, as
the builder may have read the target before it changed (F367). No job of the active build runs beside its catch-up.
Jobs that a stop interrupted are read from the registry until it answers, and nothing is saved before (F370). A job sends its instance `ResetForRebuild`.
The projection lists the target's aggregates then, once it applied every delivery taken before, so one
made meanwhile is either listed or delivered after the reset (F112); in one transaction its
`clearForRebuild(target)` removes what it derived (a document, a space's documents) and its versions and
failures of those aggregates are reset (`SubscriptionsState.resetVersions`); the deliveries waiting for
them are acknowledged, as the builder gives their events again. A builder scoped to the target
(`AggregateScope.Only` or `InSpace`; no `BuildFromStore`, no `GoLive`, as the instance stays live) then
delivers their events, a type at a time, and reconciles them; live events of those aggregates meanwhile
find a gap and are asked from their owners, and the gate drops what comes twice. The answer is
`AggregatesRebuilt(target, count)`. A projection that does not implement `clearForRebuild` refuses
(`RebuildRefused`), and an organization is not rebuilt while aggregates of the projection's types have
no space yet.

A reset that fails has changed nothing (F283): the target keeps what it had, which for an erasure is the erased values.
The build in progress tries its reset again every `restartAfter` until it succeeds, and does not switch in before; the active
build does so while the database is what failed. On another failure the requester gets `RebuildRefused` with the
reason, and asks again; a job a stop interrupted has no one to tell, so it is tried again (F371). After each failure one of the jobs
that wait goes first, and `RebuildProjection` is accepted (F390). When a new build switches in, what was left for the
one it replaces is dropped, as the new one has it, except what a requester still waits for: that is done again in the
new build (F389).

**Purge** (R17, §4.7). The supervisor answers `PurgeCheck` with a refusal while a build or a
targeted rebuild runs, so no build reads the organization while it goes, and passes `PurgedAggregates`
and `PurgeSpace` to the active build.

**Spaces of legacy aggregates** (F49, D38). Rows of `aggregates` from before the `space_id`
column have `-1`. `PostgresEventStoreState.backfillSpaces(spaceOf)` gives them the space of their
first event (the squash event of a squashed one), or, when that event does not know it, the one
the host's `spaceOf` gives; it runs online, in batches of 1 000 aggregates, one transaction each
(D69), and reports the aggregates it could not place. A targeted rebuild of an organization needs
it first.

---

## 9. Sagas (brief)

A saga is a `SagaDefinition` (`SagaDefinition.scala`, AR5, D86): its `name`, `handleOrder(step)`,
`handleRevert(step)` and optionally `spaceOf` and `persistRetries`, as data and functions, with what
its steps need taken in its constructor; the library's `SagaRunner` (`SagaRunner.scala`) runs one
definition, started with `SagaRunner.props` or, once in a cluster, `SagaRunner.start` (a singleton
named after the definition). `SagaActor`, the actor a saga extended before 1.0, is deprecated and
runs on the same state machine (`SagaRunning`), being its own definition. A process manager:
`SagaOrder` → `handleOrder(step)` returns `SagaContinues | SagaSucceded | SagaFailed` (failure switches to the `REVERTING`
phase and calls `handleRevert`). Progress is stored in `sagas` (`PostgresSagaState.scala`)
and reloaded at start. Each step passes `SagaStep(sagaId, step)` as the idempotency key of
the commands it sends, so a resumed saga doesn't repeat a command
(`MultipleCartCreatorSaga.scala`). A stored order that no longer reads is logged and left out at the load, and
the others resume (F151). Since M6 a saga can say which organization an order belongs to
(`spaceOf(order)`, none by default); it is stored in `sagas.space_id` when the saga starts, and a
purge of that organization deletes the saga (§4.7).

Since 1.0 (fixed F35, F17, F36, F34) every step result and every write of saga progress
comes back to the runner as a message, so all decisions run on the runner's thread;
`handleOrder` and `handleRevert` are called there too and must only start the work and
return a Future. A definition is not an actor, so its code cannot touch the runner's state.

A step (or revert step) whose future fails runs again with the same `SagaStep` key (`stepRetries`, 1 s doubling to
30 s, five attempts) before the saga reverts (F205), so a command that timed out but was applied answers with its
stored response and the saga goes on; a step throws `SagaStepNotDone` for an answer that may change, and returns
`SagaFailed` only for a refusal. A caller hears an outcome only once it is stored: the move to `REVERTING` or the
finish (F206). A failed write is retried with back-off (`persistRetries`, a `Backoff` from 100 ms, doubling up to 30 s,
10 attempts); a progress write is then tried again at the longest delay for as long as the runner runs (an error
log, `reactivecqrs.saga.write.failed`), never dropped; only a new saga whose first
write fails every attempt is refused (`SagaFailureResponse`, as is an order that gets no saga id, F75). Creates are
`ON CONFLICT DO NOTHING`, so an attempt that committed without an answer counts as stored. Every progress write and
finish names the phase and step it moves from (a compare-and-set); a write that finds the saga elsewhere stops that
copy (F232). A new saga counts as running from before its create is written, and a load (retried without limit)
skips the sagas the runner runs, so `LoadPendingSagas` never starts one twice (F75, F232). The runner catches what a
message's handling throws, and after a restart takes orders without loading again (its sagas still answer it). A stored
order or phase that no longer reads is logged and left out (F151, F252). The table has a unique index on
`(name, saga_id)`, built `CONCURRENTLY`. Saga ids come from pools fetched ahead (F23); an order that arrives while none
is at hand waits for the pool, and is refused if the pool does not come. The saga state's JDBC calls run on the
blocking dispatcher (F27).

An order extending `IdempotentSagaOrder` carries an `orderKey` (at most 256 characters), stored in `sagas.order_key`
under a unique partial index on `(name, order_key)` (F207). A second order with the key joins the saga under way (its
caller gets the first caller's answer) or, once it is done, gets the stored answer: a keyed saga's row stays in phase
`finished` with its answer for `answersKeptFor` (30 days); the runner removes older ones daily. A join that reads the
key before the saga stored its answer reads again with `persistRetries`' delays.

In a cluster the runner is a singleton (D46). It stores its caller's path with the caller's node
address (also for an ask made on its own node, F137), so it answers from whichever node it runs
on. Since the outcome is answered after the write that stores it, a runner that stops in between answers nothing;
the next one runs on from the stored state and answers then, so an answer can still come twice (a step that ran
again after a stop): answers are at least once (F136). An `ask` keeps the first, and a caller that is a long-lived
actor treats a second answer for the same saga as a repeat.

---

## 10. Invariants to preserve when modifying the library

1. **One writer per aggregate, version strictly +1.** All persistence for an aggregate goes
   through its `AggregateOwner`, and the SQL procedures remain the final
   optimistic lock (`aggregates.base_version` on the own row).
2. **Event, aggregate-row and outbox writes share one transaction**, as do idempotent
   command responses. Publishing happens strictly after commit.
3. **Outbox rows are deleted only after every subscriber has acked or failed them.** A
   delivery that ends otherwise (deadline, a stopped subscriber, a re-publication to one
   subscriber) must not send `PublishEventsAck`; the poller re-publishes its rows.
4. **Subscribers apply each version once, in order**, through the `SequenceGate` on the
   stored `SubscriptionsState` version, and ask the owner for gaps; the bus may deliver
   duplicates, overlaps and out-of-order re-publications.
5. **Listener writes and subscription CAS share the `DBSession`** (DB mode). Code that runs
   listeners off the actor thread must not touch actor state; only messages to `self`
   (the existing async path is the pattern).
6. **Event handlers stay pure.** Restore, replay and live application must produce the
   same root; nothing may depend on wall-clock time or external I/O.
7. **Type names are stable identifiers.** Aggregate root, event, projection-class and
   response class names are persisted via `types_names`; renaming one is a data migration.
8. **Aggregate roots are immutable** and shared across threads by reference.
9. **The subscription set is settled at bus start**: the host's `RegisterSubscribers` list,
   each subscriber answering `GetSubscriptionRequests`, plus the builds a managed projection
   adds (D57). A subscriber registered after the start misses what was published before it
   answered (F162): adding a projection means adding it to that list, or starting it with
   `Projections.start`, which builds it from the store.
10. **Nothing reads below a squash point.** Every path that reads or keeps an aggregate's
   old history (restore, undo, duplication, re-publication, a chain row of a duplicate)
   either starts at the squash event or is refused; a squash or a permanent delete detaches
   the duplicates that read below it first, under the chain lock that duplication also takes.
11. **A running owner never outlives a change of its stored history it cannot see.** A
   permanent delete, a detach, and a rewrite or a state-changing squash of its base stop it
   with `StopOwnerStale` (or, sharded, `PassivateOwner(stale)`), which writes no snapshot;
   snapshots are written only while their aggregate is stored at their version and its history
   at the generation their state was read at (F100, F101, F119).

---

## 11. Known problems

Problems found in this read, and every decision about fixing them, are tracked in
[KNOWN-ISSUES.md](KNOWN-ISSUES.md). The order of the work is in
[IMPLEMENTATION-PLAN.md](IMPLEMENTATION-PLAN.md). M1 fixed the most serious problems of
this read (lost document updates, caches ahead of the database, timestamps, lost sagas,
partial persists, idempotency); M2 rebuilt delivery (no cursor, a single owner of
re-deliveries, the sequence gate, gap requests, failure records); M3 detaches duplicates
before a permanent delete (F76); M4 replaced the 0.12 replayer, which left out undone events
(F58) and could stop the JVM (F82), with builds from the event store. Flow control on the live
path (F93) came in M5 (§5.2).

---

## 12. Where to change what

| Goal | Touch | Watch out for |
|---|---|---|
| New command kind / routing rule | `Command.scala`, `AggregateCommandBusActor.receive`, `AggregateOwner` (`expectedVersion`, `runsAgainOnConflict`, `rewrittenClasses`, `userIdOf`) | the retry rule in `AggregateOwner.conflict` (a rewrite must read its events again, F73); a timed-out command must never be persisted |
| New special event type | `Event.scala`, `PostgresEventStoreState.persistEventsOneByOne` + a stored procedure, `AggregateOwner.persist`/`nextRoot` (`readAfterCommit`), `readAndProcessEvents` | batch eligibility (`:31-32`); restore semantics; replay path |
| Snapshots | `AggregateRestorer` (use), `AggregateOwner.snapshotIfDue`/`stopNow` (write), `EventStoreState.readSnapshot`/`writeSnapshot`/`readAndProcessOwnEvents`, the deletes in `add_undo_event`, `overwriteEvents`, `squash` and `deleteAggregatePermanently` | every change that alters the state behind a snapshot must delete it in its own transaction; a snapshot is read only when its context and schema versions match; never fail a restore because of a snapshot |
| A new measure (R19) | `metrics/Metrics` (the interface stays three methods), the place it is taken, §14's table | a measure on a hot path must cost nothing with the no-op default; tags of low cardinality, never ids |
| Flow control (F93) | `eventbus/FlowControl` (the window, holding, pulls), `EventsBusActor.publish`/`finish`/`pull`, `DeliveryOptions` | an aggregate behind stays held until pulled (no gaps of the bus's making); a held delivery completes only when the subscriber answers; records expire at the deadline |
| Squash | `AggregateOwner.squashHistory`, `EventStoreState.squashBlocker`/`duplicatesReading`/`squash`/`squashCandidates`, `add_undo_event` and `add_duplication_event` (the guards), `SquashScheduler` | the preconditions run again inside the transaction under the chain lock; duplicates reading below the point are detached first; every reader of old history must start at the squash event or be refused (§10, 10) |
| Non-blocking persistence | `AggregateOwner.persist` → a dedicated dispatcher, re-entering via message | keep one in-flight persist per aggregate; apply the events before the next message is handled (F69: persist synchronously or stash); the in-memory version check |
| Re-delivery timing | `delivery/RedeliveryPolicy` (pure), `OutboxPollerActor`, `EventStoreState.readOutbox` | one owner of retries (D8); the attempts at 3 and 6 minutes come after a subscriber's own retries (about 2 minutes, D20a); the per-poll limit; a node's loss starts them again (A5) |
| Outbox deletes | `AggregateCommandBusActor.delivered`, `EventStoreState.deletePublished` / `deleteAggregatePermanently`, `OutboxDeletes` | only acked (or failed) versions; the acknowledgement goes to the command bus, never only to the owner, which may be reaped (F91); a permanent delete waits while a subscription of the aggregate is failed, or when duplicates changed after they were listed |
| Delivery tracking | `EventsBusActor` (`publish`, `finish`, `checkDeadlines`, `subscriberStopped`) | a delivery that ends without every ack or failure must not ack the owner; re-publications to one subscriber never do; AR7 (no throws) |
| New listener kind | `ProjectionActor` (listener class, map, `subscriptionRequests`, the delivery case in `receiveUpdate`, `appliedVersion`, `advance`, `workOf`), `EventsBusActor` (request + message type), `SubscriptionType` | a new `subscription_type` id; everything else goes through the one gate path |
| Projection progress storage | `SubscriptionsState` | CAS semantics; same-session atomicity; the bounded cache and its eviction on a failed CAS (F29, F77); one transaction may move a subscription several times (D61); failures (D20a) |
| Rebuild logic | `rebuild/ProjectionBuilder` (phases, types in listeners' order, chunks, reconciliation), `ReplaySource`, `Projections` (`ProjectionSupervisor`, `BuildSlots`), `Retirement`, `ProjectionRegistry` | a build must deliver what live delivery delivers (undone events and undos included, D60); the switch is one update; a retired build's tables, versions and failures go together (F94), never on the supervisor's thread (B5) |
| When a projection is built again | `rebuild/UpdatePlan` (the functions both the plan and the supervisors decide by) | a rule in one place only would make the plan lie (O4) |
| Something a build waits for | `ProjectionSupervisor.waitsNow` and `BuildWait`, a `ProblemCode` and its place in `Operations` | a wait that nothing names looks like a build that stands still (O1) |
| A new problem for operators | `operations/Problems` (`ProblemCode`, also in its `all`), its source in `Operations` | the name is stable, as hosts' guides are found by it; one cause is one problem; the cause names ids, never content |
| What counts as the database's failure | `util/DatabaseFailure.of` | it decides whether a listener's failure is an attempt (§6.3), whether a build reads on (F117) and what an operator is told |
| Idempotency rules | `commandhandler/Idempotency.scala`, `CommandResponseState` | the response is written in the persist transaction (I2); a taken key and a version conflict both answer with the stored response |
| Retries and timeouts | `util/Backoff`; `AggregateOwner` (concurrent retries, command timeout), `SagaRunner` (write retries), `ProjectionActor` (listener retries), `RedeliveryPolicy`, `PostgresDocumentStore.updateWithRetries` | bounded everywhere; the document-store retry runs inside the listener transaction and must stay immediate (AR6) |
| New message between nodes | `cluster/ClusterSerializer` (library classes by field name, the application's values through mpjsons, exceptions), the bindings in `reference.conf` | no functions, futures or mutable state in a message that leaves its node; a field added to a library message is an `Option` or has a default, a changed field type needs a new class (D68); a library exception keeps its class only with a field codec and a binding of its own |
| Owner placement and hand-over (sharding) | `commandhandler/Owners.scala` (`LocalOwners`, `ShardedOwners`, `ShardedOwners.start`); `AggregateOwner` (`unrestored`, `askToStop`, `PassivateOwner`); the hand-over timeouts in `reference.conf` | only the shard keeps messages for a stopping sharded owner, so every stop goes through it; a hand-over must wait for the command at work (D72): the timeouts stay above the longest command timeout; acknowledgements go only to an owner on the bus's node |

---

## 13. The cluster (M5)

M5 runs the library on a Pekko cluster (design: `docs/design/M5-cluster.md`); this section grows
with that work.

### 13.1 Messages between nodes (D45, D68)

`cluster/ClusterSerializer` is the one serializer of the messages between nodes. `reference.conf`
binds it to `java.io.Serializable`, so every case class and Scala collection that Pekko has no
more specific serializer for comes to it (Pekko keeps `Some`, `None`, `Status`, `ActorRef` and its
own messages); Java serialization stays off. pekko-actor's `reference.conf` binds the same key to
Java serialization, and of two `reference.conf` files the one earlier on the classpath wins, so the
host's configuration binds it as well; `Readiness` keeps a node whose case classes would not reach
the library's serializer not ready, and logs why (F178). The manifest is the class name; the payload is one
value, each part written with a tag that says what it is:

- scalars, `Instant`, `UUID`, `BigDecimal`; an `ActorRef` as its serialized path with its node's
  address, resolved on the reading node;
- `Option`, `Try`, lists, sets, maps, other sequences (read back as vectors) and tuples, element
  by element;
- a sequence of events (`EventInfo`), as deliveries, re-publications and event reads carry them,
  in a compact form (F170): the event classes once, then each event's version, user, time (as
  numbers), class (an index into those names), JSON and envelope; 33 bytes per event besides its
  JSON, where field by field took about 275. It is part of 1.0's format: a node of a milestone
  build (1.0.0-M5, -M6) cannot read it, so such a cluster is upgraded with a full stop. A new tag
  after 1.0 needs a switch like D67's, as a node of the version before cannot read it;
- the library's case classes (`io.reactivecqrs.api.*`, `io.reactivecqrs.core.*`) field by field
  with the fields' names, rebuilt through their constructor, so a field typed `Any`, a type
  parameter or an `ActorRef` keeps its value, which mpjsons, typing by the declared type, could
  not (F64); case objects by name;
- the library's exceptions that callers match on (`AggregateInIncorrectVersionException` and the
  others) with their fields. Pekko binds exceptions to Java serialization, so they have bindings
  of their own and keep their class inside a `Status.Failure` too. Any other exception arrives as
  a `RemoteFailure` with its class name and message (inside a `Status.Failure`, as Pekko's
  `ThrowableNotSerializableException`);
- anything else, the application's commands, events, states, saga orders and responses, query
  messages and answers, as the JSON of its runtime class through mpjsons, as stored events are.
  `ClusterSerialization(system).mpjsons` is the instance; a host that registers converters of
  its own sets one configured the same way.

Reading is tolerant (D68), so nodes of two versions talk during a rolling upgrade. A library
message is matched by field name: a field the reader does not have is skipped, one it lacks takes
its Scala default, else `None`, zero or null. The application's JSON is read with
`ignoreNonExistingFields` (a missing field reads as zero, null or `None`, never its Scala
default), so a field added to an application class must be an `Option` (F135). A field whose
type changed fails the message; such a change needs a new class. Stored events keep their strict
reader.

Messages that carry functions (`ResetForRebuild`, `SubscriptionsHandedOver`) stay inside one
singleton, and an actor's own messages, defined inside its class, hold its instance: neither can
cross nodes, and the serializer refuses them on the sending node. An exploratory run of the
testdomain suites with `pekko.actor.serialize-messages = on` found no other message that cannot
(M5); it is not a standing setting, as those local messages would need markers.

`ClusterSerializationSpec` (testdomain) round-trips the messages of each conversation and sends
some through a second node; `ClusterSerializerSpec` (core) reads messages that another version
wrote.

**Size (F121).** Artery drops a message larger than its frame
(`pekko.remote.artery.advanced.maximum-frame-size`, 256 KiB by default) and only logs it; the
sender is not told. `cluster/MessageSize` gives the library's limit, the frame (or the large
frame when the host sets `large-message-destinations`) less 8 KiB for Artery's header, and
measures a value with the serializer Pekko uses for it. `cluster/SizeEstimate` tells about how large a value
is without writing it, reading it no further than the size asked about, for the actors whose one
thread all of a node's messages pass (F329, F331): the likely size, one it does not reach, and one it has at least
(the last two are bounds; a value they cannot tell counts as too large, and is measured, F381).
Four things keep the library's own messages within the limit:
- the bus sends a subscriber on another node several events in parts of at most half the limit
  (§13.4);
- a delivery larger than the limit goes by reference, and the subscriber reads it from the store of its
  own node (§5.2, F365): the bus decides for a state by its estimated size, and the serializer for any
  delivery that is over the limit after all;
- `GetEventsForAggregate` is answered on the asking node, from the store;
- a command of a sharded type larger than the limit is refused by the command bus with
  `FailureResponse`, wherever its owner runs, so the outcome does not depend on placement. The bus
  estimates: a command that cannot reach the limit goes on, one that is certainly over four times as large is refused, and
  only one between is serialized to be measured, and the first of each class, so a class that cannot
  be sent is refused by name.

What is still too large (a query's answer, a custom response) is written
as a marker that the receiving node reads as `Status.Failure(MessageTooLargeException)`: an asker
fails at once instead of timing out, and the sending node logs the class and the size, at most
once per class every 10 seconds. `ClusterMessageSizeSpec`, `DeliveryByReferenceSpec` and `SizeEstimateSpec` cover
each case; `docs/SCALING.md` §6 gives the measured sizes and what to do about larger messages.

### 13.2 Schema initialization (F63, D69)

Every `initSchema()` and every document store's table creation runs under `util/SchemaLock`: a
PostgreSQL advisory lock (`pg_try_advisory_lock` on a number of the library's own) held on a
connection of its own, so processes that start together initialize the schema one at a time
instead of failing on concurrent DDL. It is reentrant on a thread, as one initialization may
start another, and gives up after five minutes. The heavy jobs (`buildIndexesConcurrently`,
`backfillSpaces`) stay separate calls.

A schema statement locks its table before it looks whether there is anything to do (`ALTER TABLE …
IF NOT EXISTS` takes ACCESS EXCLUSIVE, `CREATE INDEX IF NOT EXISTS` SHARE), and while it waits behind a
long transaction every other statement on the table queues behind it, on every node. So each step goes
through `util/Ddl` (F185): it reads the catalog first (`information_schema.columns`, `to_regclass`,
`pg_sequences`; no table lock) and changes the table only when something is missing, in a transaction
whose `lock_timeout` is 2 s, tried 30 times a second apart; then the start fails naming the wait.
`StartupLocksSpec` holds a reader and a writer on each table while a start runs.

### 13.3 Sharded owners (D43, D72)

A context with `placement = Placement.Sharded(numberOfShards)` has one owner per aggregate in the
cluster. Every node's command bus of the type starts the type's shard region (`owner-<type name>`,
`ClusterSharding.start`, the default allocation strategy, which gives new shards only to the
nodes of the newest app-version, D66), whose entity is the owner, on the blocking dispatcher. The
bus stays the type's front door on its node (ids, historical reads, outbox deletes, permanent
deletes) and sends its owners everything as `ToOwner(aggregateId, message)`: the entity id is the
aggregate id, the shard `abs(id % numberOfShards)`. An owner takes its id from its entity name;
a command for an id just taken from the pool carries `fresh`, so its owner does not read.
`Local` (the default) keeps the bus's own owners, one per node, with the store's version check
deciding between nodes. Such an owner does not see what the others write: on a node that is not
alone (`cluster/Members`: a cluster with other members, or one whose members the node does not
know yet), it compares the stored version and history generation with its own (one key lookup)
before it answers the state, a min-version query it has not reached (and again at the query's
deadline), a re-publication or a squash, and before it runs a command, and reads the aggregate
again when they differ, by the events after its version alone when the generation is its own (F214), else by a
restore (F131, F145); one told of a newer version looks it up too, also when it is the only owner (F213), and a
lookup that fails fails only the request that asked (F231). A change made on another node may keep the version (a rewrite
of the aggregate's base, a squash that changes its state), so a version conflict alone would not
show it. The generation is read with every restore (F144). Reads and commands of a `Local` type on
several nodes therefore cost a lookup each; a type read often
in a cluster of several nodes is better `Sharded`. Changing a type's placement or
`numberOfShards` makes two owners per aggregate while old and new nodes run together, and the
sharded ones do not look: such a change needs a full stop, not a rolling upgrade.

- **Owners made on a node use that node's settings:** they publish to that node's event bus
  with that node's command bus as the publisher, which deletes the outbox rows (F91). They tell
  that bus they run (`OwnerStarted`), and it passes an acknowledgement on to the owner only
  while it runs there, so an ack never starts a passivated owner.
- **Stopping goes through the shard,** the only place that can keep the messages that arrive
  meanwhile. Its hand-off message, for a rebalance or a node that leaves, and its idle
  passivation (`pekko.cluster.sharding.passivation`, 120 s by default) send `StopOwner`: the
  owner finishes the commands it started (a serial queue drains), answers its waiting queries,
  writes its passivation snapshot and stops. A stop the bus asks for (`PassivateAggregate`, a
  history change, a permanent delete) reaches the owner through the region as
  `PassivateOwner(stale)`; the owner marks itself stale when told so and asks its shard
  (`Passivate(StopOwner)`). An owner started only to be stopped stops without reading. A failed
  restore asks the shard the same way (D11). A stale request that reaches an owner already
  passivating is kept for the next one, so its state could be written late as a snapshot: the
  history generation refuses that write (F119).
- **A hand-over waits for the command at work:** Pekko stops an entity forcefully 5 s before
  `handoff-timeout`, and a leaving node hands its shards over within the shutdown phase
  `cluster-sharding-shutdown-region`; core's `reference.conf` sets both to 90 s, above the
  default command timeout (60 s). A host with longer command timeouts raises them, and its
  process manager must give a node longer still to stop (Kubernetes:
  `terminationGracePeriodSeconds`). Messages for a shard being handed over wait in the sending
  region and reach the new owner; a command can therefore run later than its caller sent it,
  and the owner's timeout (R5) counts from its arrival: callers retry with idempotency keys.
  (A deadline set by the sending node was considered and left out: clock skew between nodes
  could time out every command one node routes.)
- **Two owners at once** (a node lost before the split brain resolver downs it, or `Local`
  owners on two nodes): the store's version check decides, and a first command under a chosen
  id that loses the race gets the conflict or the stored response (F120).
- **Contended commands** (F99): a concurrent command that conflicts with a commit of its own
  owner runs again at once, in turn, and new ones wait behind it while any wait; conflicts the
  store finds keep the back-off (D37).
- **What crosses nodes:** the application's commands and their responses go through the cluster
  serializer (§13.1), as the JSON of their classes: a command of a sharded type must be one
  mpjsons can write and read by its class.

`ShardedOwnersSpec` runs three nodes in one JVM over one schema (`TestCluster`): commands from
any node, one owner per aggregate under concurrent commands from every node, outbox deletes,
acknowledgements, passivation asked on another node, a rewrite that stops a duplicate's owner
elsewhere, idle passivation, and a node that leaves under load while an owner runs a twelve-second
command.

### 13.4 Delivery across nodes, and what runs once (D44, D46, D53, D55)

Every node has its own event bus; an owner publishes to its node's bus (D44). Whatever must see
every event runs once in the cluster and is registered on every node's bus through a proxy:

- **`cluster/Singletons.start(system, name, props)`** starts a cluster singleton manager under
  `name` on this node and returns a proxy (`name-proxy`), which forwards to wherever the
  singleton runs, keeping the sender, and holds messages while it moves. The singleton runs on
  the oldest node and moves once when that node leaves (D66). On an actor system that is not a
  cluster it starts the actor itself. `Projections.start` uses it for each managed projection's
  supervisor (with its instances and builder), so the `ActorRef` it returns is the node's proxy:
  the host registers it on its node's bus and sends it queries, as before (D55). The host starts
  the outbox poller, the squash scheduler and each saga runner the same way.
- **Nodes for them** (A2): with `pekko.cluster.singleton.role` set, the same on every node, the singletons run
  on the oldest node that has that role in `pekko.cluster.roles`, so the oldest node of all no longer carries the commands of
  its share and every projection as well. The other nodes start only the proxies, which look among the role's nodes
  (that one setting is enough). At least two nodes need the role: a node that leaves hands its
  singletons over only to another one that has it.
- **Registration names the ref asked:** a bus asks `GetSubscriptionRequests(registered)`, and the
  answer, `SubscriptionRequests(requests, registered)`, may come from another actor: the
  supervisor behind the proxy answers for the proxy. A bus asks again every tick until a
  registered subscriber answered (an ask can be lost in a proxy's buffer). It remembers which
  subscribers each registered ref answered with (and added with `AddSubscriptions(..., registered)`):
  when one of them stops while the registered ref lives (the singleton moved), it asks that ref
  again, and the new answer replaces the stopped subscribers without acknowledging their
  deliveries, whose rows stay in the outbox for the outbox poller (F110).
- **The supervisor answers every bus** and keeps them all: the build it starts later is added on
  each (`AddSubscriptions`), and the build it replaces at a switch is removed from each; that
  instance stops (`Retire`) only once every bus confirmed (`SubscriberRemoved`), or ended.
  F364: until every bus confirmed an added build (`SubscriptionsAdded`), or ended, the supervisor sends
  the add again every `restartAfter` and holds what relies on the build being delivered to: its
  builder's slot, the removal of the instances it replaces (a stopped one, or the active one under
  `ServeStale`) and the switch, whose status then says which node has not confirmed.
- **Acknowledgements and requests** go back to the bus that delivered: each delivery's sender
  (`respondTo`); re-publication requests go to the last bus that delivered, which routes them to
  its command bus and on to the owner, wherever it runs.
- **Deliveries in parts** (F121): a subscriber on another node (its ref has a host) that takes
  several events of a publication gets them in parts whose events, plus the state for the kind
  that carries both, stay within half of `MessageSize.limit`. An event counts with its stored size, the state with
  an estimated one (F331); one event goes as it is, and what is over the limit goes by reference (§5.2, F365). Only the first part
  may start at the squash event. The parts go at once, in version order, and the subscriber
  acknowledges each, so the bus's bookkeeping per event is unchanged.
- **Sagas** store their caller as `Serialization.serializedActorPath`, with its node's address, and
  answer through `resolveActorRef`, so a runner that moved never answers an actor of the same
  path on its own node; rows stored before, with a bare path, resolve as they did.
- **One writer** (F48): a projection's caches have one writer; two at once, in a partition before
  the resolver downs a side, are decided by the subscription versions and the document
  versions. A subscriber registered on one node only sees that node's owners' events.
- **The response clean-up** stays with each command bus: an idempotent hourly `DELETE`.

`ClusterDeliverySpec` (three nodes in one JVM): a projection singleton gets the events of the
owners on every node and answers queries on any node, with one instance in the cluster; a
rebuild switches across every bus; a saga runner answers a caller on another node; and when
the oldest node leaves, the projection, the poller and the saga runner move, and what was
published meanwhile reaches the projection. `EventsBusActorSpec` covers the protocol with a
proxy and a supervisor of probes; `ProjectionsSpec` the retirement with two buses. `ClusterFaultsSpec` (C10) runs a
rebuild while messages between the supervisor and a bus are lost, late or repeated, a node joins, the supervisor moves before the
switch or its node crashes right after, and a network is lost and comes back; `SingletonRolesSpec` a
cluster where only some nodes have the singletons' role.

### 13.5 Aggregate ids across installations (D39)

`uid/IdRange(installation)`: an installation makes aggregate ids from `installation × 10^12` up
to the next installation's, below 2^53 (the largest whole number a JavaScript client reads
exactly). Installation 0, the default (`reactivecqrs.installation-number`), is the legacy range
below 10^12, where every id made before 1.0 lives; its first 1 000 ids are system ids.

- `UidGeneratorActor.postgres(system)` makes the host's generators: the aggregate ids' moves its
  sequence to the range's start when it is behind (never back, under the schema lock), refuses
  to start when the sequence is past the range (a wrong number, or two on one database), and
  refuses a pool past the range's end; command and saga ids keep their sequences, stopping only
  at 2^53. The generators are made at once, so a wrong number fails the host as it starts.
- The command bus refuses a chosen id (`FirstCommand.chosenAggregateId`) that is not positive
  (negative ids are ephemeral aggregates', D77), not below 2^53, or in another installation's
  range, with a `FailureResponse`, before anything runs; system and legacy ids stay allowed.
- During a rolling upgrade, old nodes take pools from a sequence a new node moved forward:
  their ids are larger, and still unique.

`IdRangeSpec` covers the ranges and the generator against real sequences; `ChosenIdRaceSpec` the
chosen ids through a command bus.

### 13.6 Rolling upgrades (D65–D73)

- **App-versions** (`pekko.cluster.app-version`, the host's setting): new shards go only to the
  nodes of the newest version, and a singleton runs on the oldest node, which is restarted last
  (D66, `ClusterBehaviourSpec`).
- **New event classes (D67):** `AggregateContext.writtenFrom` maps a class added in a version to
  that version. `cluster/Members` keeps the lowest app-version among the cluster's members,
  from the members' events, in the contexts of the node's command buses; an owner answers a
  command whose events include such a class with `CommandRejected` until every member runs the
  version, and a squash with such a squash event with `SquashRefused`. A handler writes the older
  event meanwhile, asking `everyNodeRuns(version)`. When no member set an app-version (all at
  Pekko's 0.0.0) or the system is not a cluster, everything is written; while a node knows no
  member yet, nothing new is (F138). A version whose new classes were written cannot be rolled
  back. A new command class can reach an owner on an old
  node during the rollout, which does not know it: send it only once every node runs its
  version; the same holds for any message class a singleton receives (saga orders, queries,
  F271), which the old oldest node drops.
- **Procedures (F269):** `schema_steps` records `procedures:<n>`; a node installs its procedures only
  when no newer version is recorded, and logs that it left them otherwise.
- **Readiness (D71):** `cluster/Readiness(system)` waits for each event bus until its subscribers
  answered or its `registrationTimeout` passed (D87), and is not ready before its first event bus exists nor once its
  coordinated shutdown begins (F233); `ReadinessCheck` is a Pekko Management readiness check over it
  (`pekko.management.health-checks.readiness-checks`).
- **Clients during a rollout** send commands to nodes that are up and retry, with an
  idempotency key, through another node when a node leaves before it answered.

`RollingUpgradeSpec` (four nodes in one JVM: two of version 1.0.0, two of 2.0.0, which adds an
event class) covers it under load; `MembersSpec` the switch's rules; `EventsBusActorSpec` the
readiness of a bus.

## 14. Metrics (R19, D56)

`metrics/Metrics` is what the library measures, for the host to send on to its metrics system:
`count(name, tags, amount)`, `time(name, tags, nanos)` and `gauge(name, tags, value)`, called on
the library's threads (an implementation must be quick, thread-safe and must not throw). The
default measures nothing; the host sets its own with `ReactiveMetrics(system).use(metrics)`, before
or after the library's actors start. `metrics/RecordingMetrics` keeps them in memory for tests
(R20). Tags are of low cardinality, never ids.

| Name | Kind | Tags | Taken |
|---|---|---|---|
| `reactivecqrs.command` | time | `type`, `command`, `outcome` (the answer's class, or `Timeout`) | when an owner answers a command, from its arrival at the owner |
| `reactivecqrs.events.stored` | count | `type` | events an owner stored |
| `reactivecqrs.events.stored.bytes` | count | `type` | their stored sizes (F126) |
| `reactivecqrs.restore` | time | `type`, `from` (`snapshot` or `events`) | an owner read its aggregate |
| `reactivecqrs.bus.waiting` | gauge | | every tick of a bus: its deliveries in flight |
| `reactivecqrs.bus.held` | gauge | | its deliveries held for subscribers behind their window (F93) |
| `reactivecqrs.bus.behind` | gauge | `subscriber` | the aggregates held for each subscriber, by the name it was started under (a projection's builds together, F335), 0 when it is not behind |
| `reactivecqrs.message.by.reference` | count | `class` (of the delivery) | deliveries sent to another node as references to their versions (F365) |
| `reactivecqrs.projection.applied` | count | `projection` | versions applied one aggregate at a time or in groups: live deliveries, and what a builder's chunk handed over; not the chunks themselves |
| `reactivecqrs.projection.age` | time | `projection` | at the commit of a batch of live deliveries: how long ago its oldest event was stored, so how far the read model was behind |
| `reactivecqrs.projection.mailbox` | time | `projection` | every 5 s: how long a message waited in the projection's mailbox |
| `reactivecqrs.projection.query` | time | `projection` | how long a query held the projection's thread (not the rest of an asynchronous one) |
| `reactivecqrs.projection.transaction` | time | `projection`, `work` (`live` or `build`) | each transaction that applies batches |
| `reactivecqrs.projection.batches` | count | `projection`, `work` | the batches in it, one per aggregate and listener kind |
| `reactivecqrs.projection.retries` | count | `projection`, `cause` (`listener` or `database`) | batches that failed and are tried again (§6.3, step 4) |
| `reactivecqrs.projection.fallbacks` | count | `projection` | groups and chunks that failed and were applied one batch at a time |
| `reactivecqrs.projection.failed` | count | `projection` | subscriptions a projection gave up on (D20a) |
| `reactivecqrs.build.phase` | time | `projection`, `phase` (`Bulk`, `GoingLive`, `Reconciling`; `Targeted` for a rebuild in place and a catch-up) | when a phase of a builder ends; one a stop interrupted counts from where it went on |
| `reactivecqrs.build.retired` | time | `projection` | when a replaced or abandoned build is dropped: since it was replaced (B5) |
| `reactivecqrs.saga.step.retried` | count | `saga` | a saga's step that failed and runs again (F205) |
| `reactivecqrs.saga.write.failed` | count | `saga` | a saga's write that failed every attempt and is tried on (F206) |
| `reactivecqrs.ephemeral.dropped` | count | `type` | ephemeral aggregates dropped as nobody used them (§4.10) |
| `reactivecqrs.ephemeral.materialized` | count | `type` | ephemeral aggregates stored by a materialization |
| `reactivecqrs.outbox.waiting` | gauge | | at each poll: aggregates waiting in the outbox, at most `maxTracked` |
| `reactivecqrs.outbox.given.up` | gauge | | aggregates the poller reported undelivered |
| `reactivecqrs.outbox.republished` | count | | re-publications the poller asked for |
| `reactivecqrs.outbox.read.abandoned` | count | | reads of the outbox given up after `readTimeout` (F186) |
| `reactivecqrs.message.too.large` | count | `class` | messages too large to cross nodes (F121) |
| `reactivecqrs.restore.failures` | gauge | | at each outbox poll: the aggregates with a record in `restore_failures` (CR-4, D90) |
| `reactivecqrs.online.job` | gauge | `job` | at each change of an online job: 0 waiting, 1 running, 2 done, 3 failed (D91) |
| `reactivecqrs.online.job.progress` | gauge | `job` | as it goes: document tables indexed, spaces filled |
| `reactivecqrs.builds.held` | gauge | | at each check of a `BuildHold` and when a held build stops waiting: the full builds held; 0 once the hold is over (D89) |

Tracing goes with the metadata envelope (R13, D32): `EventMetadata.traceContext` holds the W3C
trace context a command brings (`WithMetadata`), and every event it stores carries it to the
listeners; a saga continues the trace by putting it in the metadata of the commands it sends.
`MetricsSpec` covers the measures through a running system.

## 15. What reaches the logs (F190, F191)

Events, states, documents and saga orders carry personal data, and logs are out of the complete
rewrite's reach (§4.9). So the library logs, stores and answers failures without the values they carry:

- **Statements.** Every session the library opens runs with `util/SqlLogging.withoutValues`:
  ScalikeJDBC's logging of failed statements and of every statement is off for it, as both print the
  parameters. `LogPrivacySpec` checks that every file opening a session imports it.
- **Exceptions.** `util/Errors.describe` names a failure by its class and what identifies it: a
  `MatchError` by its value's class, a PostgreSQL error by its SQLState and constraint (the procedures'
  own messages, P0001, are kept: they name ids and versions), an mpjsons error by its type and position,
  a parser's error without its input. Other messages are kept, cut to 1 000 characters. `Errors.redacted`
  rebuilds an exception that way, with its stack trace and causes: the actors' log (`MyActorLogging`)
  passes every logged cause through it, and the slf4j loggers of the stores and tools do so at each call.
- **What is stored and answered.** A listener's failure (`subscription_failures`, `MessageFailed`, the
  status), a failed restore (`AggregateRestoreFailedException`), refusals and saga answers carry the
  described text. A saga's log names its order's class only; a message an actor cannot handle is named
  by its class.

The system property `reactivecqrs.log-values=true` turns both back on for diagnosis: ScalikeJDBC logs
as configured, and `Errors` logs each described failure in full on `io.reactivecqrs.detail`.

A proposal to mark personal and loggable fields in the application classes, so that more can be shown
and checked, is in [`design/personal-data-annotations.md`](design/personal-data-annotations.md).

## 16. What an operator is told (O1, O2, O3, O5)

The parts of a system know what is wrong with them, each in its own status: a projection (`GetProjectionStatus`), its
supervisor (`GetBuilds`, `GetBuildStatus`), a node's event bus (`GetDeliveryStatus`), the outbox poller (`GetOutboxStatus`),
the online jobs, the store's `restore_failures`, the cluster. `operations/Operations` asks all of them and answers one list.

**Wiring.** Every node starts it under the same name: `Operations.start(system, OperationsSources(eventBus, managed, unmanaged,
outboxPoller, onlineJobs, eventStore))`, where `managed` gives what `Projections.start` returned and `unmanaged` the other
projections. Any node answers `GetProblems` for the whole cluster: it asks what runs once itself, and the `Operations` of each node
for that node's bus. The answer is `Problems(at, answeredBy, nodes, problems)`; askers that come while one is
collected share it. Each source is waited for `answerWithin` (5 s), and one that does not answer is a problem of its own
(`NO_ANSWER`, `NODE_SILENT`), so an empty list means that everything answered and nothing is wrong. A read of the
database that outlasts an answer is not started a second time.

**A problem** is `Problem(code, subject, cause, since, affects, record, node)`: a stable code, what it is about (a type and an id, a
read model, a node, the database), one line of cause without content (§15; at most 400 characters), since when, the read
models it stops (and whether the one that serves or its build in progress), the aggregate, and the node that saw it. One cause is listed
once: an aggregate that several read models fail on is one problem that affects them all. At most 100 aggregates that
cannot be restored are listed. The most urgent come first:

| Severity | Codes |
|---|---|
| `NeedsOperator`: stays until someone acts | `DATABASE_NO_SPACE`, `DATABASE_READ_ONLY`, `NODE_LOST`, `READ_MODEL_DOWN`, `SUBSCRIBER_STOPPED`, `REGISTRY_CHANGED`, `BUILD_LACKS_CONTEXT`, `BUILD_FAILS`, `READ_MODEL_NEEDS_REBUILD`, `ONLINE_JOB_FAILED`, `RECORD_HAS_A_GAP`, `RECORD_FAILS`, `MORE_RECORDS`, `EVENTS_UNDELIVERED` |
| `RetriesItself`: ends by itself once its cause does | `DATABASE_NO_CONNECTION`, `DATABASE_LOCK`, `DATABASE_TIMEOUT`, `DATABASE_NO_RESOURCES`, `DATABASE_CONFLICT`, `DATABASE_OTHER`, `NODE_SILENT`, `NO_ANSWER`, `BUILD_WAITS_FOR_BUS`, `BUILD_STANDS_STILL`, `PART_REBUILD_FAILS` |
| `Information`: nothing waits for it | `VERSIONS_DIFFER`, `READ_MODEL_CATCHES_UP`, `SUBSCRIBER_BEHIND`, `BUILD_HELD`, `RECORD_NOT_RESTORED`, `ONLINE_JOB_LEFT_SOME`, `TABLES_NOT_DROPPED`, `TABLES_OF_NO_ONE` |

Each code names what can be done, the usual first (`ProblemAction`: `Retry`, `SkipGap`, `Skip`, `Rebuild`, `RestartNode`,
`CheckDatabase`, `CallSupport`); the host has the commands for them, and a guide with an entry per code.

**Locks** (O3, `DatabaseSessions`). `blocking(atLeast)` finds the sessions at the head of a queue in which one of the
application's own has waited for a lock for `lockWait` (1 minute): the process number, its state and since when, how many wait, and on which
tables; `holding(tables)` those that keep tables from being dropped. Only sessions that wait are looked into, as finding out who blocks one
briefly locks the server's lock table. A session's query is never read, as it can hold a customer's data, and a state
that the application's database user may not see is said to be so.

**The cluster** (O5, A5). `Members` lists the nodes with their app-versions, and the lost ones: a node removed without having left stays
listed until one joins under its address, or another in its place, also when that one joined while the lost one was
out of reach but not removed yet (F380). Nodes of different versions are a rolling upgrade
under way, so `VERSIONS_DIFFER` is information.

`OperationsSpec` covers the list from each source, `DatabaseSessionsSpec` the locks against PostgreSQL, and
`ClusterOperationsSpec` the answer for several nodes and a lost one.
