# Chapter 10. Rebuilding Projections Without Downtime

By the end of this chapter you will be able to ship a new version of a projection, fix a bug in
one, or add a brand-new read model over years of old events, while the old read model keeps
answering queries the whole time. You will also repair the document of a single cart without
touching the rest. The trick is called a *managed projection*, and it costs you about ten lines of
wiring.

---

## Why rebuild at all?

Remember the bank from chapter 1: the ledger records every transaction, and the summary in your
banking app is a projection of it. One day the bank decides the summary should show monthly totals
too. Nobody asks the customers to type their transactions in again. The bank reads the ledger from
the first line and writes a new summary.

You will want the same for your read models, for everyday reasons:

- **A new version.** The cart list should show names in capitals, or an item count next to each
  name.
- **A bug fix.** A listener wrote wrong data for months. You fix the code, and the wrong rows must
  be written again.
- **A new read model.** A projection you add today must know about carts created last year. A plain
  projection (chapter 8) hears about an old cart only when that cart changes again.
- **A changed aggregate.** You changed how a cart's events build its state and raised the context's
  `version`. Read models made from the states have to be made again.
- **A repair.** One document got damaged (a hand-written SQL fix gone wrong, say), and you want just
  that one written again from its events.

## The shop next door

Rebuilding a read model in place has an ugly side: while you empty its tables and fill them again,
anyone who asks gets half an answer. So ReactiveCQRS does not rebuild in place.

Picture a shop that needs new shelves. Instead of closing for a week, you fit out the empty shop
next door and stock it from the warehouse records, while the old shop keeps selling. When the new
one is ready, you move the sign over the door. Customers never find the door locked.

That is how a **managed projection** works:

```
                                ┌── build 1 (version 1), tables *_v1 ── answers queries, takes live events
you ── queries ──▶ supervisor ──┤
                                └── build 2 (version 2), tables *_v2 ── filled from the event store
```

- A **build** is one copy of the projection, with tables of its own. Builds are numbered 1, 2, 3...
- The **active build** answers queries. The **build in progress** is being filled from the event
  store.
- The **supervisor** is the actor you talk to. It runs the builds, passes your queries to the active
  one, and switches to the new one once it has caught up: one update in the database, the sign
  moved.
- The **registry** is a few tables where the library remembers, per projection, the active build and
  the build in progress.

After the switch, the old build's tables are dropped. You never write any of that bookkeeping.

## Setting up managed projections

We will manage E10's projection of cart names, over the carts of chapter 2's E1. It keeps one
document per cart, holding the cart's name. It can also write the names in capitals, which its
version 2 will do; and `clearForRebuild`, at its end, is for the targeted rebuilds at the end of this
chapter:

<!-- snippet: e10/CartNames.scala#projection -->
```scala
case class GetCartName(id: AggregateId) // answered with Option[String], once the cart's document is there

class CartNames(val subscriptionsState: SubscriptionsState, store: DocumentStore[String], capitals: Boolean) extends ProjectionActor {

  override protected val projectionName: String = "CartNames"

  protected val listeners = List(AggregateListener[ShoppingCart] { (id, _, created, cart) => implicit session =>
    cart match {
      case Some(c) if created => store.insertDocument(0, id.asLong, written(c.name))
      case Some(c)            => store.overwriteDocument(id.asLong, written(c.name))
      case None               => store.removeDocument(id.asLong) // the cart was deleted
    }
  })

  private def written(name: String): String = if (capitals) name.toUpperCase else name

  override protected def receiveQuery: Receive = {
    case GetCartName(id) => delayIfNotAvailable(sender(), () => store.getDocument(id.asLong).map(_.document), 2000)
  }

  override protected def clearForRebuild(target: RebuildTarget)(implicit session: DBSession): Unit = target match {
    case RebuildTarget.OneAggregate(id) => store.removeDocument(id.asLong)
    case RebuildTarget.OneSpace(space)  => store.clearSpace(space.asLong)
    case RebuildTarget.OneType(_)       => store.clearAllData() // CartNames receives carts only
  }
}
```

Nothing in the listener is new since chapter 8. What changes is how you start it. Four steps, all
here:

<!-- snippet: e10/RebuildSetup.scala#start -->
```scala
val registry = new PostgresProjectionRegistry().initSchema()
val projections = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry,
  contexts = Seq(new ShoppingCartContext)))

val cartNames = projections.start[CartNames]("e10-cart-names", version, "cartNames") { build =>
  new CartNames(subscriptions,
    new PostgresDocumentStore[String](build.documentStore("e10_cart_names"), mpjsons, new NoopDocumentStoreCache),
    capitals = build.version >= 2)
}
eventBus ! EventsBusActor.RegisterSubscribers(List(cartNames)) // the supervisor, where the projection would be
```

1. **The registry**, created once when the application starts: a few tables where the library
   remembers each projection's builds.
2. **One `Projections`** for the actor system. It runs every managed projection. `eventStore` is
   where builds read events from, and `subscriptions` is the subscriptions state your projections
   already use (chapter 8). `contexts` lists the aggregate contexts whose *states* your managed
   projections receive: `CartNames` listens to cart states, so the cart context goes in. Three more
   parameters have defaults: `builder` (how a build reads, `BuilderSettings()`), `buildsAtOnce = 2`,
   and `restartAfter = 10.seconds` (how long the supervisor waits before it tries again after
   something failed).
3. **The projection, started through it.** Read it from left to right: the projection's class, its
   **name** (`"e10-cart-names"`), its **version** (`version`: 1 in the first release), the actor
   name of its supervisor (`"cartNames"`), and a function that makes one instance of the projection
   for a given build. The function asks the build for the table name:
   `build.documentStore("e10_cart_names")` gives `e10_cart_names_v1` for the first build of version
   1, and the document store makes the table `projection_e10_cart_names_v1` from it. It also tells
   the instance whether to write capitals, from the build's version.
4. **The supervisor, used wherever you would have used the projection**: registered with the event
   bus (together with your other subscribers, in one message), and sent your queries:

   ```scala
   val name: Future[Option[String]] = (cartNames ? GetCartName(cartId)).mapTo[Option[String]]
   ```

The first time this runs, the registry has never heard of `e10-cart-names`, so the supervisor starts
build 1 and fills it with every cart already in the store. Build 1 is all there is, so it answers
queries from the start, with whatever it has so far. Once it has caught up, it simply carries on
with live events. From now on the registry says: `e10-cart-names`, active build 1, version 1.

> **Remember:** the name is the projection's identity in the database. To change a projection,
> change its version and keep its name.

> **Warning:** make every store inside the function, and name every table through the build:
> `build.documentStore(table)` for a document store, `build.table(name)` and `build.sequence(name)`
> for tables and sequences of your own. Then two builds never share a table, and a dropped build
> takes all its tables with it. A store (or a cache) made once, outside the function, would be
> shared by two builds and would mix their documents.

> **Tip:** keep table names short. They may hold letters, digits and underscores only, the build
> adds a suffix such as `_v3_b4`, the document store adds `projection_` in front, and PostgreSQL
> allows 63 characters: a store whose full name would be longer fails as it is created.

You do not need `.withDispatcher(BlockingDispatcher.projections)` for managed projections, by the way: the
supervisor creates every instance on the projections' dispatcher for you.

## Shipping a new version

Say the shop wants cart names in capital letters. E10 is ready for it: `CartNames` writes capitals
when `capitals` is true, and the function that makes an instance sets it from the build's version
(`capitals = build.version >= 2`). So the whole release is:

1. Raise the version in `start` from 1 to 2. (Without E10's flag, you would change the listener to
   store `c.name.toUpperCase` and raise the version.)
2. Deploy and start the application.

That's all you do. What happens next:

- The supervisor reads the registry: the active build is at version 1, the code at version 2. It
  starts build 2, with tables of its own (`projection_e10_cart_names_v2`).
- Build 1 keeps answering queries.
- A builder reads the carts from the event store and hands them to build 2, many at a time, one
  transaction per chunk.
- Once build 2 has every event, the registry switches in one update. Build 2 answers from then on.
- Build 1 leaves the event bus and stops; its tables, subscription versions and failure records are
  dropped in the background, while build 2 answers. A drop that fails (somebody's report holds a lock on
  the table, say) is tried again every 10 minutes (`dropRetryAfter`).

E10 runs both releases, each in an actor system of its own, as a redeploy starts the application
again; `RebuildSpec` checks that version 1 served the names as typed and version 2 serves them in
capitals.

The log tells the story. With our projection it reads like this (other lines left out):

```
Projection e10-cart-names serves build 1 (version 1), builds 2 (version 2)
Projection projection:e10-cart-names_v2 is live; reconciling it with the store
Projection e10-cart-names switched to build 2 (version 2)
Projection e10-cart-names: build 1 is dropped
```

You can also ask the supervisor. `GetBuilds` is answered with a `Builds`: its `name`, `active`,
`building`, `caughtUp` and a few fields you meet below:

<!-- snippet: e10/RebuildSpec.scala#getBuilds -->
```scala
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._

val builds = (cartNames ? GetBuilds).mapTo[Builds]
// while it builds:  active = build 1, building = build 2
// after the switch: active = build 2, building = None
```

`active` and `building` are `BuildRecord`s: the build's `number`, its `version`, its table `suffix`
(`"_v2"`), and the `subscriber` name its subscription versions are stored under
(`"projection:e10-cart-names_v2"`). `caughtUp` is true once the build in progress has every event; it
replaces the active build as soon as it has no failed subscription (more on that below). The
building record's `position` is where the build saved its progress last. E10 waits for the switch by
asking for the builds until the new version serves alone:

<!-- snippet: e10/RebuildSetup.scala#builds -->
```scala
/** The builds once the projection's `version` serves alone, the switch to it done; asked every 200 ms. */
@tailrec
def switchedTo(shop: Shop, version: Int, deadline: Deadline)(implicit timeout: Timeout): Builds = {
  val builds = Await.result((shop.cartNames ? GetBuilds).mapTo[Builds], timeout.duration)
  if (builds.active.exists(_.version == version) && builds.building.isEmpty) builds
  else if (deadline.isOverdue()) throw new IllegalStateException(s"Version $version does not serve yet: $builds")
  else {
    Thread.sleep(200)
    switchedTo(shop, version, deadline)
  }
}
```

To watch a build at work, ask the same supervisor for `GetBuildStatus`:

<!-- snippet: e10/RebuildSpec.scala#buildStatus -->
```scala
import io.reactivecqrs.core.rebuild.ProjectionBuilder.{BuildStatus, GetBuildStatus}

val buildStatus = (cartNames ? GetBuildStatus).mapTo[BuildStatus]
// BuildStatus("Bulk", 182044, 91000, 0, 0, 0): reading the store, 91 000 events sent so far
```

The `phase` goes `Bulk` (reading the store), `GoingLive` and `Reconciling` (joining the live
events), then `CaughtUp`. In `Bulk`, `typeIndex` says which of the projection's `types` the build
reads (counting from 0, in the order of its listeners) and `position` the last aggregate of that type
it reached. The supervisor answers at once, with what the builder reported last (after each
chunk, and every 2 seconds; `reportedAt` says when), so a builder busy with a long read never makes you
wait. Three more numbers say where the build's time went: `readingMillis` (reading pages of
aggregates, and what the gaps and the reconciliation read), `replayingMillis` (reading each
aggregate's events and restoring states, on the build's threads) and `waitingMillis` (waiting for the
projection to apply its chunks). A build mostly waiting is bound by the projection's own work; one
mostly replaying, by reading the store and the aggregates' event handlers. Without a builder at work the supervisor answers `Waiting` (the build
waits for its turn, for a restart after a failure, or, caught up, for something that keeps it from
taking over), `Starting` (the projection itself starts, or starts again after its instance stopped)
or `NoBuild`. The other numbers count the
events sent, the gaps filled, the aggregates handed over to live delivery and the events that
could not be read.

The status also answers the two questions everyone asks while a long build runs:

- **How far is it?** `aggregatesRead` of `aggregatesTotal`: how many aggregates of the projection's
  types the build has read, of those it has to read. They count across all the types, so the share
  only grows, and a build that continued after a stop counts what it read before the stop. The
  reconciliation walks the aggregates once more, so in `Reconciling` both start again. Until the
  store has counted them, both are 0.
- **Does it move?** `lastProgressAt` is when the projection last applied a chunk or the builder last
  read a page. When something fails and is tried again by itself, `retrying` says what and
  `retryingSince` since when: `the store could not be read: ...`, `the projection could not apply a
  chunk: ...`, or, with the phase `Waiting`, that the builder or the build's instance stopped and starts
  again. `retryingKind` is set when the database is the one that refuses (`NO_CONNECTION`, `LOCK` and so
  on). With `Starting`, `retrying` says why the projection's own instance does not start. Once the build
  moves, it is empty again.

So a status with an old `lastProgressAt` and nothing in `retrying` means one long step, usually your
projection applying a chunk; one with `retrying` set means something failed, and tells you what.

### What a build waits for

A build can also stand still with nothing wrong at all, like a car at a red light. Then `GetBuilds`
says which light it is, in `waitsFor`, and since when, in `waitsSince`:

| `waitsFor` | What the build waits for | What you do |
|---|---|---|
| `Turn` | its turn: as many builds run as may at once | nothing |
| `Hold(why)` | the store to be ready for builds ("Holding builds" below) | nothing |
| `FailedRecords(failed, retrying, database)` | it has every event, but `failed` subscriptions gave up; `retrying` more are tried again by themselves | retry or skip the failed ones ("A build that will not switch" below) |
| `TargetedRebuilds(count, failure)` | it has every event; targeted rebuilds asked for meanwhile run in it first | nothing; `failure` says what the one at work failed with, if it did |
| `BusConfirmation(nodes)` | the event buses of these nodes to confirm that they send it events; they are asked again | restart a node that stays on the list |
| `ChangedRegistry` | another process changed the registry under it | restart the application |
| `MissingContext(types)` | an aggregate context that `ProjectionsSettings.contexts` lacks | add it and deploy |

The same answer says what the build that serves is still doing to its own tables (`activeWork`: a
targeted rebuild, or catching up after an abandoned build), and which tables stay in the database though
nothing needs them, and why (`notDropped`). A projection is up to date once `building` and `activeWork`
are both empty; tables that wait to be dropped only take up disk space.

> **Tip:** these are types, not texts, and the lists are closed. Show each in your own words, in your
> users' language, with a `match`: the compiler tells you when a new version of the library adds one.

> **Remember:** a build that is interrupted (you stop the application, or it crashes) carries on
> from where it was at the next start; it does not begin again. But deploy version 3 while version 2
> is still building, and the half-built version 2 is thrown away: version 3 builds instead.

## What the old build does in the meantime

While version 2 builds, version 1's tables answer queries. But version 1's *code* is gone: you
deployed version 2. So what about the events that arrive meanwhile? You choose, with the
`whileBuilding` parameter of `start`:

- **`ServeLive`** (the default): the active build keeps applying live events to its old tables, with
  the new code. Queries see fresh data, and queries parked until a document appears (chapter 8)
  are answered. Choose it when the new code can work on the old documents, as the capital-letters
  version can: both versions store a `String`.
- **`ServeStale`**: the active build answers from its tables as they are, and takes no events until
  the switch. Choose it when the new code cannot work on the old documents. Say version 3 stores a
  `CartSummary(name, itemsCount)` instead of a `String`: version 3's code cannot read version 2's
  rows. It holds for every build: one a new version starts, and one you ask for with
  `RebuildProjection` while the application runs.

```scala
projections.start[CartNames]("e10-cart-names", 3, "cartNames", whileBuilding = ServeStale) { build => ... }
```

Both live in `io.reactivecqrs.core.rebuild.ProjectionSupervisor`.

> **Warning:** with `ServeStale`, the active build takes no events while the new one is built. If you
> roll back to the older code before the switch, the new build is abandoned and the active build
> serves live again. It then catches up with what was committed meanwhile by itself, through a
> reconciliation of every aggregate of its types; until that ends, an aggregate changed meanwhile may
> still be served as it was. You do not need to send anything. The catch-up is recorded, so it runs
> again if the application stops before it ends, and a purge of an organization is refused until then.
> An aggregate deleted for good meanwhile leaves the read model only if the projection implements
> `clearForRebuild`. Without it, the documents of deleted aggregates stay, so the projection has to be
> built again: `activeWork` is then `ReplacementRequired`, and `GetProblems`
> ([chapter 18](18-production.md)) lists `READ_MODEL_NEEDS_REBUILD`. Send `RebuildProjection`. Until the
> new build serves, purges stay refused, also after a restart.

> **Tip:** the function is given the build, and the build knows its own version (`build.version`).
> An instance made for the active build of version 1 keeps version 1's behaviour while version 2
> builds. That is what E10's `capitals = build.version >= 2` does: with `ServeLive`, the active
> build of version 1 goes on writing names as typed, in version 1's tables.

> **Note:** the active build's document stores keep the indexes their tables have. When version 2
> declares a new index, a unique one that version 1's documents would break among them, only version
> 2's own tables get it; version 1 serves on as it was. For the instance of the older build,
> `build.current` is false.

## What your projection sees while it is built

A build hands your projection the same events, in the same order per aggregate, that live delivery
did, undo events included. So the rebuilt tables come out the same as tables kept live;
`RebuildEquivalenceSpec` checks this on random histories. Three things are different, and a
projection can tell:

- **`rebuilding`** is `true` while the instance is being built and does not serve yet, and while a
  targeted rebuild (below) gives it old events again. Anything with a side effect, such as a message
  to another actor or a push update to a screen (chapter 11), checks it first. `ManagedNotes` in
  `ProjectionsSpec` pushes its updates like this:

  ```scala
  if (!rebuilding) sendUpdate[NoteLines](lines)
  ```

- **`onActivated()`** is called once, when a built instance starts to serve. Override it if your
  projection has something to finish then.
- **Chunks.** A build commits many aggregates per transaction and resumes after a stop from its last
  saved chunk. A listener that keeps state in memory between calls, outside its tables, cannot rely
  on that state while it is built.
- **The order of aggregates.** A build delivers one aggregate type at a time, in the order of your
  projection's `listeners`, and every aggregate whole, its events in version order; the aggregates of
  a type come in the order of their ids. Live, events of different aggregates come mixed, as their
  commands came. The next section says what your projection may rely on.

### Never depend on the order of aggregates

Live delivery does not order the events of two aggregates either: each aggregate's owner publishes
its events on its own, on any node of a cluster, and a delivery that failed comes again later. So a
projection may rely on two orders only:

- **each aggregate's own events, in version order**, always, live and in a build;
- **the order of its listeners' types**, in a build. A projection that, while it handles an order,
  reads the document a customer's events wrote lists the customers' listener first:

  ```scala
  protected val listeners = List(
    EventsListener[Customer](customerChanged), // a build delivers every customer first
    EventsListener[Order](orderChanged))       // then every order, which finds its customer
  ```

Live, an order can still come before its customer's document: the customer was created a moment
earlier on another node. So the order's listener must cope with a customer it does not find yet, and
the customer's listener must update the orders that refer to it. And a value that depends on when
one aggregate's event came compared with another's ("the customer's name at the time of the order")
cannot be rebuilt at all: put it into the order's own event when the order is placed.

Reordering `listeners` changes how the projection rebuilds, and nothing warns you: keep the order a
type's listener needs, and say why in a comment.

Nor may a projection rely on how an aggregate's events are grouped. Live, a delivery usually holds
one command's events; a build hands over up to 1 000 of an aggregate's events at once, with the
state after the last of them (chapter 8: a state listener sees the state after the whole batch). A
listener that writes a cart's row in the cart's organization, for example, must move the row when
the state names another organization (an undo can do that), not count on having seen each state
on the way.

## When does a build start?

Four things start one:

1. **A new projection.** The first start of a name the registry does not know builds it.
2. **A new version.** The code's version differs from the active build's.
3. **A changed context.** The `version` of an aggregate context whose states the projection
   receives differs from the one the active build was made with. Raise
   `ShoppingCartContext.version`, and `CartNames` builds again at its own version. A
   projection that listens to cart events only (an `EventsListener`) keeps its build.
4. **You ask for it**, with `RebuildProjection` (next section).

At most two builds run at once (`buildsAtOnce`); the others wait for their turn. Among those that
wait, the one with the highest `priority` goes first, and equal ones go in the order they asked.
Give one to a projection that others, or your users, wait for, such as the one that decides who may
see what: `projections.start[CartNames]("e10-cart-names", version, "cartNames", priority = 1) { ... }`.
The default is 0. A build that already runs is never interrupted for it.

### Holding builds until the store is ready

Right after an upgrade, a big store may not be ready for builds yet: until its aggregates have their
index by type and its events their index by aggregate and version (the online jobs of
[chapter 18](18-production.md)), every page a build reads is slow: about 100 ms instead of 1 ms for a
page of aggregates of a million. You can tell full builds to wait for the store:

```scala
val projections = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry,
  contexts, holdBuilds = Some(BuildHold.untilStoreReady(eventStore))))
```

Every 30 seconds (`checkEvery`) while a build waits, the hold asks the store
(`eventStore.buildReadiness()`: the index `aggregates_own_type_idx` valid, and the index of the events
by aggregate and version; its `ready` is the plain yes or no). Once it is ready, the waiting builds start in the
order they asked, and the hold is over. Meanwhile:

- `GetBuilds` answers `Builds(..., heldBy = Some(reason))` and `GetBuildStatus` answers phase
  `Waiting` with the same `heldBy`; the gauge `reactivecqrs.builds.held` counts the builds held, and
  one log line says when the hold starts and one when it ends.
- The active build serves as usual. Under `ServeLive` it keeps taking live events; under `ServeStale`
  it stays as it is until the new build is done, so a long hold keeps it stale longer. A new
  projection's first build is what serves, so it serves nothing until the hold is over.
- Targeted rebuilds (`RebuildAggregates`) are not held: they read only the aggregates they need.

`BuildHold(heldBy, checkEvery)` takes any check of your own (a function that answers why builds must
wait, or `None`). By default nothing is held. In a cluster every node asks the same database, so
they all agree.

## Asking for a rebuild

Fixed a bug in a listener without changing anything else? Ask for a fresh build of the same
version:

<!-- snippet: e10/RebuildSpec.scala#rebuild -->
```scala
val started = cartNames ? RebuildProjection
// answers RebuildStarted(2): build 2 of version 1, in tables with the suffix "_v1_b2"
```

The same dance follows: build 2 fills from the store while build 1 serves, then the switch and the
drop. While a build or a targeted rebuild is already running, the supervisor answers
`RebuildRefused(reason)` instead. A targeted rebuild that keeps failing is no obstacle: the new build
reads everything again, so it does away with it.

> **Tip:** a rebuild can also be the quickest cure for a projection that fell far behind, say after
> a long outage: a build reads the store a thousand events at a time, while catching up through the
> event bus and the outbox goes aggregate by aggregate (`docs/SCALING.md`, sections 4 and 5).

## A build that will not switch

A build replaces the active one only when it has no failed subscription. If a listener fails on
some cart during the build (chapter 9 explains failures), the build waits: the supervisor logs a
warning, `GetBuilds` answers `waitsFor = Some(FailedRecords(...))`, and the supervisor looks again
every 30 seconds. The active build serves as usual meanwhile.

To reach the build in progress, wrap your message in `ToBuildInProgress`. The supervisor forwards it
to the build instead of the active one:

<!-- snippet: e10/RebuildSpec.scala#toBuild -->
```scala
import io.reactivecqrs.core.projection.{GetProjectionStatus, RetryAllFailedSubscriptions, SkipFailedVersion}

cartNames ? ToBuildInProgress(GetProjectionStatus)          // the build's ProjectionStatus
cartNames ? ToBuildInProgress(RetryAllFailedSubscriptions)  // FailedSubscriptionsRetried(count)
cartNames ? ToBuildInProgress(SkipFailedVersion(cartId))    // FailedSubscriptionsHandled(cartId, count)
```

Once the failures are retried or skipped, the build switches at its next look. With no build
running, the answer is `RebuildRefused("no build is running")`.

### A cart the build cannot read

The hardest case: a cart whose history your code cannot replay any more. Your event handler throws
on one of its old events, or an event cannot be read at all. A build needs every cart's state, so it
records the failure ("the aggregate cannot be restored: ...", with the cause), leaves the cart out,
goes on with the others, and then waits for you, like any build with failures. It also writes the cart
into the records of carts that cannot be restored, with the event it failed at
(`eventStore.restoreFailures()`, [chapter 18](18-production.md)). Retrying does not help until
something changes; three things can:

- **You fix the handler** and deploy: `RetryAllFailedSubscriptions` through `ToBuildInProgress`, and
  the build applies the cart and switches.
- **You remove the cart** (chapter 18 shows how) and retry: a cart that no longer exists clears its
  failure, and the build switches.
- **You skip the whole cart in this build**, at any phase of it, even while the bulk pass runs:

```scala
import io.reactivecqrs.core.projection.SkipAggregate

cartNames ? ToBuildInProgress(SkipAggregate(cartId))  // AggregateSkipped(cartId, upTo, subscriptions)
cartNames ? SkipAggregate(cartId)                     // the same, in the active build
```

Skipping marks every version of the cart, up to the one stored, as applied in that build, without
applying anything, and clears its failures; the build then switches without the cart's documents.
Its record says "skipped". `SkipFailedVersion` still skips one failed version at a time.

One more kind: a cart whose stored versions have a hole (version 26 deleted by hand, say). The build
fails it with "versions from 26 to 26 are missing from the store"; skip the hole alone with
`SkipFailedVersion(cartId, pastMissing = true)`, and the versions after it are applied
([chapter 18](18-production.md), "Versions missing from the store").

## Repairing a few aggregates: targeted rebuilds

Sometimes one page of a catalogue has a typo. You reprint that page, not the whole catalogue. A
**targeted rebuild** does the same for a read model: it rebuilds, in place, what the active build
made from one aggregate, one aggregate type or one organization, and leaves everything else alone.

First, the projection has to know how to clear what it made from a target. `CartNames` overrides
`clearForRebuild`:

<!-- snippet: e10/CartNames.scala#clear -->
```scala
override protected def clearForRebuild(target: RebuildTarget)(implicit session: DBSession): Unit = target match {
  case RebuildTarget.OneAggregate(id) => store.removeDocument(id.asLong)
  case RebuildTarget.OneSpace(space)  => store.clearSpace(space.asLong)
  case RebuildTarget.OneType(_)       => store.clearAllData() // CartNames receives carts only
}
```

Then ask the supervisor, for one cart,

<!-- snippet: e10/RebuildSpec.scala#oneCart -->
```scala
val one = cartNames ? RebuildAggregates(RebuildTarget.OneAggregate(cartId))
// answers AggregatesRebuilt(RebuildTarget.OneAggregate(cartId), 1)
```

for every cart,

<!-- snippet: e10/RebuildSpec.scala#everyCart -->
```scala
import io.reactivecqrs.api.AggregateType

val everyCart = cartNames ? RebuildAggregates(RebuildTarget.OneType(AggregateType.of[ShoppingCart]))
```

or for every cart of one organization (chapter 16), one rebuild at a time:

<!-- snippet: e10/RebuildSpec.scala#organization -->
```scala
import io.reactivecqrs.api.id.SpaceId

val organization = cartNames ? RebuildAggregates(RebuildTarget.OneSpace(SpaceId(7)))
```

What happens:

1. The supervisor writes the target down in the registry, so a rebuild cut short by a stop runs
   again at the next start.
2. The active build applies the deliveries it already took, lists the target's aggregates and, in
   one transaction, calls your `clearForRebuild` and forgets how far it got with those aggregates.
3. A builder reads their events from the store, in the order they were committed, and gives them to
   the projection again. The projection keeps serving, and keeps taking live events, meanwhile.
4. The answer is `AggregatesRebuilt(target, count)`, with the number of aggregates rebuilt.

Between steps 2 and 4, queries about the target find its documents missing or half rebuilt.

E10 repairs one cart this way, after a hand-written SQL fix gone wrong overwrote its name in the
active build's table:

<!-- snippet: e10/RebuildSetup.scala#repair -->
```scala
def repair(shop: Shop, cartId: AggregateId)(implicit timeout: Timeout): AggregatesRebuilt =
  Await.result(shop.cartNames ? RebuildAggregates(RebuildTarget.OneAggregate(cartId)), timeout.duration) match {
    case rebuilt: AggregatesRebuilt => rebuilt // AggregatesRebuilt(OneAggregate(cartId), 1)
    case refused => throw new IllegalStateException("Not rebuilt: " + refused)
  }
```

Work in progress does not refuse it. Another targeted rebuild that runs makes it wait its turn. The
rebuild of a whole type or organization also waits while two other projections do such work
(`repairsAtOnce`), smaller work first; the rebuild of one cart never does. A build in progress does it too, once it has caught up and before it replaces the active build: its
bulk pass may have read the target's events before they changed. You get the answer once the active
build is done; the build in progress does its part before it serves. The supervisor keeps the
waiting rebuilds in the registry, so a stop loses none: they run again at the next start.

The supervisor answers `RebuildRefused(reason)` instead when:

- the projection does not implement `clearForRebuild` (the reason says so);
- the target is not of an aggregate type the projection receives;
- the target is an organization, and some aggregates of the projection's types do not know their
  organization yet. Aggregates stored by older versions of the library may lack it;
  `backfillSpaces` fixes that, once (chapter 16);
- your `clearForRebuild` threw an exception. Step 2 is one transaction, so nothing was cleared and the
  target keeps its documents. Fix the cause and ask again.

If it was the database that refused step 2 (no connection, a lock), nothing was cleared either, and the
supervisor tries again every 10 seconds by itself; `activeWork` shows the failure meanwhile. In a build in
progress it tries again after any failure, and the build does not serve before it succeeds.

> **Warning:** clear exactly what the target's aggregates produced. Clear less, and stale data stays
> behind. Clear more, and it is gone for good: the rebuild gives back only the target's events.
> `clearAllData()` for `OneType` is right in `CartNames` only because it receives a single type.

> **Tip:** an ask has a timeout, and rebuilding every cart takes far longer than rebuilding one. Give
> the ask a timeout to match, or send the message from an actor that waits for the answer. A
> timed-out ask does not stop the rebuild.

## What stays unmanaged: side effects

Some subscribers are not read models at all: one that sends a welcome e-mail when a cart is created,
one that sends a command to another aggregate. Rebuilding those would be a small disaster: every
e-mail ever sent would go out again.

Keep them as plain projections, created and registered the way chapter 8 shows, not through
`Projections`. The library never rebuilds them: a build delivers events only to the build it
fills. Where to draw the line:

- the side effect **is** the subscriber's job: keep it unmanaged;
- the side effect is a small extra of a read model (a push update to a screen): manage the read
  model, and guard the extra with `if (!rebuilding)`.

## Retiring a projection

Removed a projection from the code? Its builds' tables and bookkeeping stay in the database until
you retire it, including its failure records, which would otherwise hold up permanent deletes of
the aggregates they name. Call this when the application starts:

<!-- snippet: e10/RebuildSpec.scala#retire -->
```scala
projections.retire("e10-cart-names")
```

It drops every build of the projection and forgets the name. In a cluster in the middle of a rolling
upgrade, it waits until every node runs the new version (chapter 17).

## Two checks on restart

Give each build exclusive table and sequence names. PostgreSQL treats unquoted
`Notes_v1` and `notes_v1` as the same name. When an older registry has duplicate
claims, startup logs a warning. A conflicting claim names both builds. Check the
actual owners before repairing the registry. The next startup retries the unique index.

If a context version changed while a build was interrupted, a projection using its
state starts a fresh build. An events-only listener does not trigger this. If the
registry prevents a replacement, a separate active build keeps serving. Check the
error log and restart after correcting the cause.

## How long it takes

A build reads every event of the types the projection listens to. Measured on one machine (the
bench's `d96-after` run of 27/10/2026: Windows 10, 12 CPU threads, Java 25 with a 2 GB heap,
PostgreSQL 17.4 on the same machine): two new managed projections over 500 000 events of 10 000
aggregates were both built and switched about 87 seconds after the system started. The events-based
one, which writes a document for every event, took 5 749 events per second, and the heap peaked at
211 MB. That is one run on one machine: good for orientation, not a promise for yours.

From that rate, `docs/SCALING.md` estimates about 4.8 hours to rebuild an events-based projection
over 100 million events (estimated, not measured). A rebuild costs time and database load, not
downtime: the active build serves throughout.

Better than anybody's measurement is your own last build. The registry keeps one line for every build
that took over: `registry.history("e10-cart-names")` answers with how many aggregates each read and how
long it worked, the newest first. [Chapter 21](21-rebuilds-and-repairs.md) plans the next release with it.

Things that help:

- **A build reads on several threads.** `BuilderSettings(restoreThreads = 4)`, the default, reads
  four aggregates of a type at once, their events and states, on threads of the build's own; the
  projection still gets them in the same order and chunks. An aggregate with a very long history holds up
  only its own thread; the others read on. Each thread holds a database connection
  while it reads, so size the connection pool for `buildsAtOnce` × `restoreThreads` on top of your
  live work ([chapter 18](18-production.md), step 1). The projection applies the chunks one at a time.
  When an aggregate is not read within `BuilderSettings.restoreTimeout` (2 minutes), the build names it in
  the log and in its status and reads it again, waiting twice as long each time. So a dead connection
  does not stop a build, and neither does a very long history. Set `socketTimeout` in the JDBC URL as well:
  it ends the read that was given up.
- **State-only projections do less work.** When every listener of a projection is an
  `AggregateListener`, as in `CartNames`, the build skips the history: it hands over each
  aggregate's final state, once.
- **Each aggregate is read once, or a part at a time.** An aggregate whose events fit one chunk is
  read once, its events and its state together. A longer one gets its state first, then its events
  a chunk at a time, as the projection takes them: a build holds a few chunks of an aggregate, never
  its whole history.
- **Snapshots help builds too.** A state read on its own (a state-only projection, or an aggregate
  longer than a chunk) comes from the aggregate's snapshot (chapter 13) and the events after it.
- **Two builds at a time** (`buildsAtOnce = 2`) is the default and the recommendation: every build
  reads the store and writes tables of its own.
- **Large events?** `ProjectionsSettings(..., builder = BuilderSettings(pageSize = ..., chunkEvents
  = ...))` sets how many aggregates a build reads at once and how many events it applies at once:
  1 000 each by default, and at most 64 MB of events and states per page and 16 MB per chunk. A single
  event or state larger than a chunk goes in a chunk of its own.
  `BuilderSettings` lives in `io.reactivecqrs.core.rebuild.ProjectionBuilder`.

> **Under the hood:** a build has three phases. The bulk pass reads the projection's types in the
> order of its listeners, a page of a type's aggregates at a time, and each aggregate's events (or,
> for a state listener, its final state) on several threads; it applies them in chunks of up to
> 1 000 events, one transaction each, two chunks in flight. Meanwhile the new build acknowledges the
> bus's deliveries without applying them, as their events are in the store. Then it goes live and
> applies the bus's deliveries. Last, a reconciliation compares every aggregate's version with the
> build's and delivers what is missing: the events stored after the pass read the aggregate. The
> position (a type and an aggregate) is saved after every chunk, so a resumed build repeats at most
> the chunks in flight, which the subscription versions make harmless (D57, D58, D60–D63, D70, D96). The full story is
> in [ARCHITECTURE.md, section 8](../ARCHITECTURE.md) and [the M4 design](../design/M4-rebuild.md).

## What you learned

- Start a read model with `projections.start[P](name, version, actorName) { build => ... }`, and
  use the returned supervisor for queries and in `RegisterSubscribers`.
- Every build has tables of its own, named through the build (`build.documentStore(table)`).
- Raising the version builds the new version from the event store while the old one serves, then
  switches in one update and drops the old tables; `whileBuilding` says what the old build does
  meanwhile.
- `RebuildProjection`, `GetBuilds`, `GetBuildStatus` and `ToBuildInProgress` start, watch and
  unblock builds: `retrying` says what failed, `waitsFor` what the build waits for.
- `RebuildAggregates` repairs one aggregate, type or organization in place, through your
  `clearForRebuild`.
- A projection depends on each aggregate's own order and on the order of its `listeners`' types,
  never on the order of aggregates.
- Subscribers whose job is a side effect stay unmanaged, and are never rebuilt.

For the life of a build step by step, what can stop it at each step, planning a rebuild on a large store, and
stored data that does not fit, see [chapter 21](21-rebuilds-and-repairs.md).

Next: [chapter 11](11-subscribable-projections.md) pushes live updates from your projections to the
screens that watch them.
