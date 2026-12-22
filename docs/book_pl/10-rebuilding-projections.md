# Rozdział 10. Przebudowa projekcji bez przestojów

Pod koniec tego rozdziału będziesz umieć wypuścić nową wersję projekcji, poprawić w niej błąd albo
dodać zupełnie nowy model odczytu, zbudowany z wieloletniej historii zdarzeń, a stary model odczytu
przez cały ten czas będzie odpowiadał na zapytania. Naprawisz też dokument jednego koszyka, nie
ruszając reszty. Ta sztuczka to *projekcja zarządzana*, a kosztuje cię mniej więcej dziesięć linijek
kodu, który wszystko ze sobą spina.

---

## Po co w ogóle przebudowywać?

Pamiętasz bank z rozdziału 1? Księga zapisuje każdą transakcję, a podsumowanie w twojej aplikacji
bankowej jest jej projekcją. Pewnego dnia bank postanawia, że podsumowanie ma pokazywać także sumy
miesięczne. Nikt nie prosi klientów, żeby jeszcze raz wpisali swoje transakcje. Bank czyta księgę od
pierwszej linijki i pisze nowe podsumowanie.

Tego samego zechcesz dla swoich modeli odczytu, i to z całkiem codziennych powodów:

- **Nowa wersja.** Lista koszyków ma pokazywać nazwy wielkimi literami albo liczbę pozycji obok
  każdej nazwy.
- **Poprawka błędu.** Listener przez miesiące zapisywał błędne dane. Poprawiasz kod, a błędne wiersze
  trzeba zapisać od nowa.
- **Nowy model odczytu.** Projekcja dodana dzisiaj musi wiedzieć o koszykach utworzonych w zeszłym
  roku. Zwykła projekcja (rozdział 8) usłyszy o starym koszyku dopiero wtedy, gdy ten znów się
  zmieni.
- **Zmieniony agregat.** Zmieniasz sposób, w jaki zdarzenia koszyka budują jego stan, i podnosisz
  `version` kontekstu. Modele odczytu zrobione ze stanów trzeba zrobić od nowa.
- **Naprawa.** Jeden dokument się zepsuł (powiedzmy, że ręczna poprawka w SQL-u poszła nie tak) i
  chcesz zapisać od nowa tylko jego, z jego zdarzeń.

## Sklep obok

Przebudowa modelu odczytu w miejscu ma brzydką stronę: gdy opróżniasz jego tabele i wypełniasz je od
nowa, każdy, kto akurat zapyta, dostaje pół odpowiedzi. Dlatego ReactiveCQRS nie przebudowuje w
miejscu.

Wyobraź sobie sklep, który potrzebuje nowych półek. Zamiast zamykać go na tydzień, urządzasz pusty
lokal obok i zaopatrujesz go według ewidencji magazynowej, a stary sklep w tym czasie dalej sprzedaje.
Gdy nowy jest gotowy, przewieszasz szyld nad jego drzwi. Klienci nigdy nie trafiają na zamknięte
drzwi.

Tak właśnie działa **projekcja zarządzana**:

```
                                ┌── build 1 (version 1), tables *_v1 ── answers queries, takes live events
you ── queries ──▶ supervisor ──┤
                                └── build 2 (version 2), tables *_v2 ── filled from the event store
```

- **Budowa** (*build*) to jedna kopia projekcji, z własnymi tabelami. Budowy są numerowane: 1, 2,
  3...
- **Aktywna budowa** odpowiada na zapytania. **Budowa w toku** jest właśnie wypełniana z magazynu
  zdarzeń.
- **Nadzorca** (*supervisor*) to aktor, z którym rozmawiasz. Prowadzi budowy, przekazuje twoje
  zapytania aktywnej i przełącza na nową, gdy ta nadrobi zaległości: jedna aktualizacja w bazie
  danych i szyld przewieszony.
- **Rejestr** to kilka tabel, w których biblioteka pamięta dla każdej projekcji jej aktywną budowę i
  budowę w toku.

Po przełączeniu tabele starej budowy zostają usunięte. Nie piszesz ani linijki tej księgowości.

## Przygotowanie projekcji zarządzanych

Pod zarząd weźmiemy projekcję nazw koszyków z przykładu E10, opartą na koszykach przykładu E1 z
rozdziału 2. Trzyma ona jeden dokument na koszyk, a w nim nazwę koszyka. Umie też zapisywać nazwy
wielkimi literami, czym zajmie się jej wersja 2, a `clearForRebuild` na samym dole przyda się przy
przebudowach celowanych pod koniec rozdziału:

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

W listenerze nie ma nic, czego nie znasz z rozdziału 8. Zmienia się sposób uruchomienia. Cztery
kroki, wszystkie tutaj:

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

1. **Rejestr**, tworzony raz, przy starcie aplikacji: kilka tabel, w których biblioteka pamięta
   budowy każdej projekcji.
2. **Jeden obiekt `Projections`** na system aktorów. To on prowadzi wszystkie projekcje zarządzane.
   `eventStore` to miejsce, z którego budowy czytają zdarzenia, a `subscriptions` to stan
   subskrypcji, którego twoje projekcje już używają (rozdział 8). `contexts` wymienia konteksty
   agregatów, których *stany* dostają twoje projekcje zarządzane: `CartNames` słucha stanów koszyków,
   więc trafia tu kontekst koszyka. Trzy kolejne parametry mają wartości domyślne: `builder` (jak
   budowa czyta, `BuilderSettings()`), `buildsAtOnce = 2` oraz `restartAfter = 10.seconds` (ile
   nadzorca czeka, zanim spróbuje ponownie, gdy coś zawiodło).
3. **Projekcja, uruchamiana przez niego.** Czytaj od lewej do prawej: klasa projekcji, jej **nazwa**
   (`"e10-cart-names"`), jej **wersja** (`version`: 1 w pierwszym wydaniu), nazwa aktora jej
   nadzorcy (`"cartNames"`) i funkcja, która tworzy jedną instancję projekcji dla danej budowy.
   Funkcja pyta budowę o nazwę tabeli: `build.documentStore("e10_cart_names")` daje
   `e10_cart_names_v1` dla pierwszej budowy wersji 1, a magazyn dokumentów robi z tego tabelę
   `projection_e10_cart_names_v1`. Funkcja mówi też instancji, na podstawie wersji budowy, czy ma
   pisać wielkimi literami.
4. **Nadzorca wszędzie tam, gdzie byłaby projekcja**: rejestrujesz go w szynie zdarzeń (razem z
   pozostałymi subskrybentami, w jednym komunikacie) i to do niego wysyłasz zapytania:

   ```scala
   val name: Future[Option[String]] = (cartNames ? GetCartName(cartId)).mapTo[Option[String]]
   ```

Przy pierwszym uruchomieniu rejestr nie zna jeszcze `e10-cart-names`, więc nadzorca zaczyna budowę 1
i wypełnia ją wszystkimi koszykami, które już są w magazynie. Innej budowy nie ma, więc budowa 1 od
początku odpowiada na zapytania tym, co już ma. Gdy nadrobi zaległości, po prostu pracuje dalej na
zdarzeniach na żywo. Od tej chwili rejestr mówi: `e10-cart-names`, aktywna budowa 1, wersja 1.

> **Pamiętaj:** nazwa to tożsamość projekcji w bazie danych. Żeby zmienić projekcję, zmień jej
> wersję, a nazwę zostaw.

> **Ostrzeżenie:** każdy magazyn twórz wewnątrz funkcji, a każdą tabelę nazywaj przez budowę:
> `build.documentStore(table)` dla magazynu dokumentów, `build.table(name)` i `build.sequence(name)`
> dla własnych tabel i sekwencji. Wtedy dwie budowy nigdy nie dzielą tabeli, a usuwana budowa zabiera
> ze sobą wszystkie swoje tabele. Magazyn czy pamięć podręczna, utworzone raz, poza funkcją, byłyby
> wspólne dla dwóch budów i pomieszałyby ich dokumenty.

> **Wskazówka:** nazwy tabel trzymaj krótkie. Mogą zawierać tylko litery, cyfry i podkreślenia;
> budowa dokleja przyrostek w rodzaju `_v3_b4`, magazyn dokumentów dodaje z przodu `projection_`, a
> PostgreSQL pozwala na 63 znaki. Jeśli pełna nazwa magazynu byłaby dłuższa, jego tworzenie kończy się
> błędem.

Przy okazji: projekcje zarządzane nie potrzebują `.withDispatcher(BlockingDispatcher.projections)`. Nadzorca
sam tworzy za ciebie każdą instancję na dispatcherze projekcji.

## Wypuszczamy nową wersję

Powiedzmy, że sklep chce mieć nazwy koszyków wielkimi literami. E10 jest na to gotowy: `CartNames`
pisze wielkimi literami, gdy `capitals` jest prawdą, a funkcja tworząca instancję ustawia tę flagę na
podstawie wersji budowy (`capitals = build.version >= 2`). Całe wydanie wygląda więc tak:

1. Podnieś wersję w `start` z 1 na 2. (Bez flagi z E10 trzeba by zmienić listener tak, żeby
   zapisywał `c.name.toUpperCase`, i podnieść wersję.)
2. Wdróż i uruchom aplikację.

To wszystko, co robisz. A oto, co dzieje się dalej:

- Nadzorca czyta rejestr: aktywna budowa jest w wersji 1, a kod w wersji 2. Zaczyna więc budowę 2, z
  własnymi tabelami (`projection_e10_cart_names_v2`).
- Budowa 1 dalej odpowiada na zapytania.
- Budowniczy (*builder*) czyta koszyki z magazynu zdarzeń i podaje je budowie 2, po wiele naraz,
  jedna transakcja na porcję.
- Gdy budowa 2 ma już każde zdarzenie, rejestr przełącza się w jednej aktualizacji. Od tej chwili
  odpowiada budowa 2.
- Budowa 1 odłącza się od szyny zdarzeń i zatrzymuje; jej tabele, wersje subskrypcji i zapisy o
  błędach są usuwane w tle, a budowa 2 w tym czasie odpowiada. Nieudane usunięcie (bo na przykład czyjś
  raport trzyma blokadę na tabeli) jest ponawiane co 10 minut (`dropRetryAfter`).

E10 uruchamia oba wydania, każde we własnym systemie aktorów, bo ponowne wdrożenie też uruchamia
aplikację od nowa; `RebuildSpec` sprawdza, że wersja 1 podawała nazwy tak, jak je wpisano, a wersja 2
podaje je wielkimi literami.

Wszystko widać w logu. Dla naszej projekcji wygląda to tak (pozostałe linie pominięte):

```
Projection e10-cart-names serves build 1 (version 1), builds 2 (version 2)
Projection projection:e10-cart-names_v2 is live; reconciling it with the store
Projection e10-cart-names switched to build 2 (version 2)
Projection e10-cart-names: build 1 is dropped
```

Możesz też zapytać nadzorcę. Na `GetBuilds` odpowiada on obiektem `Builds`: to `name`, `active`,
`building`, `caughtUp` i kilka pól, które poznasz niżej:

<!-- snippet: e10/RebuildSpec.scala#getBuilds -->
```scala
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._

val builds = (cartNames ? GetBuilds).mapTo[Builds]
// while it builds:  active = build 1, building = build 2
// after the switch: active = build 2, building = None
```

`active` i `building` to rekordy `BuildRecord`: `number` budowy, jej `version`, przyrostek jej tabel
`suffix` (`"_v2"`) oraz nazwa `subscriber`, pod którą zapisywane są wersje jej subskrypcji
(`"projection:e10-cart-names_v2"`). `caughtUp` jest prawdą, gdy budowa w toku ma już każde zdarzenie;
zastępuje ona aktywną budowę, gdy tylko nie ma żadnej nieudanej subskrypcji (więcej o tym niżej).
`position` w rekordzie budowy w toku to miejsce, w którym budowa ostatnio zapisała swoje postępy. E10
czeka na przełączenie, pytając o budowy, aż odpowiada już tylko nowa wersja:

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

Żeby podejrzeć budowę przy pracy, wyślij temu samemu nadzorcy `GetBuildStatus`:

<!-- snippet: e10/RebuildSpec.scala#buildStatus -->
```scala
import io.reactivecqrs.core.rebuild.ProjectionBuilder.{BuildStatus, GetBuildStatus}

val buildStatus = (cartNames ? GetBuildStatus).mapTo[BuildStatus]
// BuildStatus("Bulk", 182044, 91000, 0, 0, 0): reading the store, 91 000 events sent so far
```

Faza (`phase`) przechodzi przez `Bulk` (czytanie magazynu), `GoingLive` i `Reconciling` (dołączanie
do zdarzeń na żywo), a na końcu `CaughtUp`. W fazie `Bulk` `typeIndex` mówi, który z typów projekcji
(`types`) budowa czyta (licząc od 0, w kolejności jej listenerów), a `position` ostatni agregat tego
typu, do którego doszła. Nadzorca odpowiada od razu tym, co budowniczy zgłosił
ostatnio (po każdej porcji i co 2 sekundy; `reportedAt` mówi kiedy), więc budowniczy zajęty długim
odczytem nigdy nie każe ci czekać. Trzy kolejne liczby mówią, na co poszedł czas budowy:
`readingMillis` (czytanie stron agregatów oraz tego, co czytają luki i uzgadnianie), `replayingMillis`
(czytanie zdarzeń każdego agregatu i odtwarzanie stanów, na wątkach budowy) oraz `waitingMillis`
(czekanie, aż projekcja nałoży swoje porcje). Budowę, która głównie czeka, ogranicza praca samej
projekcji; tę, która głównie odtwarza, czytanie magazynu i obsługa zdarzeń agregatów. Gdy żaden budowniczy nie pracuje, nadzorca odpowiada
`Waiting` (budowa czeka na swoją kolej, na restart po błędzie albo, już dogoniwszy magazyn, na coś, co
nie pozwala jej przejąć obsługi), `Starting` (sama projekcja startuje albo startuje ponownie, bo jej
instancja się zatrzymała) lub `NoBuild`. Pozostałe liczby
to: wysłane zdarzenia, wypełnione luki, agregaty przekazane do dostarczania na żywo i zdarzenia,
których nie udało się odczytać.

Stan odpowiada też na dwa pytania, które każdy zadaje, gdy długa budowa trwa:

- **Jak daleko jest?** `aggregatesRead` z `aggregatesTotal`: ile agregatów typów projekcji budowa
  przeczytała, z tych, które ma przeczytać. Liczą się przez wszystkie typy razem, więc udział tylko
  rośnie, a budowa, która ruszyła dalej po zatrzymaniu, liczy to, co przeczytała przed nim.
  Uzgadnianie przechodzi po agregatach jeszcze raz, więc w fazie `Reconciling` obie liczby zaczynają
  od nowa. Dopóki magazyn ich nie policzy, obie wynoszą 0.
- **Czy się rusza?** `lastProgressAt` mówi, kiedy projekcja ostatnio nałożyła porcję albo budowniczy
  ostatnio przeczytał stronę. Gdy coś się nie udaje i jest samo ponawiane, `retrying` mówi co, a
  `retryingSince` od kiedy: `the store could not be read: ...`, `the projection could not apply a
  chunk: ...` albo, w fazie `Waiting`, że budowniczy lub instancja budowy zatrzymali się i ruszą
  ponownie. `retryingKind` jest ustawione, gdy to baza danych odmawia (`NO_CONNECTION`, `LOCK` i tak
  dalej). W fazie `Starting` `retrying` mówi, dlaczego nie startuje własna instancja projekcji. Gdy budowa
  znów idzie, jest puste.

Stan ze starym `lastProgressAt` i pustym `retrying` oznacza więc jeden długi krok, zwykle twoją
projekcję nakładającą porcję; stan z ustawionym `retrying` oznacza, że coś się nie udało, i mówi co.

### Na co czeka budowa

Budowa może też stać, choć nic złego się nie dzieje, jak samochód na czerwonym świetle. `GetBuilds` mówi
wtedy, które to światło (`waitsFor`) i od kiedy się świeci (`waitsSince`):

| `waitsFor` | Na co czeka budowa | Co robisz |
|---|---|---|
| `Turn` | na swoją kolej: działa już tyle budów, ile może naraz | nic |
| `Hold(why)` | aż magazyn będzie gotowy na budowy („Wstrzymanie budów” niżej) | nic |
| `FailedRecords(failed, retrying, database)` | ma już każde zdarzenie, ale `failed` subskrypcji się poddało; `retrying` kolejnych ponawia się samo | ponawiasz albo pomijasz te nieudane („Budowa, która nie chce się przełączyć” niżej) |
| `TargetedRebuilds(count, failure)` | ma już każde zdarzenie; najpierw wykonują się w niej przebudowy celowane, o które poproszono w międzyczasie | nic; `failure` mówi, czym skończyła się ostatnia próba bieżącej, jeśli się nie udała |
| `BusConfirmation(nodes)` | aż szyny zdarzeń tych węzłów potwierdzą, że wysyłają jej zdarzenia; są pytane ponownie | restartujesz węzeł, który nie znika z listy |
| `ChangedRegistry` | inny proces zmienił pod nią rejestr | restartujesz aplikację |
| `MissingContext(types)` | na kontekst agregatu, którego brakuje w `ProjectionsSettings.contexts` | dodajesz go i wdrażasz |

Ta sama odpowiedź mówi, co budowa obsługująca zapytania robi jeszcze we własnych tabelach (`activeWork`:
przebudowa celowana albo nadrabianie zaległości po porzuconej budowie) oraz które tabele zostały w bazie
danych, choć nikt ich nie potrzebuje, i dlaczego (`notDropped`). Projekcja jest aktualna, gdy `building` i
`activeWork` są puste; tabele czekające na usunięcie zajmują tylko miejsce na dysku.

> **Wskazówka:** to typy, a nie teksty, a ich listy są zamknięte. Pokaż każdy własnymi słowami, w języku
> swoich użytkowników, używając `match`: gdy nowa wersja biblioteki doda kolejny, powie ci o tym
> kompilator.

> **Pamiętaj:** przerwana budowa (gdy zatrzymujesz aplikację albo ta pada) przy następnym starcie
> rusza dalej od miejsca, w którym była; nie zaczyna od nowa. Ale jeśli wdrożysz wersję 3, gdy wersja
> 2 wciąż się buduje, w połowie zbudowana wersja 2 trafia do kosza: zamiast niej buduje się wersja 3.

## Co w tym czasie robi stara budowa

Gdy buduje się wersja 2, na zapytania odpowiadają tabele wersji 1. Ale *kodu* wersji 1 już nie ma:
wdrożona jest wersja 2. Co więc ze zdarzeniami, które przychodzą w międzyczasie? Wybór należy do
ciebie, a decyduje o nim parametr `whileBuilding` metody `start`:

- **`ServeLive`** (domyślnie): aktywna budowa dalej nanosi zdarzenia na żywo na swoje stare tabele,
  już nowym kodem. Zapytania widzą świeże dane, a zapytania czekające, aż pojawi się dokument
  (rozdział 8), dostają odpowiedź. Wybierz tę opcję, gdy nowy kod potrafi pracować na starych
  dokumentach, tak jak wersja z wielkimi literami: obie wersje przechowują `String`.
- **`ServeStale`**: aktywna budowa odpowiada ze swoich tabel w takim stanie, w jakim są, i aż do
  przełączenia nie przyjmuje żadnych zdarzeń. Wybierz tę opcję, gdy nowy kod nie umie pracować na
  starych dokumentach. Powiedzmy, że wersja 3 przechowuje `CartSummary(name, itemsCount)` zamiast
  `String`: kod wersji 3 nie przeczyta wierszy wersji 2. Obowiązuje to przy każdej budowie: tej,
  którą zaczyna nowa wersja, i tej, o którą prosisz przez `RebuildProjection`, gdy aplikacja działa.

```scala
projections.start[CartNames]("e10-cart-names", 3, "cartNames", whileBuilding = ServeStale) { build => ... }
```

Obie wartości znajdziesz w `io.reactivecqrs.core.rebuild.ProjectionSupervisor`.

> **Ostrzeżenie:** przy `ServeStale` aktywna budowa nie przyjmuje zdarzeń, dopóki buduje się nowa. Jeśli
> przed przełączeniem wrócisz do starszego kodu, nowa budowa zostanie porzucona, a aktywna znów obsłuży
> zdarzenia na żywo. Sama nadrobi wtedy to, co zatwierdzono w międzyczasie, przez uzgadnianie każdego
> agregatu swoich typów; dopóki ono trwa, agregat zmieniony w międzyczasie może być jeszcze podawany w
> starej postaci. Nie musisz niczego wysyłać. Nadrabianie jest zapisane, więc ruszy ponownie, jeśli
> aplikacja zatrzyma się przed jego końcem, a czyszczenie organizacji jest do tego czasu odrzucane.
> Agregat usunięty na dobre w międzyczasie znika z modelu odczytu tylko wtedy, gdy projekcja
> implementuje `clearForRebuild`. Bez tego dokumenty usuniętych agregatów zostają, więc projekcję trzeba
> zbudować ponownie: `activeWork` ma wtedy wartość `ReplacementRequired`, a `GetProblems`
> ([rozdział 18](18-production.md)) wymienia `READ_MODEL_NEEDS_REBUILD`. Wyślij `RebuildProjection`. Dopóki
> nowa budowa nie zacznie obsługiwać zapytań, czyszczenie organizacji jest odrzucane, także po restarcie.

> **Wskazówka:** funkcja dostaje budowę, a budowa zna własną wersję (`build.version`). Instancja
> zrobiona dla aktywnej budowy wersji 1 zachowuje się jak wersja 1, dopóki buduje się wersja 2.
> Właśnie to robi `capitals = build.version >= 2` z E10: przy `ServeLive` aktywna budowa wersji 1
> dalej zapisuje nazwy tak, jak je wpisano, w tabelach wersji 1.

> **Uwaga:** magazyny dokumentów aktywnej budowy zachowują indeksy, które mają ich tabele. Gdy wersja 2
> deklaruje nowy indeks, w tym unikalny, który dokumenty wersji 1 by naruszyły, dostają go tylko
> własne tabele wersji 2; wersja 1 obsługuje zapytania jak dotąd. Dla instancji starszej budowy
> `build.current` jest fałszywe.

## Co widzi projekcja w trakcie budowy

Budowa podaje twojej projekcji te same zdarzenia, w tej samej kolejności w obrębie agregatu, co
dostarczanie na żywo, razem ze zdarzeniami cofnięcia. Dlatego przebudowane tabele wychodzą takie same
jak tabele utrzymywane na żywo; `RebuildEquivalenceSpec` sprawdza to na losowych historiach. Trzy
rzeczy się jednak różnią, a projekcja potrafi je rozpoznać:

- **`rebuilding`** ma wartość `true`, gdy instancja jest budowana i jeszcze nie obsługuje zapytań, a
  także wtedy, gdy przebudowa celowana (niżej) podaje jej ponownie stare zdarzenia. Wszystko, co ma
  efekt uboczny, na przykład komunikat do innego aktora albo aktualizacja wypychana na ekran
  (rozdział 11), najpierw to sprawdza. `ManagedNotes` w `ProjectionsSpec` wypycha swoje aktualizacje
  tak:

  ```scala
  if (!rebuilding) sendUpdate[NoteLines](lines)
  ```

- **`onActivated()`** jest wywoływana raz, gdy zbudowana instancja zaczyna obsługiwać zapytania.
  Nadpisz ją, jeśli twoja projekcja ma wtedy coś do dokończenia.
- **Porcje.** Budowa zatwierdza wiele agregatów w jednej transakcji, a po zatrzymaniu wznawia pracę
  od ostatniej zapisanej porcji. Listener, który między wywołaniami trzyma stan w pamięci, poza
  swoimi tabelami, nie może na tym stanie polegać w trakcie budowy.
- **Kolejność agregatów.** Budowa dostarcza jeden typ agregatu naraz, w kolejności `listeners` twojej
  projekcji, i każdy agregat w całości, jego zdarzenia w kolejności wersji; agregaty jednego typu
  przychodzą w kolejności swoich identyfikatorów. Na żywo zdarzenia różnych agregatów przychodzą
  przemieszane, tak jak przyszły ich polecenia. Następna sekcja mówi, na czym projekcja może polegać.

### Nigdy nie polegaj na kolejności agregatów

Dostarczanie na żywo też nie porządkuje zdarzeń dwóch agregatów: właściciel każdego agregatu publikuje
swoje zdarzenia sam, na dowolnym węźle klastra, a dostarczenie, które się nie udało, przychodzi
później jeszcze raz. Dlatego projekcja może polegać tylko na dwóch kolejnościach:

- **na własnych zdarzeniach każdego agregatu, w kolejności wersji**, zawsze, na żywo i w budowie;
- **na kolejności typów swoich listenerów**, w budowie. Projekcja, która obsługując zamówienie, czyta
  dokument zapisany przez zdarzenia klienta, umieszcza listener klientów na początku:

  ```scala
  protected val listeners = List(
    EventsListener[Customer](customerChanged), // a build delivers every customer first
    EventsListener[Order](orderChanged))       // then every order, which finds its customer
  ```

Na żywo zamówienie wciąż może przyjść przed dokumentem swojego klienta: klient powstał chwilę
wcześniej na innym węźle. Dlatego listener zamówień musi poradzić sobie z klientem, którego jeszcze nie
znajduje, a listener klientów musi aktualizować zamówienia, które się do niego odwołują. A wartości,
która zależy od tego, kiedy zdarzenie jednego agregatu przyszło względem zdarzenia innego („nazwa
klienta w chwili zamówienia”), nie da się w ogóle przebudować: zapisz ją we własnym zdarzeniu
zamówienia, gdy zamówienie jest składane.

Zmiana kolejności `listeners` zmienia to, jak projekcja się przebudowuje, i nic cię o tym nie ostrzeże:
zachowaj kolejność, której potrzebuje listener danego typu, i wyjaśnij ją w komentarzu.

Projekcja nie może też polegać na tym, jak zgrupowane są zdarzenia agregatu. Na żywo dostarczenie
zwykle niesie zdarzenia jednego polecenia; budowa przekazuje naraz do 1 000 zdarzeń agregatu, ze
stanem po ostatnim z nich (rozdział 8: listener stanu widzi stan po całej paczce zdarzeń). Listener,
który zapisuje wiersz koszyka w organizacji koszyka, musi na przykład przenieść ten wiersz, gdy stan
wskazuje inną organizację (może to zrobić cofnięcie), a nie liczyć na to, że widział każdy stan po
drodze.

## Kiedy zaczyna się budowa?

Budowę uruchamiają cztery rzeczy:

1. **Nowa projekcja.** Pierwsze uruchomienie projekcji o nazwie, której rejestr nie zna, zaczyna jej
   budowę.
2. **Nowa wersja.** Wersja w kodzie różni się od wersji aktywnej budowy.
3. **Zmieniony kontekst.** Wersja (`version`) kontekstu agregatu, którego stany dostaje projekcja,
   różni się od tej, z którą zrobiono aktywną budowę. Podnieś `ShoppingCartContext.version`, a
   `CartNames` zbuduje się od nowa, w swojej własnej wersji. Projekcja, która słucha tylko zdarzeń
   koszyka (`EventsListener`), zachowuje swoją budowę.
4. **Prosisz o nią** przez `RebuildProjection` (następna sekcja).

Naraz działają najwyżej dwie budowy (`buildsAtOnce`); pozostałe czekają na swoją kolej. Spośród
czekających pierwsza rusza ta o najwyższym priorytecie (`priority`), a równe w kolejności zgłoszeń.
Nadaj go projekcji, na którą czekają inne albo użytkownicy, na przykład tej, która rozstrzyga, kto
co może zobaczyć: `projections.start[CartNames]("e10-cart-names", version, "cartNames", priority = 1) { ... }`.
Domyślnie 0. Budowa, która już działa, nie jest z tego powodu przerywana.

### Wstrzymanie budów, aż magazyn będzie gotowy

Tuż po aktualizacji duży magazyn może jeszcze nie być gotowy na budowy: dopóki jego agregaty nie mają
indeksu według typu, a zdarzenia indeksu według agregatu i wersji (zadania online z
[rozdziału 18](18-production.md)), każda strona, którą czyta budowa, jest wolna: około 100 ms zamiast
1 ms dla strony agregatów przy milionie agregatów. Możesz kazać pełnym budowom poczekać na magazyn:

```scala
val projections = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry,
  contexts, holdBuilds = Some(BuildHold.untilStoreReady(eventStore))))
```

Co 30 sekund (`checkEvery`), dopóki jakaś budowa czeka, wstrzymanie pyta magazyn
(`eventStore.buildReadiness()`: poprawny indeks `aggregates_own_type_idx` i indeks zdarzeń według
agregatu i wersji; jego `ready` daje samo „tak” albo „nie”). Gdy magazyn jest gotowy,
czekające budowy ruszają w kolejności, w jakiej prosiły, i wstrzymanie się kończy. W tym czasie:

- `GetBuilds` odpowiada `Builds(..., heldBy = Some(powód))`, a `GetBuildStatus` fazą `Waiting` z tym
  samym `heldBy`; wskaźnik `reactivecqrs.builds.held` liczy wstrzymane budowy, a w logu pojawia się
  jedna linia na początek wstrzymania i jedna na jego koniec.
- Aktywna budowa obsługuje zapytania jak zwykle. Przy `ServeLive` dalej przyjmuje zdarzenia na żywo;
  przy `ServeStale` zostaje taka, jaka jest, aż nowa budowa skończy, więc długie wstrzymanie dłużej
  trzyma ją nieaktualną. Pierwsza budowa nowej projekcji to ta, która obsługuje zapytania, więc do
  końca wstrzymania nie podaje nic.
- Przebudowy celowane (`RebuildAggregates`) nie są wstrzymywane: czytają tylko potrzebne im agregaty.

`BuildHold(heldBy, checkEvery)` przyjmuje też twoje własne sprawdzenie (funkcję, która mówi, dlaczego
budowy mają czekać, albo `None`). Domyślnie nic nie jest wstrzymywane. W klastrze każdy węzeł pyta tę
samą bazę, więc wszystkie się zgadzają.

## Prośba o przebudowę

Poprawka błędu w listenerze, bez żadnych innych zmian? Poproś o świeżą budowę tej samej wersji:

<!-- snippet: e10/RebuildSpec.scala#rebuild -->
```scala
val started = cartNames ? RebuildProjection
// answers RebuildStarted(2): build 2 of version 1, in tables with the suffix "_v1_b2"
```

Dalej ten sam taniec: budowa 2 wypełnia się z magazynu, a budowa 1 w tym czasie obsługuje zapytania;
potem przełączenie i usunięcie. Jeśli jakaś budowa albo przebudowa celowana już trwa, nadzorca
odpowiada zamiast tego `RebuildRefused(reason)`. Przebudowa celowana, która wciąż się nie udaje, nie
przeszkadza: nowa budowa czyta wszystko od początku, więc tamta przestaje być potrzebna.

> **Wskazówka:** przebudowa bywa też najszybszym lekarstwem na projekcję, która mocno została w tyle,
> na przykład po długiej awarii: budowa czyta magazyn po tysiąc zdarzeń naraz, a nadrabianie przez
> szynę zdarzeń i outbox idzie agregat po agregacie (`docs/SCALING.md`, sekcje 4 i 5).

## Budowa, która nie chce się przełączyć

Budowa zastępuje aktywną tylko wtedy, gdy nie ma żadnej nieudanej subskrypcji. Jeśli podczas budowy
listener zawiedzie na jakimś koszyku (o błędach mówi rozdział 9), budowa czeka: nadzorca zapisuje w
logu ostrzeżenie, `GetBuilds` odpowiada `waitsFor = Some(FailedRecords(...))`, a nadzorca sprawdza
ponownie co 30 sekund. Aktywna budowa w tym czasie normalnie obsługuje zapytania.

Żeby dotrzeć do budowy w toku, opakuj swój komunikat w `ToBuildInProgress`. Nadzorca przekaże go
wtedy budowie w toku zamiast aktywnej:

<!-- snippet: e10/RebuildSpec.scala#toBuild -->
```scala
import io.reactivecqrs.core.projection.{GetProjectionStatus, RetryAllFailedSubscriptions, SkipFailedVersion}

cartNames ? ToBuildInProgress(GetProjectionStatus)          // the build's ProjectionStatus
cartNames ? ToBuildInProgress(RetryAllFailedSubscriptions)  // FailedSubscriptionsRetried(count)
cartNames ? ToBuildInProgress(SkipFailedVersion(cartId))    // FailedSubscriptionsHandled(cartId, count)
```

Gdy ponowisz albo pominiesz to, co się nie udało, budowa przełączy się przy najbliższym sprawdzeniu.
Gdy żadna budowa nie trwa, odpowiedzią jest `RebuildRefused("no build is running")`.

### Koszyk, którego budowa nie umie odczytać

Najtrudniejszy przypadek: koszyk, którego historii twój kod już nie umie odtworzyć. Handler zdarzeń
rzuca wyjątek na jednym z jego starych zdarzeń albo zdarzenia w ogóle nie da się odczytać. Budowa
potrzebuje stanu każdego koszyka, więc zapisuje niepowodzenie („the aggregate cannot be restored: ...”,
z przyczyną), pomija koszyk, buduje dalej pozostałe, a potem czeka na ciebie, jak każda budowa z
niepowodzeniami. Wpisuje też koszyk do zapisów agregatów, których nie da się odtworzyć, razem ze
zdarzeniem, na którym się nie udało (`eventStore.restoreFailures()`, [rozdział 18](18-production.md)).
Ponowna próba nic nie da, dopóki coś się nie zmieni; zmienić mogą trzy rzeczy:

- **Poprawiasz handler** i wdrażasz poprawkę: `RetryAllFailedSubscriptions` przez `ToBuildInProgress`,
  a budowa stosuje koszyk i się przełącza.
- **Usuwasz koszyk** (rozdział 18 pokazuje jak) i ponawiasz: koszyk, którego już nie ma, czyści swoje
  niepowodzenie, a budowa się przełącza.
- **Pomijasz cały koszyk w tej budowie**, w dowolnej jej fazie, nawet w trakcie głównego przebiegu:

```scala
import io.reactivecqrs.core.projection.SkipAggregate

cartNames ? ToBuildInProgress(SkipAggregate(cartId))  // AggregateSkipped(cartId, upTo, subscriptions)
cartNames ? SkipAggregate(cartId)                     // the same, in the active build
```

Pominięcie oznacza każdą wersję koszyka, aż do zapisanej, jako zastosowaną w tej budowie, niczego nie
stosując, i czyści jego niepowodzenia; budowa przełącza się wtedy bez dokumentów tego koszyka. Jego
zapis mówi „skipped”. `SkipFailedVersion` nadal pomija jedną nieudaną wersję naraz.

Jeszcze jeden rodzaj: koszyk, którego zapisane wersje mają dziurę (powiedzmy, wersję 26 usuniętą
ręcznie). Budowa odnotowuje jego porażkę z „versions from 26 to 26 are missing from the store”; pomiń
samą dziurę przez `SkipFailedVersion(cartId, pastMissing = true)`, a wersje po niej zostaną zastosowane
([rozdział 18](18-production.md), „Wersje, których brakuje w magazynie”).

## Naprawa kilku agregatów: przebudowy celowane

Czasem na jednej stronie katalogu jest literówka. Drukujesz od nowa tę jedną stronę, a nie cały
katalog. **Przebudowa celowana** robi to samo z modelem odczytu: przebudowuje w miejscu to, co
aktywna budowa zrobiła z jednego agregatu, jednego typu agregatu albo jednej organizacji, a wszystko
inne zostawia w spokoju.

Najpierw projekcja musi wiedzieć, jak wyczyścić to, co zrobiła z danego celu. `CartNames` nadpisuje
`clearForRebuild`:

<!-- snippet: e10/CartNames.scala#clear -->
```scala
override protected def clearForRebuild(target: RebuildTarget)(implicit session: DBSession): Unit = target match {
  case RebuildTarget.OneAggregate(id) => store.removeDocument(id.asLong)
  case RebuildTarget.OneSpace(space)  => store.clearSpace(space.asLong)
  case RebuildTarget.OneType(_)       => store.clearAllData() // CartNames receives carts only
}
```

Potem poproś nadzorcę o przebudowę jednego koszyka,

<!-- snippet: e10/RebuildSpec.scala#oneCart -->
```scala
val one = cartNames ? RebuildAggregates(RebuildTarget.OneAggregate(cartId))
// answers AggregatesRebuilt(RebuildTarget.OneAggregate(cartId), 1)
```

wszystkich koszyków,

<!-- snippet: e10/RebuildSpec.scala#everyCart -->
```scala
import io.reactivecqrs.api.AggregateType

val everyCart = cartNames ? RebuildAggregates(RebuildTarget.OneType(AggregateType.of[ShoppingCart]))
```

albo wszystkich koszyków jednej organizacji (rozdział 16); naraz trwa zawsze tylko jedna przebudowa:

<!-- snippet: e10/RebuildSpec.scala#organization -->
```scala
import io.reactivecqrs.api.id.SpaceId

val organization = cartNames ? RebuildAggregates(RebuildTarget.OneSpace(SpaceId(7)))
```

Co się dzieje:

1. Nadzorca zapisuje cel w rejestrze, więc przebudowa przerwana zatrzymaniem rusza ponownie przy
   następnym starcie.
2. Aktywna budowa nanosi dostarczenia, które już przyjęła, wypisuje agregaty celu i w jednej
   transakcji wywołuje twoje `clearForRebuild` oraz zapomina, jak daleko doszła z tymi agregatami.
3. Budowniczy czyta ich zdarzenia z magazynu, w kolejności, w jakiej zostały zatwierdzone, i podaje
   je projekcji jeszcze raz. Projekcja w tym czasie dalej obsługuje zapytania i dalej przyjmuje
   zdarzenia na żywo.
4. Odpowiedzią jest `AggregatesRebuilt(target, count)`, z liczbą przebudowanych agregatów.

Między krokami 2 i 4 zapytania o cel nie znajdują jego dokumentów albo znajdują je przebudowane w
połowie.

E10 naprawia w ten sposób jeden koszyk, którego nazwę w tabeli aktywnej budowy nadpisała nieudana
ręczna poprawka w SQL-u:

<!-- snippet: e10/RebuildSetup.scala#repair -->
```scala
def repair(shop: Shop, cartId: AggregateId)(implicit timeout: Timeout): AggregatesRebuilt =
  Await.result(shop.cartNames ? RebuildAggregates(RebuildTarget.OneAggregate(cartId)), timeout.duration) match {
    case rebuilt: AggregatesRebuilt => rebuilt // AggregatesRebuilt(OneAggregate(cartId), 1)
    case refused => throw new IllegalStateException("Not rebuilt: " + refused)
  }
```

Praca w toku jej nie odrzuca. Gdy trwa inna przebudowa celowana, ta czeka na swoją kolej. Przebudowa
całego typu albo organizacji czeka też, gdy taką pracę wykonują już dwie inne projekcje
(`repairsAtOnce`), a mniejsza praca idzie pierwsza; przebudowa jednego koszyka nie czeka nigdy. Trwająca
budowa też ją wykonuje, gdy już nadrobi zaległości, a zanim zastąpi aktywną budowę: jej przebieg
masowy mógł odczytać zdarzenia celu, zanim się zmieniły. Odpowiedź dostajesz, gdy skończy aktywna
budowa; trwająca budowa robi swoją część, zanim zacznie obsługiwać zapytania. Nadzorca trzyma
czekające przebudowy w rejestrze, więc zatrzymanie żadnej nie gubi: uruchomią się ponownie przy
następnym starcie.

Nadzorca odpowiada zamiast tego `RebuildRefused(reason)`, gdy:

- projekcja nie implementuje `clearForRebuild` (mówi o tym powód);
- cel nie dotyczy typu agregatu, który dostaje projekcja;
- cel to organizacja, a niektóre agregaty typów tej projekcji nie znają jeszcze swojej organizacji.
  Agregatom zapisanym przez starsze wersje biblioteki może jej brakować; `backfillSpaces` naprawia
  to, jednorazowo (rozdział 16);
- twoje `clearForRebuild` rzuciło wyjątek. Krok 2 to jedna transakcja, więc nic nie zostało wyczyszczone,
  a cel zachowuje swoje dokumenty. Usuń przyczynę i poproś jeszcze raz.

Jeśli kroku 2 odmówiła baza danych (brak połączenia, blokada), też nic nie zostało wyczyszczone, a
nadzorca sam próbuje ponownie co 10 sekund; `activeWork` pokazuje w tym czasie błąd. W trwającej budowie
próbuje ponownie po każdym błędzie, a budowa nie zacznie obsługiwać zapytań, zanim się nie uda.

> **Ostrzeżenie:** czyść dokładnie to, co wytworzyły agregaty celu. Wyczyścisz mniej, a zostaną
> nieaktualne dane. Wyczyścisz więcej, a stracisz to na dobre: przebudowa oddaje tylko zdarzenia
> celu. `clearAllData()` dla `OneType` jest w `CartNames` w porządku tylko dlatego, że ta projekcja
> dostaje jeden typ.

> **Wskazówka:** ask ma swój limit czasu, a przebudowa wszystkich koszyków trwa o wiele dłużej niż
> jednego. Daj askowi pasujący limit albo wyślij komunikat z aktora, który poczeka na odpowiedź. Ask,
> któremu minął czas, nie zatrzymuje przebudowy.

## Co zostaje niezarządzane: efekty uboczne

Niektórzy subskrybenci w ogóle nie są modelami odczytu: choćby ten, który wysyła powitalnego e-maila,
gdy powstaje koszyk, albo ten, który wysyła polecenie do innego agregatu. Przebudowa takich
subskrybentów byłaby małą katastrofą: każdy kiedykolwiek wysłany e-mail poszedłby jeszcze raz.

Niech zostaną zwykłymi projekcjami, tworzonymi i rejestrowanymi tak, jak pokazuje rozdział 8, a nie
przez `Projections`. Biblioteka nigdy ich nie przebudowuje: budowa dostarcza zdarzenia tylko tej instancji
projekcji, którą wypełnia. Gdzie postawić granicę:

- efekt uboczny **jest** zadaniem subskrybenta: zostaw go niezarządzanym;
- efekt uboczny to mały dodatek do modelu odczytu (aktualizacja wypychana na ekran): niech model
  odczytu będzie zarządzany, a dodatek osłoń warunkiem `if (!rebuilding)`.

## Wycofanie projekcji z użytku

Projekcja zniknęła z kodu? Tabele jej budów i cała księgowość zostają w bazie danych, dopóki nie
wycofasz jej z użytku, łącznie z zapisami o błędach, które inaczej wstrzymywałyby trwałe usuwanie
agregatów, o których mówią. Wywołaj to przy starcie aplikacji:

<!-- snippet: e10/RebuildSpec.scala#retire -->
```scala
projections.retire("e10-cart-names")
```

To usuwa każdą budowę projekcji i zapomina jej nazwę. W klastrze w trakcie aktualizacji kroczącej
czeka, aż na każdym węźle będzie działać nowa wersja (rozdział 17).

## Dwie kontrole przy ponownym uruchomieniu

Każda budowa projekcji musi mieć własne nazwy tabel i sekwencji. PostgreSQL
traktuje nazwy `Notes_v1` i `notes_v1` bez cudzysłowów jako tę samą nazwę.
Jeśli stary rejestr przypisuje ją kilku właścicielom, przy starcie zobaczysz ostrzeżenie.
Błąd konfliktu wskazuje obie budowy. Sprawdź właścicieli przed naprawą rejestru.
Przy następnym starcie biblioteka ponowi próbę utworzenia unikalnego indeksu.

Jeżeli podczas przerwy w budowie zmieniła się wersja kontekstu, projekcja korzystająca
z jego stanu rozpocznie budowę od nowa. Sam odbiór zdarzeń tego nie wymaga. Jeżeli
rejestr uniemożliwi rozpoczęcie nowej budowy, aktywna budowa nadal obsługuje
zapytania. Po usunięciu przyczyny opisanej w logu uruchom aplikację ponownie.

## Ile to trwa

Budowa czyta każde zdarzenie typów, których słucha projekcja. Pomiar na jednej maszynie (przebieg
`d96-after` z benchmarku, 27/10/2026: Windows 10, 12 wątków procesora, Java 25 ze stertą 2 GB,
PostgreSQL 17.4 na tej samej maszynie): dwie nowe projekcje zarządzane, obejmujące 500 000 zdarzeń
10 000 agregatów, były obie zbudowane i przełączone około 87 sekund po starcie systemu. Ta oparta na
zdarzeniach, która zapisuje dokument przy każdym zdarzeniu, przetwarzała 5 749 zdarzeń na sekundę, a
szczytowe zużycie sterty wyniosło 211 MB. To jeden przebieg na jednej maszynie: dobry do orientacji,
ale nie obietnica dla twojej.

Na podstawie tego tempa `docs/SCALING.md` szacuje, że przebudowa projekcji opartej na zdarzeniach,
obejmującej 100 milionów zdarzeń, zajmie około 4,8 godziny (oszacowanie, nie pomiar). Przebudowa
kosztuje czas i obciążenie bazy danych, ale nie przestój: aktywna budowa przez cały czas obsługuje
zapytania.

Lepsza od cudzego pomiaru jest twoja własna ostatnia budowa. Rejestr przechowuje jeden wiersz o każdej
budowie, która przejęła obsługę: `registry.history("e10-cart-names")` odpowiada, ile agregatów przeczytała
każda z nich i jak długo pracowała, od najnowszej. [Rozdział 21](21-rebuilds-and-repairs.md) planuje z tą
wiedzą następne wydanie.

Co pomaga:

- **Budowa czyta na kilku wątkach.** `BuilderSettings(restoreThreads = 4)`, wartość domyślna, czyta
  cztery agregaty jednego typu naraz, ich zdarzenia i stany, na własnych wątkach budowy; projekcja
  dostaje je w tej samej kolejności i tych samych porcjach. Agregat z bardzo długą historią wstrzymuje
  tylko swój wątek, a pozostałe czytają dalej. Każdy wątek trzyma połączenie z bazą, gdy
  czyta, więc dobierz pulę połączeń na `buildsAtOnce` × `restoreThreads` ponad pracę na żywo
  ([rozdział 18](18-production.md), krok 1). Projekcja nanosi porcje po jednej.
  Gdy agregatu nie uda się odczytać w czasie `BuilderSettings.restoreTimeout` (2 minuty), budowa podaje go
  w logu i w swoim statusie i czyta go ponownie, za każdym razem czekając dwa razy dłużej. Budowy nie
  zatrzyma więc ani zerwane połączenie, ani bardzo długa historia. Ustaw też `socketTimeout` w adresie
  JDBC: zakończy on porzucony odczyt.
- **Projekcje tylko na stanach mają mniej pracy.** Gdy każdy listener projekcji jest
  `AggregateListener`, jak w `CartNames`, budowa pomija historię: przekazuje końcowy stan każdego
  agregatu, jeden raz.
- **Każdy agregat jest czytany raz albo po części.** Agregat, którego zdarzenia mieszczą się w jednej
  porcji, budowa czyta raz, razem z jego stanem. Dłuższy dostaje najpierw swój stan, a potem swoje
  zdarzenia porcja po porcji, w miarę jak projekcja je przyjmuje: budowa trzyma kilka porcji agregatu,
  nigdy całej jego historii.
- **Migawki pomagają też budowom.** Stan czytany osobno (projekcja tylko na stanach albo agregat
  dłuższy niż porcja) pochodzi z migawki agregatu (rozdział 13) i zdarzeń po niej.
- **Dwie budowy naraz** (`buildsAtOnce = 2`) to wartość domyślna i zalecana: każda budowa czyta
  magazyn i zapisuje własne tabele.
- **Duże zdarzenia?**
  `ProjectionsSettings(..., builder = BuilderSettings(pageSize = ..., chunkEvents = ...))` ustala,
  ile agregatów budowa czyta naraz i ile zdarzeń nanosi naraz: domyślnie po 1 000, przy czym najwyżej
  64 MB zdarzeń i stanów na stronę i 16 MB na porcję. Pojedyncze zdarzenie albo stan większy niż porcja
  idzie w osobnej porcji. `BuilderSettings` znajdziesz w
  `io.reactivecqrs.core.rebuild.ProjectionBuilder`.

> **Pod maską:** budowa ma trzy fazy. Przebieg masowy czyta typy projekcji w kolejności jej
> listenerów, po stronie agregatów danego typu naraz, a zdarzenia każdego agregatu (albo, dla
> listenera stanów, jego stan końcowy) na kilku wątkach; nanosi je porcjami do 1 000 zdarzeń, każdą w
> osobnej transakcji, po dwie porcje w locie. W tym czasie nowa budowa potwierdza dostarczenia z
> szyny, nie nanosząc ich, bo ich zdarzenia są w magazynie. Potem przechodzi na żywo i nanosi
> dostarczenia z szyny. Na koniec uzgadnianie porównuje wersję każdego agregatu z wersją w budowie i
> dostarcza to, czego brakuje: zdarzenia zapisane po tym, jak przebieg przeczytał agregat. Pozycja (typ
> i agregat) jest zapisywana po każdej porcji, więc wznowiona budowa powtarza najwyżej porcje, które
> były w locie, a wersje subskrypcji sprawiają, że to nieszkodliwe (D57, D58, D60–D63, D70, D96). Pełną historię znajdziesz w [ARCHITECTURE.md, sekcja 8](../ARCHITECTURE.md) i w
> [dokumencie projektowym M4](../design/M4-rebuild.md).

## Co już umiesz

- Model odczytu uruchamiasz przez `projections.start[P](name, version, actorName) { build => ... }`,
  a zwróconego nadzorcy używasz do zapytań i w `RegisterSubscribers`.
- Każda budowa ma własne tabele, nazwane przez budowę (`build.documentStore(table)`).
- Podniesienie wersji buduje nową wersję z magazynu zdarzeń, gdy stara obsługuje zapytania, potem
  przełącza w jednej aktualizacji i usuwa stare tabele; `whileBuilding` mówi, co w tym czasie robi
  stara budowa.
- `RebuildProjection`, `GetBuilds`, `GetBuildStatus` i `ToBuildInProgress` służą do zaczynania,
  obserwowania i odblokowywania budów: `retrying` mówi, co się nie udało, a `waitsFor`, na co budowa
  czeka.
- `RebuildAggregates` naprawia w miejscu jeden agregat, typ albo organizację, przez twoje
  `clearForRebuild`.
- Projekcja polega na kolejności w obrębie każdego agregatu i na kolejności typów swoich
  `listeners`, nigdy na kolejności agregatów.
- Subskrybenci, których zadaniem jest efekt uboczny, zostają niezarządzani i nigdy nie są
  przebudowywani.

Życie budowy krok po kroku, to, co może ją zatrzymać na każdym etapie, planowanie przebudowy dużego magazynu i
zapisane dane, które nie pasują, opisuje [rozdział 21](21-rebuilds-and-repairs.md).

W [rozdziale 11](11-subscribable-projections.md) twoje projekcje zaczną wypychać aktualizacje na żywo
na ekrany, które je obserwują.
