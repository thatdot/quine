package com.thatdot.quine.webapp.queryui

import scala.annotation.tailrec
import scala.collection.mutable
import scala.concurrent._
import scala.scalajs.js
import scala.scalajs.js.Dynamic.{literal => jsObj}
import scala.util.{Failure, Random, Success}

import cats.data.Validated
import com.raquo.laminar.api.L._
import io.circe.Json
import org.scalajs.dom
import org.scalajs.dom.{document, window}
import org.scalajs.macrotaskexecutor.MacrotaskExecutor.Implicits._

import com.thatdot.quine.openapi.ParsedSpec
import com.thatdot.quine.routes._
import com.thatdot.quine.routes.exts.NamespaceParameter
import com.thatdot.quine.v2api.routes.{V2QuerySort, V2QuickQuery, V2UiNodeQuickQuery}
import com.thatdot.quine.webapp.components.streams.EmbeddedEditorConfig
import com.thatdot.quine.webapp.components.{
  ContextMenu,
  ContextMenuItem,
  ContextMenuModel,
  Loader,
  MenuAction,
  MenuSection,
  Toast,
  ToastAction,
  ToastMessage,
  ToastVariant,
  ToolbarButton,
  VisData,
  VisIndirectMouseEvent,
  VisNetwork,
}
import com.thatdot.quine.webapp.dataservice.{
  BackgroundQueryService,
  DataService,
  QueryUiConfigService,
  SaveFailed,
  SaveResult,
  SaveSucceeded,
  WiretapHandler,
  WiretapOwner,
}
import com.thatdot.quine.webapp.openapi.{ApiSpecCache, FormUiHints}
import com.thatdot.quine.webapp.resultspanel.cards.{
  CardDefaults,
  CardPopup,
  CardSnapshot,
  CardsStore,
  MinimizedDrawer,
  TapTableCard,
}
import com.thatdot.quine.webapp.resultspanel.streaming.LiveStream
import com.thatdot.quine.webapp.resultspanel.tapmodal.TapModal
import com.thatdot.quine.webapp.resultspanel.{
  HistoryEntry,
  HistoryState,
  LiveSource,
  ResultOutcome,
  ResultsContent,
  SourceStatus,
  TapCatalogEntry,
  TapEntry,
  TapOutput,
  TapPointQuery,
  TapTarget,
}
import com.thatdot.quine.webapp.util.{BrowserData, Pot, SignalSample}
import com.thatdot.quine.webapp.v2api.{QuickQueryConversions, V2ApiTypes}
import com.thatdot.quine.webapp.{History, QueryUiOptions, Styles}
import com.thatdot.{visnetwork => vis}

object QueryUi {

  case class Props(
    routes: ClientRoutes,
    dataService: DataService,
    graphData: VisData,
    initialQuery: String = "",
    nodeResultSizeLimit: Long = 100,
    hostColors: Vector[String] = Vector("#97c2fc", "green", "purple", "blue", "red", "orange", "yellow", "black"),
    onNetworkCreate: Option[js.Function1[vis.Network, js.Any]] = None,
    isQueryBarVisible: Boolean = true,
    showEdgeLabels: Boolean = true,
    showHostInTooltip: Boolean = true,
    /** `None` enables the node properties popup's Edit button. `Some(reason)` disables it and
      * shows `reason` as the button's tooltip.
      */
    nodePropertiesEditDisabled: Option[String] = None,
    /** Whether result cards show the `Edit ↑` button, which copies a card's query into the query bar. */
    resultCardEditVisible: Boolean = true,
    initialAtTime: Option[Long] = None,
    initialLayout: NetworkLayout = NetworkLayout.Graph,
    edgeQueryLanguage: QueryLanguage = QueryLanguage.Cypher,
    queryMethod: QueryMethod = QueryMethod.WebSocket,
    qpEnabled: Boolean = false,
    initialNamespace: NamespaceParameter = NamespaceParameter.defaultNamespaceParameter,
    permissions: Option[Set[String]] = None,
    namespaceSignal: Option[Signal[NamespaceParameter]] = None,
    refreshSignal: Option[EventStream[Unit]] = None,
    queryBarTrailing: Option[HtmlElement] = None,
    invalidatedNamespaces: Option[EventStream[NamespaceParameter]] = None,
    /** Where the V2 OpenAPI document lives, when this host serves one.
      *
      * Fetched lazily, only when the run-in-background dialog is first opened, and shared with
      * the Streams page through `ApiSpecCache` — the Explorer never pays for it otherwise.
      *
      * `None` means this host has no V2 API document (Novelty), and with it no background
      * queries: the dialog's form is generated from that document, so without one there is
      * nothing to offer. The whole background-query surface — menu action and executions
      * section alike — is hidden rather than left half-present.
      */
    documentationV2Url: Option[String] = None,
  )

  case class State(
    query: String,
    pendingTextQueries: Set[RunningQuery.WebSocket[_]],
    queryBarColor: Option[String],
    sampleQueries: Vector[SampleQuery],
    history: History[QueryUiEvent],
    animating: Boolean,
    foundNodesCount: Option[Int],
    foundEdgesCount: Option[Int],
    runningQueryCount: Long,
    uiNodeQuickQueries: Vector[V2UiNodeQuickQuery],
    uiNodeAppearances: Vector[UiNodeAppearance],
    atTime: Option[Long],
    namespace: NamespaceParameter,
  )

  private case class ContextMenuState(x: Double, y: Double, model: ContextMenuModel)

  /** The canvas history step that an undo or redo keyboard shortcut asks for. */
  sealed private trait HistoryShortcut
  private object HistoryShortcut {
    case object Undo extends HistoryShortcut
    case object Redo extends HistoryShortcut
  }

  /** `<input>` types that take no typed text, so have no text undo of their own: focus on one
    * (a checkbox stays focused after a click, for example) leaves the undo and redo shortcuts on.
    */
  private val NonTextInputTypes: Set[String] =
    Set("checkbox", "radio", "button", "submit", "reset", "file", "color", "range", "image", "hidden")

  def apply(props: Props): HtmlElement = {

    val stateVar = Var(
      State(
        query = props.initialQuery,
        pendingTextQueries = Set.empty,
        queryBarColor = None,
        sampleQueries = Vector.empty,
        history = History.empty,
        animating = false,
        foundNodesCount = None,
        foundEdgesCount = None,
        runningQueryCount = 0,
        uiNodeQuickQueries = V2QuickQuery.defaults,
        uiNodeAppearances = Vector.empty,
        atTime = props.initialAtTime,
        namespace = props.initialNamespace,
      ),
    )

    // Separate Vars for state containing Laminar elements (to avoid remounting issues)
    val contextMenuVar = Var(Option.empty[ContextMenuState])
    val nodePopupVar = Var(Option.empty[NodePopupState])
    // How to return from an open node-properties popup to the context menu that spawned it.
    // Takes (x, y) so the context menu reopens where the user dragged the popup, not
    // where the original right-click happened.
    val nodePopupBackVar = Var(Option.empty[(Double, Double) => Unit])
    // Re-fetch properties for the currently open popup at a given position.
    // Set alongside nodePopupBackVar when "View Properties" opens the popup.
    val nodePopupRefreshVar = Var(Option.empty[(Double, Double) => Unit])
    // Whether the open node-properties popup is in edit mode, as it reports.
    val nodePopupEditingVar: Var[Boolean] = Var(false)
    // Closes the toolbar buttons' right-click menus, which otherwise close only on a click
    // elsewhere: emitted when a keyboard shortcut changes the history those menus act on.
    val closeToolbarMenusBus = new EventBus[Unit]
    val toastVar = Var(Option.empty[ToastMessage])
    val resultsVar = Var(Option.empty[ResultsContent])
    // Ephemeral result-count overlay (design doc §5): one event per completed query, never
    // for errors. Emitted when runTextQueryIntoCard / runNodeQueryOntoCanvas succeed.
    val resultCountBus = new EventBus[ResultCountEvent]
    val bookmarkDraftVar: Var[Option[SampleQueryDraft]] = Var(None)

    // Canvas search (see CanvasSearch). The term is kept while the bar is closed, so reopening
    // the bar restores it, but only an open bar's term is searched and highlighted.
    val searchOpenVar = Var(false)
    val searchTermVar = Var("")
    val searchFocusBus = new EventBus[Unit]
    // IDs of the matching nodes, in data-set order, and the ID of the result the view is on.
    val searchResultsVar = Var(Vector.empty[String])
    val searchCurrentIdVar = Var(Option.empty[String])
    var searchRecomputeScheduled = false
    val searchStatesByNamespace = mutable.Map.empty[String, (Boolean, String)]
    def activeSearchTerm(): String = if (searchOpenVar.now()) searchTermVar.now() else ""
    val activeSearchTermSignal: Signal[String] =
      searchOpenVar.signal
        .combineWith(searchTermVar.signal)
        .map { case (open, term) => if (open) term else "" }
        .distinct

    /** True while a namespace snapshot (initial-load or namespace-switch) is being applied to
      * the canvas, driving the loading spinner. Exactly one in-flight restore owns this flag at
      * a time: each restore sets it true before applying, then clears it in a `finally`. Stale,
      * superseded restores (see `applySnapshot`'s `stillCurrent` guard) never touch it, so a
      * slow restore can't clear the flag out from under a newer one still in progress.
      */
    val restoringVar: Var[Boolean] = Var(false)

    val resultsCollapsedVar = Var(false)
    val resultsHistory = HistoryState.empty
    // The Source picker's standing-query catalog: the shared per-namespace feed mapped to
    // picker entries. Permission-gated at construction — without StandingQueryRead the
    // signal is never subscribed, so no poll ever starts.
    val canReadStandingQueries: Boolean = props.permissions.forall(_.contains("StandingQueryRead"))
    // Whether this user may read the explorer's UI configuration (appearances, sample
    // queries, quick queries). Gates the shared-feed bindings — an unbound signal never polls.
    val canViewUiData: Boolean =
      props.permissions.forall(perms => Set("StoredQueryRead", "NodeAppearanceRead").subsetOf(perms))
    // The Explorer Settings modal manages shared configuration (sample queries, quick
    // queries, node appearances), so its junk-drawer entry is keyed on the write
    // permissions rather than the reads that merely using the Explorer requires —
    // the same gate the old dedicated settings page used.
    val canEditExplorerSettings: Boolean =
      props.permissions.forall(perms => Set("StoredQueryWrite", "NodeAppearanceWrite").subsetOf(perms))
    val settingsModalOpenVar: Var[Boolean] = Var(false)
    // Requests to open the standalone graph-feed dialog (GraphFeedModal) on a new feed
    // editor, from the query menu's "New graph feed". Only offered where the dialog is
    // mounted, i.e. to users who may edit explorer settings, since a feed is a shared
    // setting.
    val feedEditorRequests = new EventBus[GraphFeedEditorMode]
    val openFeedEditor: Option[() => Unit] =
      Option.when(canEditExplorerSettings)(() => feedEditorRequests.emit(GraphFeedEditorMode.Creating))
    // Whether that dialog is open, as it reports: it opens on a request but closes itself.
    val graphFeedModalOpenVar: Var[Boolean] = Var(false)
    // Per-browser "show in graph menu" preference for graph feeds: which ones get a pill
    // in the canvas's bottom-left menu (GraphFeedChips). Shared between the settings
    // modal (where the preference is set) and the chips (which it filters).
    val graphMenuPrefs = new GraphMenuPrefs(props.dataService.currentNamespaceSignal.map(_.namespaceId))
    // `.distinct` here, not upstream: the standing-query signal carries live stats
    // (each entry's `rates.count` and `oneMinute` move on every poll, and `raw` holds the
    // whole payload), so it re-emits on each tick however it is deduplicated. The catalog
    // has no stats, so an unchanged catalog is an equal value and the pickers built on it
    // are left alone between real changes.
    val tapCatalogSignal: Signal[Pot[Vector[TapCatalogEntry]]] =
      if (canReadStandingQueries)
        props.dataService.standingQueriesSignal
          .map(
            _.map(sqs =>
              sqs
                .map(sq =>
                  TapCatalogEntry(
                    sq.name,
                    sq.outputs.map(o =>
                      TapOutput(o.name, o.hasEnrichment, o.hasTransformation, o.enrichmentQuery, o.transformationType),
                    ),
                    sq.pattern.flatMap(_.query),
                    sq.pattern.flatMap(_.mode),
                  ),
                )
                .toVector,
            ),
          )
          .distinct
      else Val(Pot.Empty)
    // One-shot resolution of the query behind a tap target's data (design doc: "render the
    // standing query / enrichment query in the tap card too"), read off the catalog at open
    // time. A resolved query is carried through entry swaps (`CardsStore.replaceTapTableEntry`),
    // so a later catalog edit doesn't retroactively change an already-open card; a card that
    // opened or restored without one (catalog still loading, pre-capture snapshot) is
    // backfilled on its next restart via the same call.
    def resolveTapQuery(target: TapTarget): Option[TapPointQuery] = target match {
      case TapTarget.StandingQuery(sqName, tapPoint) =>
        val catalogNow = SignalSample.now(tapCatalogSignal).toOption.getOrElse(Vector.empty)
        catalogNow.find(_.sqName == sqName).flatMap(_.queryAt(tapPoint))
      // A background query isn't in the standing-query catalog; its text comes off the
      // execution-record feed instead, read the same one-shot way.
      case TapTarget.BackgroundQuery(executionId, _) =>
        val runsNow = SignalSample.now(props.dataService.backgroundQueriesSignal).toOption.getOrElse(Seq.empty)
        runsNow.find(_.id == executionId).map(run => TapPointQuery(run.query))
    }
    // Taps open under the explorer's own owner; the facade scopes the panel's source list to it.
    val tapSubscriptions = new PanelTapSubscriptions(props.dataService, WiretapOwner("explorer"))
    // TODO(lane G cleanup): the old ResultsStore/ResultsPanel/CanvasDoor drawer surface is no
    // longer constructed or mounted — the card system (CardsStore, below) replaced it for adhoc
    // runs and the tap modal replaced AddTapChooser for taps (design doc §3 phase 1/2: "the old
    // drawer no longer opens for adhoc runs"). `resultsHistory` is now vestigial — nothing
    // populates it, and the snapshot restore/persist paths ignore it (its snapshot-format
    // fields are kept for compatibility but persisted empty); `resultsCollapsedVar` still
    // feeds the snapshot format below (see `persistCurrentNamespace`). Once Lane G (G3/G5)
    // deletes ResultsPanel/ResultsHeader/HistoryState, replace these with the card system's
    // own persistence path (A11, not yet implemented — see laneA-integration.md §4).

    // ── Result cards (exploration UI redesign) ──────────────────────────────────────
    // The card system's store: adhoc query results auto-capture into floating cards
    // (design doc §3). Tap cards are created by the tap modal below via
    // addTapTableCard; tap lifecycle effects (close/stop/restart/go-live)
    // are wired to the same PanelTapSubscriptions/WiretapService the old drawer used.
    // `runTextQueryIntoCard` is defined later in this method (it needs many locals declared in between,
    // e.g. wsClients/getWebSocketClient), so `onReRun` can't reference it directly here without
    // a forward-reference compile error — it goes through this mutable forwarding cell instead,
    // assigned once `runTextQueryIntoCard` exists (just before the cardsStore/tapModal wiring is used).
    // Returns whether the run was actually accepted (false on runTextQueryIntoCard's early-outs:
    // blank query, pending text query) so `CardsStore.reRun` only claims the edit
    // association for runs that will really produce content.
    var submitQueryRef: (String, QueryLanguage) => Boolean = (_, _) => false
    // Restarting a stopped tap-table card reopens its tap and, once the fresh LiveSource
    // arrives, swaps a new TapEntry into the existing card (a frozen LiveStream is not
    // revivable — see CardsStore.stopCard). Target keys awaiting that swap are tracked
    // here and resolved by the same sources binder that resolves pending opens below.
    val pendingTabularRestartsVar: Var[Set[String]] = Var(Set.empty)
    // Backstop for opens/restarts whose source never arrives (WS down, SQ deleted since
    // the catalog loaded): a still-pending key is dropped after this long and the failure
    // surfaced via toast — otherwise the user gets no feedback at all and the dangling
    // key spawns a surprise card when a later source (e.g. a session restore) reuses it.
    val PendingTapTimeoutMs = 10000
    // Forward-reference cell for `cardsStore.cancelPendingReopen` (the store is
    // constructed below, after the timeout helper that needs it — same shape as
    // `submitQueryRef`): a restart that times out must also cancel the store's reopen
    // marks (restore-live / continuation), or the stale mark is consumed by the target's
    // next reopen and can silently flip the card to Live.
    var cancelReopenRef: TapTarget => Unit = _ => ()
    def timeoutPendingTap(
      pendingVar: Var[Set[String]],
      target: TapTarget,
      onTimeout: () => Unit = () => (),
    ): Unit = {
      val _ = window.setTimeout(
        () =>
          if (pendingVar.now().contains(target.key)) {
            pendingVar.update(_ - target.key)
            onTimeout()
            toastVar.set(
              Some(
                ToastMessage(s"Could not open tap on ${target.label}: no response from the server", ToastVariant.Error),
              ),
            )
          },
        PendingTapTimeoutMs.toDouble,
      )
    }
    // Tabular-destination opens (design doc §2 step 2 "Results card"): open the tap via
    // PanelTapSubscriptions, then once its LiveSource appears, spawn a tap-table card for it.
    // Target keys awaiting a card are tracked here and resolved by the lifecycleMods binder
    // below (resolvePendingTabularOpens) — the same "open now, select/create once the source
    // arrives" shape as TapsState.pendingSelectKey/sync, scoped to the card system instead.
    // Declared before the store because an errored card's Reconnect rides this same path.
    val pendingTabularOpensVar: Var[Set[String]] = Var(Set.empty)
    def openTabularTap(target: TapTarget): Unit = {
      pendingTabularOpensVar.update(_ + target.key)
      tapSubscriptions.open(target.key, target)
      timeoutPendingTap(pendingTabularOpensVar, target)
    }
    val cardsStore = new CardsStore(
      liveContent = resultsVar.signal,
      onEditQuery = Observer[String](q => stateVar.update(_.copy(queryBarColor = None, query = q))),
      onReRun = (query, language) => submitQueryRef(query, language),
      onCloseTap = target => tapSubscriptions.close(target),
      // Stop = the store froze the card's buffer; free the tap subscription server-side.
      onStopTap = target => tapSubscriptions.close(target),
      // Restart = reopen the tap; the swap happens in resolvePendingTabularOpens. On
      // failure (timeout below, or an errored source in the binder) the card just stays
      // stopped — honest state.
      onRestartTap = target => {
        pendingTabularRestartsVar.update(_ + target.key)
        tapSubscriptions.open(target.key, target)
        timeoutPendingTap(pendingTabularRestartsVar, target, () => cancelReopenRef(target))
      },
      // Reconnect (errored card's header button) = the same fresh-open path as the tap
      // modal's ⊕ pick; its resolution lands in the store's revive branch.
      onReopenTap = target => openTabularTap(target),
    )
    cancelReopenRef = cardsStore.cancelPendingReopen

    // One tap-card stream session: buffers `src`'s frames under the card's sample budget.
    // Filling the budget ends the session — the stream freezes itself, the entry is marked
    // ended, and the tap subscription is released so the server stops streaming. Fetch-more
    // and go-live reopen through the restart flow below (CardsStore seeds the continuation).
    def connectBudgetedTapStream(src: LiveSource, target: TapTarget): TapEntry = {
      val stream = new LiveStream
      val entry = new TapEntry(src, stream)
      stream.connect(
        src.records,
        budget = () => cardsStore.sampleBudgetFor(target),
        onBudgetFilled = () => {
          entry.ended.set(true)
          tapSubscriptions.close(target)
        },
      )
      target match {
        // A background query's stream ends on its own — the run finishes and the server sends a
        // completion frame. Every other way a tap ends is something the client did (budget
        // filled, user Stop, card closed), which is why nothing else mirrors the source's
        // status into `entry.ended`. Without this the status dot would correctly go amber
        // (`TapEntry.status` folds `source.status`) while `CardsStore.goLive` and
        // `FetchMoreSamples`, which read `entry.ended`, still thought the stream was running.
        //
        // Held on `unsafeWindowOwner`: one small closure per background-query card opened this
        // session, which is bounded by user action and released with the page.
        case _: TapTarget.BackgroundQuery =>
          src.status.foreach {
            case SourceStatus.Ended | SourceStatus.Error(_) =>
              if (!entry.ended.now()) {
                stream.freeze()
                entry.ended.set(true)
              }
            case _ => ()
          }(unsafeWindowOwner)
        case _: TapTarget.StandingQuery => ()
      }
      entry
    }

    // ── Unified tap modal (exploration UI redesign) ─────────────────────────────────
    val tapModalOpenVar: Var[Boolean] = Var(false)
    def openTapModal(): Unit = tapModalOpenVar.set(true)

    // ── Query-time dialog (toolbar clock button) ───────────────────────────────────
    val atTimeModalOpenVar: Var[Boolean] = Var(false)

    // ── Run-in-background dialog ────────────────────────────────────────────────────
    val backgroundRunOpenVar: Var[Boolean] = Var(false)
    val backgroundRunSubmittingVar: Var[Boolean] = Var(false)
    val backgroundRunErrorVar: Var[Option[String]] = Var(None)
    // The dialog's form is generated from the V2 OpenAPI document, which is large and which the
    // Explorer needs for nothing else — so it is fetched on first open rather than at page load,
    // and through the shared cache, so a user who has already visited the Streams page pays
    // nothing at all.
    val backgroundRunSpecVar: Var[Pot[ParsedSpec]] = Var(Pot.Empty)
    def openBackgroundRunModal(): Unit = {
      backgroundRunErrorVar.set(None)
      props.documentationV2Url.foreach { specUrl =>
        // Only on a cold or previously-failed load: a spec already in hand (or in flight) is
        // reused, and a retry after a failure is exactly what should re-request.
        if (backgroundRunSpecVar.now() == Pot.Empty || backgroundRunSpecVar.now().isInstanceOf[Pot.Failed]) {
          backgroundRunSpecVar.set(Pot.Pending)
          ApiSpecCache.load(specUrl, FormUiHints.source).foreach {
            case Right(parsed) => backgroundRunSpecVar.set(Pot.Ready(parsed))
            case Left(message) => backgroundRunSpecVar.set(Pot.Failed(message)): Unit
          }
        }
      }
      backgroundRunOpenVar.set(true)
    }

    // A source always arrives in `Connecting` state (its WS handshake fails
    // asynchronously, if it fails at all), so the open/restart resolves into the card
    // unconditionally and a connection failure surfaces moments later on the card itself
    // — red status plus the error banner, with Reconnect as the retry. No toast: the
    // card is the failure surface.
    val resolvePendingTabularOpens: Binder[HtmlElement] = tapSubscriptions.sources --> { srcs =>
      val pendingOpens = pendingTabularOpensVar.now()
      val pendingRestarts = pendingTabularRestartsVar.now()
      if (pendingOpens.nonEmpty || pendingRestarts.nonEmpty)
        srcs.foreach { src =>
          src.tapTarget.foreach { target =>
            if (pendingRestarts.contains(target.key)) {
              val entry = connectBudgetedTapStream(src, target)
              val installed = cardsStore.replaceTapTableEntry(target, entry, resolveTapQuery(target))
              if (!installed) {
                // Card closed while the reopen was in flight: free the reopened tap + stream.
                entry.stream.freeze()
                tapSubscriptions.close(target)
              }
              pendingTabularRestartsVar.update(_ - target.key)
            } else if (pendingOpens.contains(target.key)) {
              // The entry argument is by-name: the store only builds (and connects) the
              // budgeted stream when a card takes ownership of it — a fresh card, or an
              // errored card revived by this open. On a plain duplicate-target open it
              // focuses the existing card instead and frees the open's dangling
              // subscription itself (via onCloseTap) exactly when that card's entry has
              // ended — a live entry shares this same target.key subscription, so closing
              // it here unconditionally would kill the live card's stream.
              val _ =
                cardsStore.addTapTableCard(
                  target,
                  connectBudgetedTapStream(src, target),
                  resolveTapQuery(target),
                )
              pendingTabularOpensVar.update(_ - target.key)
            }
          }
        }
    }

    /** Restore cards from card snapshots, and re-open the wiretaps for tap-table cards
      * that were saved as actively streaming.
      */
    def restoreCards(snapshots: Seq[CardSnapshot], expandedCardIdx: Option[Int]): Unit = {
      cardsStore.restore(snapshots, expandedCardIdx)
      snapshots.foreach { snap =>
        if (snap.kind == CardSnapshot.KindTapTable && !snap.stopped)
          CardSnapshot.tapTargetOf(snap).foreach { target =>
            if (CardSnapshot.wasLive(snap)) cardsStore.restoreLive(target)
            pendingTabularRestartsVar.update(_ + target.key)
            tapSubscriptions.open(target.key, target)
            timeoutPendingTap(pendingTabularRestartsVar, target, () => cancelReopenRef(target))
          }
      }
    }

    // Currently-tapped keys — drives the pipeline tree's ✓ badge. An errored entry does
    // not count as tapped: its point renders re-tappable (⊕) instead of ✓, so picking it
    // again flows through the normal open into `CardsStore.addTapTableCard`, which
    // revives the errored card in place — a ✓ would route to focus and dead-end on the
    // failed card.
    val tappedKeys: Signal[Set[String]] =
      cardsStore.cards
        .flatMapSwitch { cards =>
          val keyed = cards.collect { case TapTableCard(_, target, entry, _, _, _, _) =>
            entry.status.map(target.key -> _)
          }
          if (keyed.isEmpty) Signal.fromValue(Seq.empty[(String, SourceStatus)])
          else Signal.combineSeq(keyed)
        }
        .map(_.collect { case (key, status) if !status.isInstanceOf[SourceStatus.Error] => key }.toSet)

    // ── Background queries (query bar) ──────────────────────────────────────────────
    // The query bar only starts background queries; the Streams page owns the list of runs and
    // watching/cancelling them. Whether the "Run in background" menu row is offered follows the
    // V2 API document: the run dialog is generated from it, so a host without one can't start a
    // run and shouldn't advertise the row.

    /** Dispatch the run the dialog assembled, then immediately watch it.
      *
      * The tap is opened as soon as the id comes back rather than on the next poll: the server
      * buffers the head of the result stream for a late subscriber, and connecting now is what
      * puts that buffer to use — a fast query can otherwise be finished before the first poll
      * would even have listed it.
      */
    def runInBackground(body: Json): Unit = {
      backgroundRunSubmittingVar.set(true)
      backgroundRunErrorVar.set(None)
      props.dataService.backgroundQueryDispatch.onNext(
        BackgroundQueryService.RunBackgroundQuery(
          body,
          Observer[BackgroundQueryService.RunResult] {
            case BackgroundQueryService.RunStarted(executionId) =>
              backgroundRunSubmittingVar.set(false)
              backgroundRunOpenVar.set(false)
              val label = body.hcursor
                .downField("name")
                .as[String]
                .toOption
                .filter(_.trim.nonEmpty)
                .getOrElse(
                  body.hcursor.downField("query").as[String].getOrElse("").trim.replaceAll("\\s+", " "),
                )
              toastVar.set(Some(ToastMessage("Background query started", ToastVariant.Success)))
              openTabularTap(TapTarget.BackgroundQuery(executionId, label))
            case BackgroundQueryService.RunFailed(message) =>
              backgroundRunSubmittingVar.set(false)
              // Kept in the dialog rather than raised as a toast: the user's inputs are still on
              // screen and a rejection is almost always something they can fix and retry.
              backgroundRunErrorVar.set(Some(message))
          },
        ),
      )
    }

    val editorConfig = EmbeddedEditorConfig(props.qpEnabled, props.routes.baseUrlOpt)

    val iconFontFace = "Ionicons"

    def toggleBookmarkDialog(): Unit = {
      val query = stateVar.now().query.trim
      if (query.nonEmpty) {
        bookmarkDraftVar.update {
          case Some(_) => None
          case None =>
            val existing = stateVar.now().sampleQueries.zipWithIndex.find(_._1.query.trim == query)
            Some(SampleQueryDraft.forQuery(query, existing))
        }
      }
    }

    lazy val cypherQueryRegex = js.RegExp(
      raw"^\s*(optional|match|return|unwind|create|foreach|merge|call|load|with|explain|show|profile)[^a-z]",
      flags = "i",
    )

    def guessQueryLanguage(query: String): QueryLanguage = cypherQueryRegex.test(query) match {
      case true => QueryLanguage.Cypher
      case false => QueryLanguage.Gremlin
    }

    /** Surface a failed query run as an error toast. A failed run never enters
      * `resultsVar`/the card system — errors are ephemeral, not tracked cards.
      *
      * Server compile errors embed their internal position representation verbatim
      * (`... @ Some(Position(1,18,17,SourceText(match (n) ...))) match (n) ... ^`) —
      * strip that tail: the human-readable part ("CompileError at 1.18 ...") already
      * carries the location, and the user's query is sitting right there in the bar.
      */
    def showQueryError(message: String): Unit = {
      val cleaned = message.replaceAll("""\s*@\s*Some\(Position\([\s\S]*""", "").trim
      val text = if (cleaned.nonEmpty) cleaned else "Query failed"
      toastVar.set(Some(ToastMessage(text, ToastVariant.Error)))
    }

    // Mutable refs
    var network: Option[vis.Network] = None
    var layout: NetworkLayout = props.initialLayout
    val visualization: GraphVisualization = new VisNetworkVisualization(props.graphData, () => network)
    val pinTracker = new PinTracker(visualization)
    var physicsRequestCount: Int = 0
    // Websocket clients keyed by namespace — each namespace gets its own independent connection,
    // so switching namespaces never disrupts in-flight queries on the previous namespace.
    val wsClients = mutable.Map.empty[String, Future[WebSocketQueryClient]]
    val wsClientsV2 = mutable.Map.empty[String, Future[V2WebSocketQueryClient]]
    // Bumped on every setNamespace call; a snapshot-restore callback only applies its result
    // if this still matches the version it captured, so an older in-flight switch can't
    // clobber state after a newer switch has already started.
    var setNamespaceVersion: Int = 0
    // Set on history mutations; the periodic autosave only writes when this is true. Viewport
    // pan/zoom and pin/unpin don't set it — they're flushed on namespace switch and
    // beforeunload instead, which both save unconditionally.
    var persistenceDirty: Boolean = false

    final case class CollapsedCluster(nodeIds: Seq[String], clusterId: String, name: String)

    final case class NamespaceSnapshot(
      nodes: js.Array[vis.Node],
      edges: js.Array[vis.Edge],
      query: String,
      history: History[QueryUiEvent],
      foundNodesCount: Option[Int],
      foundEdgesCount: Option[Int],
      /** Historical-query timestamp from the time-travel control (`None` = live/latest), not
        * when this snapshot was taken.
        */
      atTime: Option[Long],
      pinnedNodes: Set[String],
      viewPosition: CanvasPosition,
      viewScale: Double,
      layout: NetworkLayout,
      collapsedClusters: Seq[CollapsedCluster],
      clusterPositions: Map[String, CanvasPosition],
      resultsEntries: Vector[HistoryEntry],
      resultsCurrentIdx: Int,
      resultsCollapsed: Boolean,
      /** The card system's cards, kept in serialized form even in this in-memory snapshot:
        * live tap streams can't survive a namespace switch anyway (the wiretap store
        * renews per namespace), so memory- and IndexedDB-restores share one shape and one
        * restore path (`restoreCards`).
        */
      cards: Seq[CardSnapshot],
      expandedCardIdx: Option[Int],
    )

    /** In-memory cache of full graph state (nodes, edges, history, results) for namespaces
      * visited this tab session, keyed by `namespaceKeyFor`. Checked before `ExplorerStore`
      * (IndexedDB) on namespace switch, so revisiting a namespace already seen this session
      * skips the async DB read. Entries are overwritten on every switch-away, not removed on
      * switch-into, so this holds one entry per distinct namespace ever visited — unbounded,
      * no eviction by size or recency. Only cleared via explicit user action (remove/reset a
      * namespace) or server-side namespace invalidation.
      */
    val namespaceSnapshots = mutable.Map.empty[String, NamespaceSnapshot]

    /** Convert the in-memory `NamespaceSnapshot` (live `vis.Node`/`vis.Edge` JS facade objects)
      * into the plain-data `FullSnapshot` that `ExplorerStore` can circe-encode and write to
      * IndexedDB. The facade objects aren't directly serializable, so node/edge data is pulled
      * out into `FullSerializableNode`/`SerializableEdge` here. See `fromFullSnapshot` for the
      * reverse direction.
      */
    def toFullSnapshot(snap: NamespaceSnapshot): FullSnapshot = {
      val nodes = snap.nodes.map { visNode =>
        val ext = visNode.asInstanceOf[QueryUiVisNodeExt]
        val xOpt = visNode.asInstanceOf[js.Dynamic].x.asInstanceOf[js.UndefOr[Double]].toOption
        val yOpt = visNode.asInstanceOf[js.Dynamic].y.asInstanceOf[js.UndefOr[Double]].toOption
        FullSerializableNode(
          ext.uiNode.id,
          ext.uiNode.hostIndex,
          ext.uiNode.label,
          ext.uiNode.properties,
          xOpt,
          yOpt,
          snap.pinnedNodes.contains(ext.uiNode.id),
        )
      }.toSeq
      val edges = snap.edges.map { visEdge =>
        val ext = visEdge.asInstanceOf[QueryUiVisEdgeExt]
        SerializableEdge(ext.uiEdge, ext.isSyntheticEdge)
      }.toSeq
      val clusters = collapsedClusterIds(snap.history)
      val serializedClusters = snap.history.past.reverse.collect {
        case QueryUiEvent.Collapse(nodeIds, clusterId, name) if clusters.contains(clusterId) =>
          SerializableCluster(nodeIds, clusterId, name)
      }
      FullSnapshot(
        nodes = nodes,
        edges = edges,
        history = snap.history,
        query = snap.query,
        foundNodesCount = snap.foundNodesCount,
        foundEdgesCount = snap.foundEdgesCount,
        atTime = snap.atTime,
        pinnedNodes = snap.pinnedNodes,
        viewPosition = (snap.viewPosition.x, snap.viewPosition.y),
        viewScale = snap.viewScale,
        layout = snap.layout match {
          case NetworkLayout.Graph => "graph"
          case NetworkLayout.Tree => "tree"
        },
        collapsedClusters = serializedClusters,
        clusterPositions = snap.clusterPositions.view.mapValues(p => (p.x, p.y)).toMap,
        resultsEntries = snap.resultsEntries.map { entry =>
          // Errors surface as toasts, never as history entries — `wasError` remains only
          // for persisted-format compatibility (old snapshots may still carry it).
          SerializableHistoryEntry(
            query = entry.content.queryEcho,
            pinned = entry.pinned,
            timeLabel = entry.timeLabel,
            wasError = false,
            errorMessage = None,
          )
        },
        resultsCurrentIdx = snap.resultsCurrentIdx,
        resultsCollapsed = snap.resultsCollapsed,
        cards = snap.cards,
        expandedCardIdx = snap.expandedCardIdx,
        savedAt = js.Date.now(),
      )
    }

    /** Convert a `FullSnapshot` loaded from `ExplorerStore` (IndexedDB) back into a
      * `NamespaceSnapshot`, rebuilding `vis.Node`/`vis.Edge` facade objects via
      * `nodeUi2Vis`/`edgeUi2Vis` so it can be applied to the canvas. Reverse of
      * `toFullSnapshot`.
      */
    def fromFullSnapshot(snap: FullSnapshot): NamespaceSnapshot = {
      import js.JSConverters._
      val visNodes = snap.nodes.map { sn =>
        val pos = for { x <- sn.x; y <- sn.y } yield CanvasPosition(x, y)
        val uiNode = UiNode[String](sn.id, sn.hostIndex, sn.label, sn.properties)
        val node = nodeUi2Vis(uiNode, pos)
        if (sn.fixed) node.asInstanceOf[js.Dynamic].fixed = true
        node
      }.toJSArray
      val visEdges =
        snap.edges.map(se => edgeUi2Vis(se.uiEdge, if (se.isSynthetic) EdgeKind.Synthetic else EdgeKind.Real)).toJSArray
      NamespaceSnapshot(
        nodes = visNodes,
        edges = visEdges,
        query = snap.query,
        history = snap.history,
        foundNodesCount = snap.foundNodesCount,
        foundEdgesCount = snap.foundEdgesCount,
        atTime = snap.atTime,
        pinnedNodes = snap.pinnedNodes,
        viewPosition = CanvasPosition(snap.viewPosition._1, snap.viewPosition._2),
        viewScale = snap.viewScale,
        layout = snap.layout match {
          case "tree" => NetworkLayout.Tree
          case _ => NetworkLayout.Graph
        },
        collapsedClusters = snap.collapsedClusters.map(c => CollapsedCluster(c.nodeIds, c.clusterId, c.name)),
        clusterPositions = snap.clusterPositions.view.mapValues { case (x, y) => CanvasPosition(x, y) }.toMap,
        resultsEntries = snap.resultsEntries.map { entry =>
          val outcome =
            if (entry.wasError) ResultOutcome.Restored(entry.errorMessage)
            else ResultOutcome.Restored(None)
          HistoryEntry(
            content =
              ResultsContent(outcome, entry.query, guessQueryLanguage(entry.query), runId = ResultsContent.nextRunId()),
            pinned = entry.pinned,
            timeLabel = entry.timeLabel,
          )
        }.toVector,
        resultsCurrentIdx = snap.resultsCurrentIdx,
        resultsCollapsed = snap.resultsCollapsed,
        cards = snap.cards,
        expandedCardIdx = snap.expandedCardIdx,
      )
    }

    def snapshotFor(state: State): Option[(String, NamespaceSnapshot)] = {
      val nsKey = namespaceKeyFor(state.namespace)
      network.map { _ =>
        val positions = visualization.readNodePositions()
        val nodesWithPositions = props.graphData.nodeSet.get().map { node =>
          positions.get(node.id.toString).fold(node) { case (x, y) =>
            js.Object
              .assign(js.Dynamic.literal(), node, js.Dynamic.literal(x = x, y = y))
              .asInstanceOf[vis.Node]
          }
        }
        val (persistedCards, persistedExpandedIdx) = cardsStore.snapshotCards
        val clusterIds = collapsedClusterIds(state.history)
        val liveClusters = state.history.past.reverse.collect {
          case QueryUiEvent.Collapse(nodeIds, clusterId, name) if clusterIds.contains(clusterId) =>
            CollapsedCluster(nodeIds, clusterId, name)
        }
        nsKey -> NamespaceSnapshot(
          nodes = nodesWithPositions,
          edges = props.graphData.edgeSet.get(),
          query = state.query,
          history = state.history,
          foundNodesCount = state.foundNodesCount,
          foundEdgesCount = state.foundEdgesCount,
          atTime = state.atTime,
          pinnedNodes = pinTracker.current,
          viewPosition = network
            .map { net =>
              val p = net.getViewPosition()
              CanvasPosition(p.x, p.y)
            }
            .getOrElse(CanvasPosition(0d, 0d)),
          viewScale = network.map(_.getScale()).getOrElse(1d),
          layout = layout,
          collapsedClusters = liveClusters,
          clusterPositions = readClusterPositions(state.history).view.mapValues { case (x, y) =>
            CanvasPosition(x, y)
          }.toMap,
          // Nothing populates `resultsHistory` since the drawer surface was removed, and
          // `applySnapshot` no longer restores these fields — persist them empty (the fields
          // stay in the snapshot format for compatibility).
          resultsEntries = Vector.empty,
          resultsCurrentIdx = -1,
          resultsCollapsed = resultsCollapsedVar.now(),
          // One call for both: cards that must not outlive the session drop out here (a
          // background-query tap card — its server-side relay is gone by the next load), and
          // the expanded index is taken after that drop.
          cards = persistedCards,
          expandedCardIdx = persistedExpandedIdx,
        )
      }
    }

    def snapshotCurrentNamespace(): Option[(String, NamespaceSnapshot)] =
      snapshotFor(stateVar.now())

    def persistCurrentNamespace(): Unit =
      snapshotCurrentNamespace().foreach { case (k, v) =>
        ExplorerStore.save(k, toFullSnapshot(v))
      }

    /** Reset the canvas and all namespace-scoped UI state to empty — nodes, edges, history,
      * results, pins, context menu, and the query-count/pending-query trackers. Does not touch
      * persistence (`namespaceSnapshots`/`ExplorerStore`) or the query text/namespace/atTime
      * fields; callers that are dropping a namespace entirely handle those themselves.
      */
    def clearCanvas(): Unit = {
      props.graphData.nodeSet.remove(props.graphData.nodeSet.getIds())
      props.graphData.edgeSet.remove(props.graphData.edgeSet.getIds())
      stateVar.update(
        _.copy(
          history = History.empty,
          foundNodesCount = None,
          foundEdgesCount = None,
          runningQueryCount = 0,
          pendingTextQueries = Set.empty,
        ),
      )
      pinTracker.resetStateOnly(Set.empty)
      contextMenuVar.set(None)
      resultsVar.set(None)
      resultsHistory.entries.set(Vector.empty)
      resultsHistory.currentIdx.set(-1)
      resultsCollapsedVar.set(false)
      // Reset means reset: close every card through the normal close path, which also
      // frees tap subscriptions and disables graph-tap definitions server-side.
      cardsStore.closeAllCards()
      pendingTabularOpensVar.set(Set.empty)
      pendingTabularRestartsVar.set(Set.empty)
    }

    /** Apply a saved namespace view to the canvas: disable physics, re-add nodes/
      * edges, clusters and pins, restore the results history, re-fetch properties,
      * and finally recenter the viewport. Shared by the on-reload restore
      * ([[afterNetworkInit]]) and the namespace-switch restore ([[setNamespace]]).
      *
      * @param pending by-name; the namespace snapshot lookup. `ExplorerStore.load` reads
      *        IndexedDB asynchronously, so this yields a `Future` — `None` if no snapshot
      *        is stored for the namespace.
      * @param namespace the namespace these results belong to (also written to state).
      * @param reapplyAppearancesEagerly re-derive node appearances before the async
      *        property re-fetch. Safe on a namespace switch (config already loaded);
      *        skipped on first load, where the appearance config may still be loading.
      * @param stillCurrent checked once `pending` resolves and again after the two
      *        deferred animation frames, so a restore superseded by a newer `setNamespace`
      *        call (see its `setNamespaceVersion` guard) can never clobber state applied by
      *        that newer switch. Every caller passes a `setNamespaceVersion`-based guard,
      *        including the page-load restore — its IndexedDB read is async, so a user
      *        namespace switch can race it.
      */
    def applySnapshot(
      pending: => Future[Option[NamespaceSnapshot]],
      namespace: NamespaceParameter,
      reapplyAppearancesEagerly: Boolean,
      stillCurrent: () => Boolean,
    ): Unit =
      pending.foreach { snapshotOpt =>
        // Only take ownership of restoringVar while still current: a superseded restore that
        // set it true here would never reach the guarded clear below, leaving the loading
        // spinner stuck on after the newer restore already finished.
        if (stillCurrent()) {
          restoringVar.set(true)
          val _ = window.requestAnimationFrame { (_: Double) =>
            val _ = window.requestAnimationFrame { (_: Double) =>
              // If a newer restore has since started, it now owns restoringVar — leave it
              // alone so this stale restore can't clear it out from under the newer one.
              if (stillCurrent())
                try snapshotOpt.foreach { snapshot =>
                  if (snapshot.layout != layout) {
                    layout = snapshot.layout
                    applyLayoutMode(layout)
                  }
                  if (!stateVar.now().animating)
                    network.foreach(_.setOptions(new vis.Network.Options {
                      override val physics = new vis.Network.Options.Physics { override val enabled = false }
                    }))
                  props.graphData.nodeSet.add(snapshot.nodes)
                  props.graphData.edgeSet.add(snapshot.edges)
                  snapshot.collapsedClusters.foreach { c =>
                    collapseIntoCluster(c.nodeIds, c.clusterId, c.name)
                  }
                  network.foreach { net =>
                    snapshot.clusterPositions.foreach { case (clusterId, CanvasPosition(x, y)) =>
                      if (net.isCluster(clusterId)) net.moveNode(clusterId, x, y)
                    }
                  }
                  pinTracker.resetStateOnly(snapshot.pinnedNodes)
                  snapshot.pinnedNodes.foreach(visualization.pinNode)
                  stateVar.update(
                    _.copy(
                      query = snapshot.query,
                      queryBarColor = None,
                      history = snapshot.history,
                      animating = false,
                      foundNodesCount = snapshot.foundNodesCount,
                      foundEdgesCount = snapshot.foundEdgesCount,
                      atTime = snapshot.atTime,
                      namespace = namespace,
                    ),
                  )
                  if (reapplyAppearancesEagerly) reapplyAppearances()
                  // `snapshot.resultsEntries` is deliberately ignored (the field remains in the
                  // snapshot format for compatibility): the surface that displayed restored
                  // results history is gone, and re-running the entries registered invisible
                  // pending text queries that blocked new runs. The card system's own
                  // persistence below is the replacement.
                  resultsCollapsedVar.set(snapshot.resultsCollapsed)
                  restoreCards(snapshot.cards, snapshot.expandedCardIdx)
                  refetchNodeProperties(namespace, snapshot.atTime)
                  window.requestAnimationFrame { _ =>
                    network.foreach(
                      _.moveTo(
                        new vis.MoveToOptions {
                          override val position = new vis.Position {
                            val x = snapshot.viewPosition.x
                            val y = snapshot.viewPosition.y
                          }
                          override val scale = snapshot.viewScale
                        },
                      ),
                    )
                  }
                } finally restoringVar.set(false)
            }
          }
        }
      }

    /** Cluster ids currently collapsed, per the applied (past) history events */
    def collapsedClusterIds(history: History[QueryUiEvent]): Set[String] =
      history.past.reverse.foldLeft(Set.empty[String]) {
        case (acc, QueryUiEvent.Collapse(_, clusterId, _)) => acc + clusterId
        case (acc, QueryUiEvent.Expand(_, clusterId, _)) => acc - clusterId
        case (acc, _) => acc
      }

    /** Positions of the currently collapsed cluster nodes. These live in the vis
      * network, not the DataSet, so [[GraphVisualization.readNodePositions]] does
      * not see them.
      */
    def readClusterPositions(history: History[QueryUiEvent]): Map[String, (Double, Double)] =
      network.fold(Map.empty[String, (Double, Double)]) { net =>
        import js.JSConverters._
        val ids = collapsedClusterIds(history).filter(net.isCluster(_)).toSeq
        net
          .getPositions(ids.map(id => id: vis.IdType).toJSArray)
          .map { case (clusterId, pos) => clusterId -> ((pos.x, pos.y)) }
          .toMap
      }

    // --- WebSocket client management ---

    def namespaceKeyFor(ns: NamespaceParameter): String = ns.namespaceId

    def namespaceOptFor(ns: NamespaceParameter): Option[String] =
      if (ns == NamespaceParameter.defaultNamespaceParameter) None else Some(ns.namespaceId)

    /** Get or create a V1 websocket client for the given namespace.
      * The namespace is passed explicitly to avoid reading stale values from
      * stateVar.now() inside Laminar transaction callbacks (see Airstream #39).
      */
    def getWebSocketClient(namespace: NamespaceParameter): Future[WebSocketQueryClient] = {
      val nsKey = namespaceKeyFor(namespace)
      val nsOpt = namespaceOptFor(namespace)
      val existing = wsClients.getOrElse(nsKey, Future.failed(new Exception("Client not initialized")))
      existing.value match {
        case Some(Success(client)) if client.webSocket.readyState == dom.WebSocket.OPEN => ()
        case None => () // still connecting
        case Some(_) =>
          val client = props.routes.queryProtocolClient(nsOpt)
          val clientReady = Promise[WebSocketQueryClient]()
          val webSocket = client.webSocket

          webSocket
            .addEventListener[dom.MessageEvent]("open", (_: dom.MessageEvent) => clientReady.trySuccess(client))
          webSocket.addEventListener[dom.Event](
            "error",
            (_: dom.Event) =>
              clientReady.tryFailure(new Exception(s"WebSocket connection to `${webSocket.url}` failed")),
          )
          webSocket.addEventListener[dom.CloseEvent](
            "close",
            (_: dom.CloseEvent) =>
              clientReady.tryFailure(new Exception(s"WebSocket connection to `${webSocket.url}` was closed")),
          )

          wsClients(nsKey) = clientReady.future
      }
      wsClients.getOrElse(nsKey, existing)
    }

    /** Get or create a V2 websocket client for the given namespace.
      * See [[getWebSocketClient]] for why the namespace is passed explicitly.
      */
    def getWebSocketClientV2(namespace: NamespaceParameter): Future[V2WebSocketQueryClient] = {
      val nsKey = namespaceKeyFor(namespace)
      val nsOpt = namespaceOptFor(namespace)
      val existing = wsClientsV2.getOrElse(nsKey, Future.failed(new Exception("V2 client not initialized")))
      existing.value match {
        case Some(Success(client)) if client.webSocket.readyState == dom.WebSocket.OPEN => ()
        case None => () // still connecting
        case Some(_) =>
          val client = props.routes.queryProtocolClientV2(nsOpt)
          val clientReady = Promise[V2WebSocketQueryClient]()
          val webSocket = client.webSocket

          webSocket.addEventListener[dom.Event]("open", (_: dom.Event) => clientReady.trySuccess(client))
          webSocket.addEventListener[dom.Event](
            "error",
            (_: dom.Event) =>
              clientReady.tryFailure(new Exception(s"WebSocket connection to `${webSocket.url}` failed")),
          )
          webSocket.addEventListener[dom.CloseEvent](
            "close",
            (_: dom.CloseEvent) =>
              clientReady.tryFailure(new Exception(s"WebSocket connection to `${webSocket.url}` was closed")),
          )

          wsClientsV2(nsKey) = clientReady.future
      }
      wsClientsV2.getOrElse(nsKey, existing)
    }

    // --- Save helpers ---

    def saveSampleQueries(sqs: Vector[SampleQuery]): Unit = {
      val previous = stateVar.now().sampleQueries
      stateVar.update(_.copy(sampleQueries = sqs))
      props.dataService.queryUiConfigDispatch.onNext(
        QueryUiConfigService.SaveSampleQueries(
          sqs,
          replyTo = Observer[SaveResult] {
            case SaveSucceeded =>
              toastVar.set(Some(ToastMessage("Sample queries saved", ToastVariant.Success)))
            case SaveFailed(message) =>
              stateVar.update(_.copy(sampleQueries = previous))
              toastVar.set(Some(ToastMessage(s"Save failed: $message", ToastVariant.Error)))
          },
        ),
      )
    }

    // --- Node appearance and quick queries ---

    def quickQueriesFor(node: UiNode[String]): Seq[V2QuickQuery] =
      stateVar.now().uiNodeQuickQueries.collect {
        case V2UiNodeQuickQuery(predicate, qq) if predicate.matches(node) => qq
      }

    def appearanceFor(node: UiNode[String]): (String, vis.NodeOptions.Icon) = {
      val (sizeOpt, iconOpt, colorOpt, labelDescOpt) = stateVar
        .now()
        .uiNodeAppearances
        .find(_.predicate.matches(node))
        .map(appearance => (appearance.size, appearance.icon, appearance.color, appearance.label))
        .getOrElse((None, None, None, None))

      val visIcon = new vis.NodeOptions.Icon {
        override val face = iconFontFace
        override val color =
          colorOpt.getOrElse[String](props.hostColors(Math.floorMod(node.hostIndex, props.hostColors.length)))
        override val code = iconOpt.getOrElse[String]("\uf3a6")
        override val size = sizeOpt.getOrElse[Double](30.0)
      }

      val uiLabel = labelDescOpt match {
        case Some(UiNodeLabel.Constant(lbl)) => lbl
        case Some(UiNodeLabel.Property(key, prefix)) if node.properties.contains(key) =>
          val prop = node.properties(key)
          val propVal = prop.asString getOrElse prop.noSpaces
          prefix.getOrElse("") + propVal
        case _ => node.label
      }

      uiLabel -> visIcon
    }

    // --- Conversion helpers ---

    def nodeUi2Vis(node: UiNode[String], startingPosition: Option[CanvasPosition]): vis.Node = {
      val (uiLabel, iconStyle) = appearanceFor(node)

      new QueryUiVisNodeExt {
        override val id = node.id
        override val label = uiLabel
        override val icon = iconStyle
        override val uiNode = node

        override val x = startingPosition match {
          case Some(pos) => pos.x
          case None => js.undefined
        }
        override val y = startingPosition match {
          case Some(pos) => pos.y
          case None => js.undefined
        }

        override val title: js.UndefOr[js.|[String, dom.HTMLElement]] =
          CanvasSearch.tooltip(node, props.showHostInTooltip, activeSearchTerm())
        override val font: js.UndefOr[js.|[String, vis.Font]] =
          searchLabelFont(CanvasSearch.matches(node, activeSearchTerm())): js.|[String, vis.Font]
      }
    }

    def edgeId(edge: UiEdge[String]): String =
      s"${edge.from}-${edge.edgeType}->${edge.to}"

    def edgeUi2Vis(edge: UiEdge[String], kind: EdgeKind): vis.Edge = {
      val isSyn = EdgeKind.isSynthetic(kind)
      new QueryUiVisEdgeExt {
        override val id = edgeId(edge)
        override val from = edge.from
        override val to = edge.to
        override val label = if (props.showEdgeLabels) edge.edgeType else js.undefined
        override val arrows = if (edge.isDirected) "to" else ""
        override val smooth = isSyn
        override val uiEdge = edge
        override val isSyntheticEdge = isSyn
        override val color = if (isSyn) "purple" else js.undefined
        override val dashes = if (isSyn) true else js.undefined
      }
    }

    // --- History event application ---

    /** Collapse the given nodes into a vis cluster. Used when applying Collapse
      * history events and when rebuilding clusters on namespace-snapshot restore.
      * Does not touch physics; callers decide whether a re-settle is wanted.
      */
    def collapseIntoCluster(nodes: Seq[String], clusterId: String, name: String): Unit = {
      import js.JSConverters._
      val nodeIds: Set[vis.IdType] = nodes.map(id => id: vis.IdType).toSet
      network.foreach(_.cluster(new vis.ClusterOptions {
        override val joinCondition =
          Some[js.Function1[js.Any, Boolean]]((n: js.Any) => nodeIds.contains(n.asInstanceOf[vis.Node].id)).orUndefined

        override val processProperties = Some[js.Function3[js.Any, js.Any, js.Any, js.Any]] {
          (clusterOptionsAny: js.Any, childNodes: js.Any, childEdges: js.Any) =>
            trait MutableClusterOptions extends js.Object {
              var id: js.UndefOr[vis.IdType]
              var label: js.UndefOr[String]
              var title: js.UndefOr[String]
              var collapsedNodes: js.UndefOr[js.Array[String]]
            }

            val clusterOptions = clusterOptionsAny.asInstanceOf[MutableClusterOptions]
            clusterOptions.id = clusterId
            clusterOptions.label = name
            clusterOptions.collapsedNodes = nodes.toJSArray

            clusterOptions
        }.orUndefined

        override val clusterNodeProperties = new vis.NodeOptions {
          override val icon = new vis.NodeOptions.Icon {
            override val code = "\uf413"
            override val size = 54
          }
        }
      }))
    }

    implicit lazy val queryUiEvent: History.Event[QueryUiEvent] = new History.Event[QueryUiEvent] {
      import QueryUiEvent._
      import js.JSConverters._

      def applyEvent(event: QueryUiEvent): Unit = event match {
        case Add(nodes, edges, updateNodes, syntheticEdges, explodeFromId) =>
          // Skip physics when the event is update-only (no new nodes/edges) so editing a
          // node's properties doesn't kick off a layout pass and send nodes flying around.
          val hasNewContent = nodes.nonEmpty || edges.nonEmpty || syntheticEdges.nonEmpty
          def body(): Unit = {
            val posOpt: Option[CanvasPosition] = explodeFromId.flatMap { startingId =>
              Option(props.graphData.nodeSet.get(startingId)).map { _ =>
                val bb = network.get.getBoundingBox(startingId)
                CanvasPosition((bb.left + bb.right) / 2, (bb.top + bb.bottom) / 2)
              }
            }

            props.graphData.nodeSet.add(nodes.map(nodeUi2Vis(_, posOpt)).toJSArray)
            props.graphData.edgeSet.add(edges.map(edgeUi2Vis(_, EdgeKind.Real)).toJSArray)
            props.graphData.edgeSet.add(syntheticEdges.map(edgeUi2Vis(_, EdgeKind.Synthetic)).toJSArray)
            props.graphData.nodeSet.update(updateNodes.map(nodeUi2Vis(_, None)).toJSArray)

            if (layout == NetworkLayout.Tree) {
              network.get.setOptions(new vis.Network.Options {
                override val nodes = new vis.NodeOptions {
                  override val shape = "icon"
                }
              })
            }
          }
          if (hasNewContent) withPhysics()(body()) else body()

        case Remove(nodes, edges, _, syntheticEdges, _) =>
          props.graphData.nodeSet.remove(nodes.map(n => n.id: vis.IdType).toJSArray)
          props.graphData.edgeSet.remove(edges.map(e => edgeId(e): vis.IdType).toJSArray)
          props.graphData.edgeSet.remove(syntheticEdges.map(e => edgeId(e): vis.IdType).toJSArray)
          pinTracker.removeNodes(nodes.map(_.id))
          ()

        case Collapse(nodes, clusterId, name) =>
          withPhysics() {
            collapseIntoCluster(nodes, clusterId, name)
          }
          scheduleSearchRecompute()

        case Expand(_, clusterId, _) =>
          withPhysics() {
            network.get.openCluster(clusterId)
          }
          scheduleSearchRecompute()

        case Checkpoint(_) =>

        case Layout(positions) =>
          pinTracker.resetStateOnly(positions.collect { case (id, NodePosition(_, _, true)) => id }.toSet)
          for ((nodeId, NodePosition(x, y, isFixed)) <- positions) {
            val nodeExists = props.graphData.nodeSet.get(nodeId) != null
            val isCluster = network.exists(_.isCluster(nodeId))
            if (nodeExists || isCluster) {
              visualization.setNodePosition(nodeId, x, y)
              // Pin updates write to the DataSet, which would create a phantom
              // entry for a cluster id — clusters only get their position moved
              if (isCluster) ()
              else if (isFixed) visualization.pinNode(nodeId)
              else visualization.unpinNode(nodeId)
            }
          }
      }

      def invert(event: QueryUiEvent) = event.invert
    }

    // --- History management ---

    def updateHistory(
      update: History[QueryUiEvent] => Option[History[QueryUiEvent]],
      callback: () => Unit = () => (),
    ): Unit = {
      stateVar.update(s => update(s.history).fold(s)(h => s.copy(history = h)))
      persistenceDirty = true
      callback()
    }

    def downloadHistoryFile(history: History[QueryUiEvent], fileName: String): Unit =
      DownloadUtils.downloadFile(HistoryJsonSchema.encode(history), fileName, "application/json")

    def uploadHistory(files: dom.FileList): Unit = {
      val file = if (files.length != 1) {
        val msg = s"Expected one file, but got ${files.length}"
        toastVar.set(Some(ToastMessage(msg, ToastVariant.Error)))
        return
      } else {
        files(0)
      }

      if (file.`type` != "application/json") {
        val msg = s"Expected JSON file, but `${file.name}' has type '${file.`type`}'."
        toastVar.set(Some(ToastMessage(msg, ToastVariant.Error)))
        return
      }

      val reader = new dom.FileReader()
      reader.onload = (e: dom.ProgressEvent) => {
        val jsonStr = e.target.asInstanceOf[dom.FileReader].result.asInstanceOf[String]
        HistoryJsonSchema.decode(jsonStr) match {
          case Validated.Valid(hist) =>
            val msg = """Uploading this history will erase your existing one.
                        |
                        |Do you wish to continue?""".stripMargin
            if (window.confirm(msg)) {
              // Replaying onto a non-empty canvas throws on the first Add whose
              // node already exists (vis DataSet duplicate-id), aborting the
              // replay mid-way. Start from a blank canvas like setAtTime does.
              props.graphData.nodeSet.remove(props.graphData.nodeSet.getIds())
              props.graphData.edgeSet.remove(props.graphData.edgeSet.getIds())
              pinTracker.resetStateOnly(Set.empty)
              stateVar.update(_.copy(history = hist))
              hist.past.reverse.foreach(queryUiEvent.applyEvent(_))
              // Persist only after the events are applied to the canvas, so the saved
              // snapshot's nodes/edges match the uploaded history rather than the old graph.
              persistCurrentNamespace()
            }

          case Validated.Invalid(errs) =>
            val msg = s"Malformed JSON history file:${errs.toList.mkString("\n  ", "\n  ", "")}"
            toastVar.set(Some(ToastMessage(msg, ToastVariant.Error)))
        }
      }
      reader.readAsText(file)
    }

    // --- SVG / download ---

    def downloadSvgSnapshot(fileName: String = "graph.svg"): Unit = {
      val positions = network.get.getPositions(props.graphData.nodeSet.getIds())
      SvgSnapshot(props.graphData, positions, fontFace = iconFontFace).map { svgElement =>
        val tempContainer = document.createElement("div")
        tempContainer.setAttribute("style", "position: absolute; visibility: hidden; pointer-events: none;")
        document.body.appendChild(tempContainer)
        tempContainer.appendChild(svgElement)

        val svgEl = svgElement.asInstanceOf[dom.svg.SVG]
        val bbox = svgEl.getBBox()
        val padding = 10
        val viewBoxMinX = bbox.x - padding
        val viewBoxMinY = bbox.y - padding
        val viewBoxWidth = bbox.width + 2 * padding
        val viewBoxHeight = bbox.height + 2 * padding
        svgEl.setAttribute("viewBox", s"$viewBoxMinX $viewBoxMinY $viewBoxWidth $viewBoxHeight")
        svgEl.setAttribute("width", s"${viewBoxWidth}px")
        svgEl.setAttribute("height", s"${viewBoxHeight}px")

        val blob = new dom.Blob(
          js.Array(tempContainer.innerHTML),
          new dom.BlobPropertyBag { `type` = "image/svg" },
        )

        document.body.removeChild(tempContainer)

        val a = document.createElement("a").asInstanceOf[dom.HTMLAnchorElement]
        a.setAttribute("download", fileName)
        a.setAttribute("href", dom.URL.createObjectURL(blob))
        a.setAttribute("target", "_blank")
        a.click()
      }
      ()
    }

    def makeSnapshot(): History[QueryUiEvent] = {
      val nodes: Seq[UiNode[String]] = props.graphData.nodeSet
        .get()
        .toSeq
        .map(_.asInstanceOf[QueryUiVisNodeExt].uiNode)

      val (syntheticEdges, edges) = props.graphData.edgeSet
        .get()
        .toSeq
        .map(_.asInstanceOf[QueryUiVisEdgeExt])
        .partition(_.isSyntheticEdge)

      History(
        past = List(QueryUiEvent.Add(nodes, edges.map(_.uiEdge), Seq.empty, syntheticEdges.map(_.uiEdge), None)),
        future = List(),
      )
    }

    // JSON-LD output has no positions, so there is nothing to capture in history
    def downloadGraphJsonLd(): Unit =
      DownloadUtils.downloadGraphJsonLd(props.graphData.nodeSet, props.graphData.edgeSet)

    // --- Query logic ---

    lazy val queryRunner: QueryRunner = props.queryMethod match {
      case QueryMethod.Restful => new QueryRunner.RestV1(props.routes)
      case QueryMethod.RestfulV2 => new QueryRunner.RestV2(props.routes)
      case QueryMethod.WebSocket => new QueryRunner.WebSocketV1(getWebSocketClient)
      case QueryMethod.WebSocketV2 => new QueryRunner.WebSocketV2(getWebSocketClientV2)
    }

    // ── Query UI helpers: each applies one UI side effect around a query's Future ──

    /** Method syntax for the query UI helpers that wrap a query's Future. */
    implicit class QueryFutureUiOps[A](fut: Future[A]) {

      /** Counts this future as a running query (by incrementing [[State.runningQueryCount]] and asynchronously
        * decrementing it when this future completes). Returns this same future.
        */
      def countedAsRunningQuery: Future[A] = {
        stateVar.update(s => s.copy(runningQueryCount = s.runningQueryCount + 1))
        fut.onComplete(_ => stateVar.update(s => s.copy(runningQueryCount = s.runningQueryCount - 1)))
        fut
      }

      /** Arranges for the query input box to show the outcome of this future: on success outcome, the
        * input briefly flashes the color chosen by `successColor` (or doesn't change if it picks `None`);
        * on failure outcome, the query input turns red until the next submission. Returns this same future.
        */
      def withQueryBarColorChange(successColor: A => Option[String]): Future[A] = {
        fut.onComplete {
          case Success(value) =>
            successColor(value).foreach { color =>
              stateVar.update(_.copy(queryBarColor = Some(color)))
              window.setTimeout(() => stateVar.update(_.copy(queryBarColor = None)), 750)
            }
          case Failure(_) =>
            stateVar.update(_.copy(queryBarColor = Some(Styles.queryResultError)))
        }
        fut
      }
    }

    /** Method syntax for the query UI helpers that wrap a [[RunningQuery]]. */
    implicit class RunningQueryUiOps[A](running: RunningQuery[A]) {

      /** Returns `running`, after registering it as a pending text query until it completes. The
        * top bar's cancel button cancels pending text queries, and [[rejectIfTextQueryPending]]
        * refuses new submissions while any exist. Only WebSocket queries can be cancelled, so
        * REST queries are returned without being registered.
        */
      def trackPendingTextQuery: RunningQuery[A] = {
        running match {
          case ws: RunningQuery.WebSocket[A] =>
            stateVar.update(s => s.copy(pendingTextQueries = s.pendingTextQueries + ws))
            ws.future.onComplete(_ => stateVar.update(s => s.copy(pendingTextQueries = s.pendingTextQueries - ws)))
          case _: RunningQuery.Rest[A] => ()
        }
        running
      }
    }

    /** Returns true, after alerting the user, if a pending text query exists. */
    def rejectIfTextQueryPending(): Boolean =
      if (stateVar.now().pendingTextQueries.isEmpty) false
      else {
        window.alert(
          """You have a pending text query. You must cancel it before issuing another query.
            |Pending queries can be cancelled by clicking on the spinning loader in the top right.
            |""".stripMargin,
        )
        true
      }

    /** After the user confirms, cancels every pending text query (see [[trackPendingTextQuery]]).
      * Over REST, alerts the user that queries can't be cancelled instead.
      */
    def cancelPendingTextQueries(): Unit =
      props.queryMethod match {
        case QueryMethod.WebSocket | QueryMethod.WebSocketV2 =>
          val pending = stateVar.now().pendingTextQueries
          if (pending.nonEmpty && window.confirm(s"Cancel ${pending.size} running query execution(s)?"))
            pending.foreach(_.cancel())
        case QueryMethod.Restful | QueryMethod.RestfulV2 =>
          window.alert("You cannot cancel queries when issuing queries through the REST api")
      }

    /** After the user confirms, cancels every query running over the current namespace's
      * WebSocket connection, including canvas queries that aren't pending text queries.
      */
    def cancelAllRunningQueries(): Unit = {
      val cancellers = queryRunner.activeQueryCancellers(stateVar.now().namespace)
      if (cancellers.nonEmpty && window.confirm(s"Cancel ${cancellers.size} running query execution(s)?"))
        cancellers.foreach(_())
    }

    // ── Query runs: each sends one query and routes its results to one part of the UI ──

    /** Prepares the UI for a run of `query` and returns true, unless `query` is blank or a pending
      * text query is in flight; then returns false (after alerting the user, in the pending
      * case) without changing anything. Preparing clears the current live results, the canvas's
      * found-node/edge counts and the query bar's color.
      */
    def beginRun(query: String): Boolean =
      if (query.isBlank || rejectIfTextQueryPending()) false
      else {
        stateVar.update(_.copy(foundNodesCount = None, foundEdgesCount = None, queryBarColor = None))
        resultsVar.set(None)
        true
      }

    /** Given a query, returns the language to run it as. Runners that can't run Gremlin run every
      * query as Cypher, so a Cypher query the guess misses (e.g. one starting with a comment)
      * still runs.
      */
    def runLanguage(query: String): QueryLanguage =
      if (queryRunner.supportsGremlin) guessQueryLanguage(query) else QueryLanguage.Cypher

    /** Runs a text query against `namespace` at the current time, and shows its results in a
      * card, updating the card as batches arrive. `OBSERVE <name>` runs a wiretap of the standing
      * query `<name>`. Prepares the UI first (see [[beginRun]]). When the query finishes, flashes
      * the query bar and shows the result-count overlay; if it fails, shows an error toast.
      *
      * If `queryName` is given (the name of a quick query), the card shows it as its title in
      * place of the query text.
      *
      * Returns `None` when the run was rejected without starting (see [[beginRun]]) — callers
      * that claim per-run state (e.g. a card's edit association) must not do so in that case.
      * Otherwise returns a Future that completes when the query finishes.
      */
    def runTextQueryIntoCard(
      rawQuery: String,
      namespace: NamespaceParameter = stateVar.now().namespace,
      parameters: Map[String, Json] = Map.empty,
      queryName: Option[String] = None,
    ): Option[Future[Unit]] = {
      val query = expandObserveShorthand(rawQuery)
      if (!beginRun(query)) return None
      val language = runLanguage(query)
      val atTime = stateVar.now().atTime
      // One run identity for every emission of this submission; the revision bump per
      // batch is what lets downstream `.distinctBy((runId, revision))` see new batches
      // without deep-comparing the growing result buffer.
      val runId = ResultsContent.nextRunId()
      var revision: Int = 0
      var lastResultCount: Int = 0
      def showBatch(outcome: ResultOutcome, resultCount: Int): Unit = {
        lastResultCount = resultCount
        revision += 1
        resultsVar.set(Some(ResultsContent(outcome, query, language, runId, revision, queryName)))
      }
      val running: RunningQuery[Option[Unit]] = language match {
        case QueryLanguage.Cypher =>
          queryRunner.runCypherTextQuery(query, parameters, namespace, atTime)(r =>
            showBatch(ResultOutcome.Tabular(r), r.results.size),
          )
        case QueryLanguage.Gremlin =>
          queryRunner.runGremlinTextQuery(query, parameters, namespace, atTime)(v =>
            showBatch(ResultOutcome.TextResults(v), v.size),
          )
      }

      Some(
        running.trackPendingTextQuery.future.countedAsRunningQuery
          .withQueryBarColorChange(outcome =>
            Some(if (outcome.isEmpty) Styles.queryResultEmpty else Styles.queryResultSuccess),
          )
          .transform {
            case Success(outcome) =>
              // A cancelled query gets the distinct empty state.
              if (outcome.isEmpty)
                resultsVar.update {
                  case Some(c) => Some(c.copy(outcome = ResultOutcome.toEmpty(c.outcome), revision = c.revision + 1))
                  case None =>
                    Some(
                      ResultsContent(
                        ResultOutcome.EmptyResult(wasTabular = true, Nil),
                        query,
                        language,
                        runId,
                        queryName = queryName,
                      ),
                    )
                }
              // Ephemeral result-count overlay trigger (design doc §5): fires the indicator's
              // fade-in, which then displays the live canvas node/edge counters.
              resultCountBus.emit(ResultCountEvent(lastResultCount, nodeCount = None))
              Success(())
            case Failure(err) =>
              showQueryError(Option(err.getMessage).getOrElse(""))
              Failure(err)
          },
      )
    }

    /** Runs a text query against the current namespace and time for its side effects only: its
      * results are discarded, and only the query bar's color flash signals completion.
      * `OBSERVE <name>` runs a wiretap of the standing query `<name>`. Prepares the UI first (see
      * [[beginRun]]). If the query fails, shows an error toast.
      *
      * Returns `None` when the run was rejected without starting (see [[beginRun]]). Otherwise
      * returns a Future that completes when the query finishes.
      */
    def runSideEffectsQuery(rawQuery: String): Option[Future[Unit]] = {
      val query = expandObserveShorthand(rawQuery)
      if (!beginRun(query)) return None
      val language = runLanguage(query)
      val state = stateVar.now()
      val running: RunningQuery[Option[Unit]] = language match {
        case QueryLanguage.Cypher => queryRunner.runCypherTextQuery(query, Map.empty, state.namespace, state.atTime)()
        case QueryLanguage.Gremlin => queryRunner.runGremlinTextQuery(query, Map.empty, state.namespace, state.atTime)()
      }
      Some(
        running.trackPendingTextQuery.future.countedAsRunningQuery
          .withQueryBarColorChange(_ => Some(Styles.queryResultEmpty))
          .transform {
            case Success(_) => Success(())
            case Failure(err) =>
              showQueryError(Option(err.getMessage).getOrElse(""))
              Failure(err)
          },
      )
    }

    /** Runs a Cypher query against the current namespace and time, and shows its results (or its
      * error) in the node-properties popup for canvas node `nodeId` at DOM position (`x`, `y`).
      * The popup's header shows the icon `iconCode` in `iconColor` (an empty `iconCode` shows a
      * plain dot). Prepares the UI first, and does nothing more if the run is rejected (see
      * [[beginRun]]).
      */
    def runTextQueryIntoPopup(
      nodeId: String,
      x: Double,
      y: Double,
      iconCode: String,
      iconColor: String,
      cypherQuery: String,
    ): Unit = {
      if (!beginRun(cypherQuery)) return
      val state = stateVar.now()

      // Not if the node left the canvas while the query ran.
      def showPopup(content: NodePopupContent): Unit =
        if (onCanvas(nodeId)) nodePopupVar.set(Some(NodePopupState(nodeId, x, y, content, iconCode, iconColor)))

      queryRunner
        .runCypherTextQuery(cypherQuery, Map.empty, state.namespace, state.atTime) { r =>
          showPopup(NodePropertiesPopup.parseCypherContent(r))
        }
        .trackPendingTextQuery
        .future
        .countedAsRunningQuery
        .withQueryBarColorChange(outcome =>
          Some(if (outcome.isEmpty) Styles.queryResultEmpty else Styles.queryResultSuccess),
        )
        .failed
        .foreach(err => showPopup(NodePopupContent.Fallback(pre(cls := "wrap", err.getMessage))))
    }

    /** Runs a query whose results are nodes against `namespace` at the current time, then a
      * second query for the edges between those nodes and the nodes already on the canvas, and
      * adds both to the canvas as one undoable history step. `OBSERVE <name>` runs a wiretap of
      * the standing query `<name>`. Prepares the UI first (see [[beginRun]]).
      *
      * When `explodeFromId` is set, the results explode out from that node, and when
      * `syntheticEdgeLabel` is also set, synthetic edges with that label are drawn from that node
      * to every result. Asks the user how many nodes to draw if there are more than the
      * configured limit. If the query fails, shows an error toast.
      *
      * Returns `None` when the run was rejected without starting (see [[beginRun]]). Otherwise
      * returns a Future that completes once the canvas is updated.
      */
    def runNodeQueryOntoCanvas(
      rawQuery: String,
      namespace: NamespaceParameter = stateVar.now().namespace,
      parameters: Map[String, Json] = Map.empty,
      explodeFromId: Option[String] = None,
      syntheticEdgeLabel: Option[String] = None,
    ): Option[Future[Unit]] = {
      val query = expandObserveShorthand(rawQuery)
      if (!beginRun(query)) return None
      val language = runLanguage(query)
      val atTime = stateVar.now().atTime
      val nodesEdgesFut = for {
        rawNodesOpt <- queryRunner.runNodeQuery(query, language, parameters, namespace, atTime)
        dedupedNodesOpt = rawNodesOpt.map { rawNodes =>
          val dedupedIds = mutable.Set.empty[String]
          rawNodes.filter(n => dedupedIds.add(n.id))
        }

        nodes = dedupedNodesOpt match {
          case Some(dedupedNodes) if dedupedNodes.length > props.nodeResultSizeLimit =>
            val limitedCount: Option[Int] = Option(
              window.prompt(
                s"You are about to render ${dedupedNodes.length} nodes.\nHow many do you want to render?",
                dedupedNodes.length.toString,
              ),
            ).map(_.toInt)
            stateVar.update(s => s.copy(foundNodesCount = limitedCount))
            limitedCount.fold(Seq.empty[UiNode[String]])(dedupedNodes.take(_))

          case Some(dedupedNodes) =>
            stateVar.update(s => s.copy(foundNodesCount = Some(dedupedNodes.length)))
            dedupedNodes

          case None =>
            Nil
        }

        newNodes = nodes.map(_.id).toSet
        edgesOpt <-
          if (newNodes.isEmpty) {
            Future.successful(Some(Nil))
          } else {
            val edgeQueryStr = props.edgeQueryLanguage match {
              case QueryLanguage.Gremlin =>
                """g.V(new).bothE().dedup().where(_.and(
                | _.outV().strId().is(within(all)),
                | _.inV().strId().is(within(all))))""".stripMargin

              case QueryLanguage.Cypher =>
                """UNWIND $new AS newId
                |CALL getFilteredEdges(newId, [], [], $all) YIELD edge
                |RETURN DISTINCT edge AS e""".stripMargin
            }
            val existingNodes = props.graphData.nodeSet.getIds().map(_.toString).toVector
            val queryParameters = Map(
              "new" -> Json.fromValues(newNodes.map(Json.fromString)),
              "all" -> Json.fromValues((existingNodes ++ newNodes).map(Json.fromString)),
            )
            queryRunner.runEdgeQuery(edgeQueryStr, props.edgeQueryLanguage, queryParameters, namespace, atTime)
          }
        edges = edgesOpt match {
          case Some(edges) =>
            if (rawNodesOpt.nonEmpty) stateVar.update(s => s.copy(foundEdgesCount = Some(edges.length)))
            edges
          case None =>
            Nil
        }
      } yield (nodes, edges, rawNodesOpt.fold(nodes.length)(_.length))

      Some(nodesEdgesFut.countedAsRunningQuery.withQueryBarColorChange(_ => None).transform {
        case Success((nodes, edges, rawResultCount)) =>
          val syntheticEdges = (explodeFromId, syntheticEdgeLabel) match {
            case (Some(fromId), Some(edgeLabel)) => nodes.map(n => UiEdge(fromId, edgeLabel, n.id))
            case _ => Seq.empty
          }

          val (newNodes, existingNodes) = nodes.partition(n => props.graphData.nodeSet.get(n.id) == null)
          val nodesToUpdate = existingNodes.filter { (node: UiNode[String]) =>
            val currentNode: vis.Node = props.graphData.nodeSet.get(node.id).merge
            val currentUiNode = currentNode.asInstanceOf[QueryUiVisNodeExt].uiNode
            node != currentUiNode
          }

          val addEvent = QueryUiEvent.Add(
            newNodes,
            edges.filter(e => props.graphData.edgeSet.get(edgeId(e)) == null),
            nodesToUpdate,
            syntheticEdges.filter(e => props.graphData.edgeSet.get(edgeId(e)) == null),
            explodeFromId,
          )

          if (addEvent.nonEmpty) {
            updateHistory(hist => Some(hist.observe(addEvent)))
          }
          // Ephemeral result-count overlay trigger (design doc §5): fires the indicator's
          // fade-in on completion. The event payload itself isn't rendered — the indicator
          // shows the live canvas node/edge counters (stateVar.foundNodesCount/
          // foundEdgesCount, updated just above via updateHistory/the addEvent) — but is
          // kept for now as a record of what this query actually produced.
          resultCountBus.emit(
            ResultCountEvent(
              rawResultCount,
              nodeCount = if (nodes.length == rawResultCount) None else Some(nodes.length),
            ),
          )
          Success(())

        case Failure(err) =>
          val message = Option(err.getMessage).filter(_.nonEmpty).getOrElse("Cannot connect to server")
          // A valid query that simply returns non-node values fails the node/graph run
          // with a TypeMismatch (thrown server-side in QueryUiCypherApiMethods when a node
          // query yields a non-node result). Rather than surface that raw type error, tell
          // the user the query is fine and offer to re-run it as a text/table query — the
          // same "Run as text query" path adhoc cards use.
          //
          // Anchored to the stable prefix of `CypherException.pretty`'s output
          // (`productPrefix + "Error " + positionStr + getMessage`): `TypeMismatch`'s
          // `getMessage` is "Expected type(s) $expectedTys but got value ..." and this
          // throw site (`QueryUiCypherApiMethods.queryCypherNodes`) always passes
          // `expected = Seq(CypherType.Node)` and no `position`, so `positionStr` is
          // empty — the full prefix is always exactly this literal.
          if (message.startsWith("TypeMismatchError Expected type(s) Node but got value"))
            toastVar.set(
              Some(
                ToastMessage(
                  "This query is valid but returns values that aren't nodes. " +
                  "Run it as a text query to see the results.",
                  ToastVariant.Info,
                  Some(
                    ToastAction(
                      "Run as text query",
                      () => runTextQueryIntoCard(query, namespace, parameters).foreach(_ => ()),
                    ),
                  ),
                ),
              ),
            )
          else
            showQueryError(message)
          Failure(err)
      })
    }

    // ── Submission ──

    lazy val ObserveStandingQuery = "(?:OBSERVE|observe) [\"']?(.*)[\"']?".r

    /** Given a query, returns the query that actually runs: `OBSERVE <name>` becomes a wiretap
      * of the standing query `<name>`, and every other query is returned unchanged.
      */
    def expandObserveShorthand(query: String): String = query match {
      case ObserveStandingQuery(sqName) => s"CALL standing.wiretap({ name: '$sqName' })"
      case other => other
    }

    /** Runs the query currently in the query bar, routing its results to the part of the UI that
      * `uiQueryType` names: a card (`Text`), nowhere (`SideEffectsText`), or the canvas (`Node` /
      * `NodeFromId`). An `OBSERVE <name>` shorthand in the bar is replaced there by the query it
      * expands to. Returns what the run function returns.
      */
    def submitQueryBar(uiQueryType: UiQueryType): Option[Future[Unit]] = {
      val barQuery = stateVar.now().query
      val query = expandObserveShorthand(barQuery)
      if (query != barQuery) stateVar.update(_.copy(query = query))
      uiQueryType match {
        case UiQueryType.Text => runTextQueryIntoCard(query)
        case UiQueryType.SideEffectsText => runSideEffectsQuery(query)
        case UiQueryType.Node => runNodeQueryOntoCanvas(query)
        case UiQueryType.NodeFromId(fromId, edgeLabel) =>
          runNodeQueryOntoCanvas(query, explodeFromId = Some(fromId), syntheticEdgeLabel = edgeLabel)
      }
    }

    // Now that runTextQueryIntoCard exists, point the forwarding cell cardsStore's onReRun uses at the
    // real thing — adhoc cards' Re-run always runs as a text/table query (design doc §3: "Adhoc
    // cards are always run as text/table queries"), same path "Run as text query" uses.
    submitQueryRef = (query, _language) => runTextQueryIntoCard(query).isDefined

    /** Run the tap query's Cypher to populate the graph, then overlay any configured synthetic
      * edges by reading their endpoint IDs out of the wiretap message.
      *
      * For each spec, `fromNode` / `toNode` are dot-paths into the wiretap message JSON
      * (today the only supported `nodeIdsFrom`). We chain on `runNodeQueryOntoCanvas`'s completion so
      * the synthetic edges land after the query's nodes/edges — vis-network would handle the
      * other ordering too, but this keeps the visual transition crisp.
      */
    def submitQueryWithSyntheticEdges(
      query: String,
      message: Json,
      syntheticEdgeSpecs: Vector[V2ApiTypes.V2SyntheticEdge],
      parameters: Map[String, Json],
    ): Unit = {
      val graphFut = runNodeQueryOntoCanvas(query, parameters = parameters)
        .getOrElse(Future.successful(()))
      if (syntheticEdgeSpecs.nonEmpty) {
        graphFut.foreach { _ =>
          val edges = syntheticEdgeSpecs.flatMap { spec =>
            spec.nodeIdsFrom match {
              case "WIRETAP_MESSAGE" =>
                for {
                  fromId <- readStringAtPath(message, spec.fromNode)
                  toId <- readStringAtPath(message, spec.toNode)
                } yield buildEdgeWithDirection(fromId, toId, spec.label, spec.direction)
              case _ => Seq.empty // unknown source — silently skip
            }
          }

          if (edges.nonEmpty) {
            val addEvent = QueryUiEvent.Add(
              nodes = Seq.empty,
              edges = Seq.empty,
              updatedNodes = Seq.empty,
              syntheticEdges = edges.filter(e => props.graphData.edgeSet.get(edgeId(e)) == null),
              explodeFromId = None,
            )
            if (addEvent.nonEmpty) updateHistory(hist => Some(hist.observe(addEvent)))
          }
        }
      }
    }

    /** Walk a dot-separated path into a JSON value and return its string contents, if any.
      *
      *   readStringAtPath({"data":{"even1":"abc"}}, "data.even1") == Some("abc")
      */
    def readStringAtPath(json: Json, path: String): Option[String] =
      path
        .split('.')
        .foldLeft(Option(json.hcursor: io.circe.ACursor)) { (cur, key) =>
          cur.map(_.downField(key))
        }
        .flatMap(_.as[String].toOption)

    def buildEdgeWithDirection(
      fromId: String,
      toId: String,
      label: String,
      direction: String,
    ): UiEdge[String] = direction match {
      case "IN" => UiEdge(toId, label, fromId, isDirected = true)
      case "UNDIRECTED" => UiEdge(fromId, label, toId, isDirected = false)
      case _ => UiEdge(fromId, label, toId, isDirected = true) // default OUT
    }

    // --- Network management ---

    lazy val networkOptions = new vis.Network.Options {
      override val interaction = new vis.Network.Options.Interaction {
        override val hover = true
        override val tooltipDelay = 700
        override val zoomSpeed = 0.3
      }
      override val layout = new vis.Network.Options.Layout {
        override val hierarchical = false: js.Any
        override val improvedLayout = true
        override val randomSeed = 10203040
      }
      override val physics = new vis.Network.Options.Physics {
        override val forceAtlas2Based = new vis.Network.Options.Physics.ForceAtlas2Based {
          override val gravitationalConstant = -26
          override val centralGravity = 0.005
          override val springLength = 230
          override val springConstant = 0.18
          override val avoidOverlap = 1.5
        }
        override val maxVelocity = 25
        override val solver = "forceAtlas2Based"
        override val timestep = 0.25
        override val stabilization = new vis.Network.Options.Physics.Stabilization {
          override val enabled = true
          override val iterations = 150
          override val updateInterval = 25
        }
      }
      override val nodes = new vis.NodeOptions {
        override val shape = "icon"
        override val icon = new vis.NodeOptions.Icon {
          override val face = iconFontFace
        }
      }
      override val edges = new vis.EdgeOptions {
        override val smooth = false
        override val arrows = "to"
      }
    }

    /** Apply the vis network options for a layout mode. Does not touch physics
      * or the `layout` var; callers handle both. Tree mode recomputes positions
      * deterministically, so it needs no physics; graph mode honors node x/y.
      */
    def applyLayoutMode(target: NetworkLayout): Unit = target match {
      case NetworkLayout.Tree =>
        network.foreach(
          _.setOptions(
            new vis.Network.Options {
              override val layout = new vis.Network.Options.Layout {
                override val hierarchical = jsObj(
                  enabled = true,
                  sortMethod = "directed",
                  shakeTowards = "roots",
                )
              }
            },
          ),
        )

      case NetworkLayout.Graph =>
        network.foreach { net =>
          net.setOptions(
            new vis.Network.Options {
              override val layout = new vis.Network.Options.Layout {
                override val hierarchical = false: js.Any
              }
            },
          )

          net.setOptions(new vis.Network.Options {
            override val edges = new vis.EdgeOptions {
              override val smooth = false
              override val arrows = "to"
            }
          })
        }
    }

    lazy val toggleNetworkLayout: () => Unit = { () =>
      withPhysics() {
        layout = layout match {
          case NetworkLayout.Graph => NetworkLayout.Tree
          case NetworkLayout.Tree => NetworkLayout.Graph
        }
        applyLayoutMode(layout)
      }
    }

    lazy val recenterNetworkViewport: () => Unit =
      () =>
        network.get.moveTo(
          new vis.MoveToOptions {
            override val position = new vis.Position {
              val x = 0d
              val y = 0d
            }
            override val scale = 1d
            override val animation = new vis.AnimationOptions {
              val duration = 2000d
              val easingFunction = "easeInOutCubic"
            }
          },
        )

    /** Enable physics synchronously, run `body`, then schedule physics disable.
      * Physics is enabled *before* the body executes so vis.js initializes
      * node positions immediately when they are added to the DataSet.
      * Uses a counter so overlapping calls keep physics alive until the last
      * one expires. The disable is also skipped if the user has manually
      * toggled physics on via the toolbar.
      */
    def withPhysics(millis: Double = 1000)(body: => Unit): Unit = {
      physicsRequestCount += 1
      val physicsOn = new vis.Network.Options {
        override val physics = new vis.Network.Options.Physics { override val enabled = true }
      }
      network.foreach(_.setOptions(physicsOn))
      body
      window.setTimeout(
        () => {
          physicsRequestCount -= 1
          if (physicsRequestCount <= 0 && !stateVar.now().animating) {
            physicsRequestCount = 0
            val physicsOff = new vis.Network.Options {
              override val physics = new vis.Network.Options.Physics { override val enabled = false }
            }
            network.foreach(_.setOptions(physicsOff))
          }
        },
        millis,
      )
      ()
    }

    /** Unfix pinned nodes at drag start so vis-network allows repositioning.
      * They're re-pinned at drag end by [[networkDragEnd]].
      */
    def networkDragStart(event: vis.ClickEvent): Unit = {
      val draggedIds = event.nodes.toSeq
        .map(_.asInstanceOf[String])
        .filterNot(nodeId => network.exists(_.isCluster(nodeId)))
      pinTracker.beginDrag(draggedIds)
    }

    /** Dragging a node pins it in place. Pins are visual state, not history
      * events — they persist via the namespace snapshot's `pinnedNodes`.
      */
    def networkDragEnd(event: vis.ClickEvent): Unit = {
      val draggedIds = event.nodes.toSeq
        .map(_.asInstanceOf[String])
        .filterNot(nodeId => network.exists(_.isCluster(nodeId)))
      pinTracker.pin(draggedIds)
      // Pins/positions live only in the persisted snapshot, so a drag must
      // mark it dirty or the autosave skips it until the next history event.
      persistenceDirty = true
    }

    /** Shift+hold = unpin. The target set is the live selection ∪ {held node},
      * filtered to actually-pinned nodes. Also re-adds the held node to the
      * selection: when the held node was already selected, vis-network's hold
      * path deselects it; prepending undoes that without needing a pre-gesture
      * snapshot (year-ago technique).
      */
    def networkHold(event: vis.ClickEvent): Unit = {
      val shift = event.event.asInstanceOf[VisIndirectMouseEvent].srcEvent.shiftKey
      if (!shift) return
      val heldOpt = network.get
        .getNodeAt(event.pointer.DOM)
        .toOption
        .map(_.asInstanceOf[String])
      val selected = network.get.getSelectedNodes().toSeq.map(_.asInstanceOf[String])
      val unionSet = selected.toSet ++ heldOpt
      val targets = unionSet.toSeq.filterNot(id => network.exists(_.isCluster(id)))
      pinTracker.unpinWithFlash(targets.filter(pinTracker.isPinned))
      persistenceDirty = true
      if (heldOpt.nonEmpty) {
        network.get.selectNodes(
          js.Array[vis.IdType](unionSet.toSeq.map(s => s: vis.IdType): _*),
        )
      }
    }

    /** Implements "shift+click toggles node in selection" — vis-network natively
      * replaces selection on shift+click (multiselect:true only honors Ctrl/Cmd),
      * which fires deselectNode for the previously-selected nodes. We restore
      * them and either remove or add the clicked node depending on prior state.
      */
    def networkDeselect(event: vis.DeselectEvent): Unit = {
      val shift = event.event.asInstanceOf[VisIndirectMouseEvent].srcEvent.shiftKey
      if (!shift) return
      val clickedId = network.get.getNodeAt(event.pointer.DOM).toOption match {
        case None => return
        case Some(nodeId) => nodeId.asInstanceOf[String]
      }
      val prevIds = event.previousSelection.nodes.toSeq.map(_.id.asInstanceOf[String])
      val next =
        if (prevIds.contains(clickedId)) prevIds.filter(_ != clickedId)
        else prevIds :+ clickedId
      network.get.selectNodes(js.Array[vis.IdType](next.map(s => s: vis.IdType): _*))
    }

    def buildContextMenu(nodeId: String, selectedIds: Seq[String], x: Double, y: Double): ContextMenuModel = {

      if (network.get.isCluster(nodeId)) {
        val expandActions = stateVar
          .now()
          .history
          .past
          .find {
            case QueryUiEvent.Collapse(_, cId, _) => cId == nodeId
            case _ => false
          }
          .map(queryUiEvent.invert)
          .toVector
          .map { expand =>
            MenuAction(
              name = "Expand cluster",
              action = () => {
                contextMenuVar.set(None)
                updateHistory(hist => Some(hist.observe(expand)))
              },
            )
          }

        ContextMenuModel.actionsOnly(expandActions)
      } else {
        val startingNodes: Seq[String] = if (selectedIds.contains(nodeId)) selectedIds else Seq(nodeId)
        val visNode: vis.Node = props.graphData.nodeSet.get(nodeId).merge
        val uiNode: UiNode[String] = visNode.asInstanceOf[QueryUiVisNodeExt].uiNode

        val appearance = stateVar.now().uiNodeAppearances.find(_.predicate.matches(uiNode))
        val iconCode = appearance.flatMap(_.icon).getOrElse[String]("")
        val iconColor = appearance
          .flatMap(_.color)
          .getOrElse[String](props.hostColors(Math.floorMod(uiNode.hostIndex, props.hostColors.length)))

        val header: Modifier[HtmlElement] = div(
          cls := Styles.nodePropertiesEyebrowRow,
          NodePropertiesPopup.nodeIcon(iconCode, iconColor),
          span(cls := Styles.nodePropertiesEyebrow, "Node"),
          span(cls := "context-menu-node-id", uiNode.id),
        )

        val actionItems = Vector.newBuilder[MenuAction]
        if (startingNodes.size == 1) {
          actionItems += MenuAction(
            name = "View properties",
            action = () => {
              // Read the context menu's current offset position (may have been
              // dragged from the original right-click location). offsetLeft/Top
              // are parent-relative, matching the coordinate space the popup uses.
              val menuEl = Option(dom.document.querySelector("." + Styles.contextMenu))
                .map(_.asInstanceOf[dom.html.Element])
              val cx = menuEl.fold(x)(_.offsetLeft)
              val cy = menuEl.fold(y)(_.offsetTop)
              contextMenuVar.set(None)
              // Remember how to return to this node's context menu from the popup's back button.
              // The popup passes its current (posX, posY) so the menu reopens where
              // the user dragged the popup, not where the original right-click was.
              nodePopupBackVar.set(Some { (bx, by) =>
                nodePopupVar.set(None)
                contextMenuVar.set(Some(ContextMenuState(bx, by, buildContextMenu(nodeId, selectedIds, bx, by))))
              })
              val propsQuery =
                V2QuickQuery("Get Node Details", "RETURN n", V2QuerySort.Text, None).fullQuery(startingNodes)
              nodePopupRefreshVar.set(
                Some((rx, ry) => runTextQueryIntoPopup(nodeId, rx, ry, iconCode, iconColor, propsQuery)),
              )
              runTextQueryIntoPopup(nodeId, cx, cy, iconCode, iconColor, propsQuery)
            },
          )
        }
        if (selectedIds.length > 1) {
          actionItems += MenuAction(
            name = "Collapse selected nodes",
            action = () => {
              contextMenuVar.set(None)
              Option(window.prompt("Name your cluster:")).foreach { name =>
                updateHistory { hist =>
                  val clusterId = "CLUSTER-" + (Random.nextInt().toLong.abs).toString
                  val clusterEvent = QueryUiEvent.Collapse(selectedIds, clusterId, name)
                  Some(hist.observe(clusterEvent))
                }
              }
            },
          )
        }
        val actionsSection = MenuSection("Actions", actionItems.result())

        val matchedQueries = if (startingNodes.size == 1) {
          quickQueriesFor(uiNode)
        } else {
          val intersectionOfPossibleQuickQueries = startingNodes.iterator
            .map { (startNodeId: String) =>
              val startingVisNode: vis.Node = props.graphData.nodeSet.get(startNodeId).merge
              val startingUiNode: UiNode[String] = startingVisNode.asInstanceOf[QueryUiVisNodeExt].uiNode
              quickQueriesFor(startingUiNode).filter(_.edgeLabel.isEmpty).toSet
            }
            .reduce(_ intersect _)
          quickQueriesFor(uiNode).filter(intersectionOfPossibleQuickQueries contains _)
        }

        val quickQuerySection = MenuSection(
          "Quick Queries",
          matchedQueries.toVector.map { qq =>
            MenuAction(
              name = qq.name,
              action = () => {
                val query = qq.fullQuery(startingNodes)
                stateVar.update(_.copy(query = query))
                contextMenuVar.set(None)
                // The card title names the starting nodes by their canvas labels, so that the same
                // quick query run on different nodes yields distinguishable cards.
                val nodeLabels = startingNodes.map { id =>
                  val startingVisNode: vis.Node = props.graphData.nodeSet.get(id).merge
                  appearanceFor(startingVisNode.asInstanceOf[QueryUiVisNodeExt].uiNode)._1
                }
                val _ = qq.sort match {
                  case V2QuerySort.Text =>
                    runTextQueryIntoCard(query, queryName = Some(s"${qq.name} · ${nodeLabels.mkString(", ")}"))
                  case V2QuerySort.Node if startingNodes.size == 1 =>
                    runNodeQueryOntoCanvas(query, explodeFromId = Some(uiNode.id), syntheticEdgeLabel = qq.edgeLabel)
                  case V2QuerySort.Node => runNodeQueryOntoCanvas(query)
                }
              },
            )
          },
        )

        val filteredSections = Vector(actionsSection, quickQuerySection)
          .filter(_.actions.nonEmpty)
        ContextMenuModel(
          header = Some(header),
          sections = filteredSections,
          primarySectionIndex = Some(filteredSections.indexOf(quickQuerySection)).filter(_ >= 0),
        )
      }
    }

    def networkRightClick(event: vis.ClickEvent): Unit = {
      // In the node properties popup's edit mode, the canvas opens no menu: one would sit
      // under the popup, and its "View properties" would replace the popup and lose the edits.
      if (nodePopupEditingVar.now()) return
      val menu = network.get.getNodeAt(event.pointer.DOM).toOption match {
        case None =>
          ContextMenuModel.actionsOnly(
            Vector(
              MenuAction(
                name = "Export SVG",
                action = () => {
                  contextMenuVar.set(None)
                  downloadSvgSnapshot()
                },
              ),
              MenuAction(
                name = if (isMac) "Search nodes (⌘F)" else "Search nodes (Ctrl+F)",
                action = () => {
                  contextMenuVar.set(None)
                  searchOpenVar.set(true)
                  searchFocusBus.emit(())
                },
              ),
            ),
          )
        case Some(nodeId) =>
          buildContextMenu(
            nodeId.asInstanceOf[String],
            event.nodes.toSeq.asInstanceOf[Seq[String]],
            event.pointer.DOM.x,
            event.pointer.DOM.y,
          )
      }

      nodePopupVar.set(None)
      contextMenuVar.set(
        Some(
          ContextMenuState(
            x = event.pointer.DOM.x,
            y = event.pointer.DOM.y,
            model = menu,
          ),
        ),
      )
    }

    def networkDoubleClick(event: vis.ClickEvent): Unit = {
      // Its quick query can fall back to "View properties", which would replace an editing popup.
      if (nodePopupEditingVar.now()) return
      val clickedId: String = if (event.nodes.length == 1) {
        event.nodes(0).asInstanceOf[String]
      } else {
        return
      }

      val menu = buildContextMenu(clickedId, Seq.empty, event.pointer.DOM.x, event.pointer.DOM.y)
      menu.firstQueryAction.foreach(_.action())
    }

    // --- Canvas search ---

    /** Returns the IDs of the nodes on the canvas that match `term`, in data-set order. */
    def computeSearchResults(term: String): Vector[String] =
      if (term.isEmpty) Vector.empty
      else
        props.graphData.nodeSet
          .get()
          .toVector
          .map(_.asInstanceOf[QueryUiVisNodeExt].uiNode)
          .filter(CanvasSearch.matches(_, term))
          .map(_.id)
          // Nodes hidden inside a collapsed cluster are left out: vis-network reports the
          // path to such a node as [clusterId, ..., nodeId].
          .filter(id => network.forall(_.findNode(id).length <= 1))

    /** Returns the label font option for a node: a yellow label background when the node is a
      * search result (`isResult`), and vis-network's default of no background otherwise. Node
      * appearances never set the label font, so this doesn't override them.
      */
    def searchLabelFont(isResult: Boolean): vis.Font = new vis.Font {
      override val background = if (isResult) "#ffe066" else "none"
    }

    /** Makes the result at `index` (wrapping around at either end) the current result: selects
      * its node and pans the view to it. Does nothing when `results` is empty.
      */
    def goToSearchResult(results: Vector[String], index: Int): Unit =
      if (results.nonEmpty) {
        val id = results(Math.floorMod(index, results.length))
        searchCurrentIdVar.set(Some(id))
        network.foreach { net =>
          net.selectNodes(js.Array[vis.IdType](id))
          net.focus(
            id,
            new vis.FocusOptions {
              override val animation = new vis.AnimationOptions {
                val duration = 500d
                val easingFunction = "easeInOutCubic"
              }
            },
          )
        }
      }

    /** Moves the current result forward (`delta` = 1) or backward (`delta` = -1). Without a
      * current result, goes to the first or last result.
      */
    def stepSearchResult(delta: Int): Unit = {
      val results = searchResultsVar.now()
      val position = searchCurrentIdVar.now().map(results.indexOf).filter(_ >= 0)
      goToSearchResult(results, position.fold(if (delta > 0) 0 else results.length - 1)(_ + delta))
    }

    /** Called when the active search term changes from `oldTerm` to `newTerm`. Recomputes the
      * results and keeps the current result if it still matches, without selecting it again or
      * panning to it; otherwise goes to the first result. Also rebuilds the tooltips and label
      * backgrounds of the nodes whose highlights change.
      */
    def onActiveSearchTermChange(oldTerm: String, newTerm: String): Unit = {
      val results = computeSearchResults(newTerm)
      searchResultsVar.set(results)
      if (!searchCurrentIdVar.now().exists(results.contains)) {
        searchCurrentIdVar.set(None)
        goToSearchResult(results, 0)
      }

      // vis-network keeps showing the tooltip element it opened with, so an open tooltip whose
      // node is restyled here gets its contents swapped for the new tooltip element.
      val openTooltips = dom.document.querySelectorAll("div.vis-tooltip").toSeq
      val retitled = props.graphData.nodeSet.get().toVector.collect {
        case visNode
            if CanvasSearch.matches(visNode.asInstanceOf[QueryUiVisNodeExt].uiNode, oldTerm) ||
              CanvasSearch.matches(visNode.asInstanceOf[QueryUiVisNodeExt].uiNode, newTerm) =>
          val node = visNode.asInstanceOf[QueryUiVisNodeExt].uiNode
          val newTooltip = CanvasSearch.tooltip(node, props.showHostInTooltip, newTerm)
          for {
            oldTooltip <- visNode.title.toOption.map(t => t: Any).collect { case el: dom.HTMLElement => el }
            tooltip <- openTooltips.find(_.contains(oldTooltip))
          } tooltip.replaceChildren(newTooltip)
          new vis.Node {
            override val id = node.id
            override val title: js.UndefOr[js.|[String, dom.HTMLElement]] = newTooltip
            override val font: js.UndefOr[js.|[String, vis.Font]] =
              searchLabelFont(CanvasSearch.matches(node, newTerm)): js.|[String, vis.Font]
          }: vis.Node
      }
      if (retitled.nonEmpty) { val _ = props.graphData.nodeSet.update(js.Array(retitled: _*)) }
    }

    /** Schedules a recomputation of the search results, which happens once at the end of the
      * current browser task however many times this is called. The recomputation forgets the
      * current result if it no longer matches. Called when nodes are added to, removed from, or
      * updated on the canvas, and when nodes are collapsed into or expanded from a cluster.
      */
    def scheduleSearchRecompute(): Unit =
      if (!searchRecomputeScheduled) {
        searchRecomputeScheduled = true
        val _ = dom.window.setTimeout(
          () => {
            searchRecomputeScheduled = false
            val results = computeSearchResults(activeSearchTerm())
            searchResultsVar.set(results)
            if (!searchCurrentIdVar.now().exists(results.contains)) searchCurrentIdVar.set(None)
          },
          0,
        )
      }

    /** Whether node `id` is on the canvas, that is, in its node set. */
    def onCanvas(id: String): Boolean = props.graphData.nodeSet.get(id) != null

    /** Closes the node properties popup if its node has left the canvas, however it left: an undo
      * or redo, a removal, a cleared canvas. Checked at the end of the current browser task, once
      * queued history steps have run. Called when nodes leave the node set.
      */
    def scheduleNodePopupCheck(): Unit = {
      val _ = dom.window.setTimeout(
        () => nodePopupVar.now().foreach(popup => if (!onCanvas(popup.nodeId)) nodePopupVar.set(None)),
        0,
      )
    }

    lazy val onNodeSetChange: js.Function3[String, js.Any, js.Any, Unit] = (event, _, _) => {
      scheduleSearchRecompute()
      if (event == "remove") scheduleNodePopupCheck()
    }

    lazy val isMac: Boolean = dom.window.navigator.userAgent.contains("Mac")

    /** Called on every key press in the document while the exploration UI is mounted, which
      * includes while another page hides it. Acts only while `canvasRegion` (the element holding
      * the graph canvas) is showing, and only on a key nothing else has already handled:
      *
      *  - Cmd+F (macOS) or Ctrl+F (elsewhere) opens the search bar and focuses its input, unless
      *    the input already has focus, in which case the browser's own Find runs.
      *  - ⌘Z / Ctrl+Z undoes; ⇧⌘Z, Ctrl+Shift+Z or Ctrl+Y redoes: what a left-click on the
      *    toolbar's undo or redo button does, only where that toolbar is shown, no modal is
      *    open, the node properties popup isn't in edit mode and focus isn't in a text field or
      *    code editor. With a modal open or the popup in edit mode the key is still consumed, so
      *    Safari's page-wide undo can't run.
      */
    def documentKeyDown(event: dom.KeyboardEvent, canvasRegion: dom.html.Element): Unit = {
      val shortcutModifier = if (isMac) event.metaKey && !event.ctrlKey else event.ctrlKey && !event.metaKey
      // Hidden pages use `visibility: hidden` or a `display: none` ancestor (no client rects).
      lazy val canvasShowing =
        canvasRegion.getClientRects().length > 0 && dom.window.getComputedStyle(canvasRegion).visibility == "visible"
      // The explorer's modal dialogs are mounted outside `canvasRegion`, so `canvasShowing` can't see them.
      lazy val modalOpen =
        Seq(settingsModalOpenVar, atTimeModalOpenVar, backgroundRunOpenVar, tapModalOpenVar, graphFeedModalOpenVar)
          .exists(_.now())
      // A Monaco editor is recognised by its container: on Chromium its focused element is a
      // plain `div` (`.native-edit-context`), neither a form field nor contenteditable.
      lazy val editableFocused = Option(dom.document.activeElement).exists {
        case input: dom.html.Input => !NonTextInputTypes.contains(input.`type`)
        case _: dom.html.TextArea => true
        case el: dom.HTMLElement => el.isContentEditable || Option(el.closest(".monaco-editor")).isDefined
        case _ => false
      }
      // In the node properties popup's edit mode the user means the popup, not the canvas.
      lazy val popupEditing = nodePopupEditingVar.now()
      // The key's character, so AZERTY and Dvorak users press the letter they see. A layout whose
      // Z, Y or F key types a non-Latin letter (Cyrillic, Greek, Hebrew) falls back to the key's
      // position, as native editor shortcuts do; a Latin layout's punctuation (Dvorak's `;` on
      // the Z key) does not. Read through `js.Dynamic`, as "" when missing: some autofill and
      // password-manager keydowns carry no `key`, which the facade types as never undefined.
      val key = event.asInstanceOf[js.Dynamic].key.asInstanceOf[js.UndefOr[String]].getOrElse("").toLowerCase match {
        case nonAscii if nonAscii.length == 1 && nonAscii.head > '\u007f' =>
          event.code match {
            case "KeyZ" => "z"
            case "KeyY" => "y"
            case "KeyF" => "f"
            case _ => nonAscii
          }
        case latin => latin
      }
      // On macOS, ⌘Y and Ctrl+Z do nothing; elsewhere Ctrl+Y redoes too, as users there expect.
      // None at all without the top bar: a shortcut does what its button does, and there is no button.
      val historyShortcut: Option[HistoryShortcut] =
        if (!props.isQueryBarVisible || !shortcutModifier || event.altKey) None
        else
          (key, event.shiftKey) match {
            case ("z", false) => Some(HistoryShortcut.Undo)
            case ("z", true) => Some(HistoryShortcut.Redo)
            case ("y", false) if !isMac => Some(HistoryShortcut.Redo)
            case _ => None
          }
      if (
        shortcutModifier && !event.altKey && !event.shiftKey && key == "f" &&
        !event.defaultPrevented && canvasShowing
      ) {
        val inputFocused = Option(dom.document.activeElement).exists(_.classList.contains(CanvasSearch.inputClass))
        if (!(searchOpenVar.now() && inputFocused)) {
          event.preventDefault()
          searchOpenVar.set(true)
          searchFocusBus.emit(())
        }
      }
      historyShortcut.foreach { shortcut =>
        if (!event.defaultPrevented && canvasShowing && !editableFocused) {
          // Consumed even when nothing happens (a disabled button, a modal, the popup in edit mode):
          // otherwise the browser runs its own action for the key, which in Safari is a page-wide
          // undo that can change the query bar's text.
          event.preventDefault()
          if (!modalOpen && !popupEditing) {
            val history = stateVar.now().history
            val (enabled, step) = shortcut match {
              case HistoryShortcut.Undo => (canUndo(history), () => undoOne())
              case HistoryShortcut.Redo => (canRedo(history), () => redoOne())
            }
            if (enabled) {
              // Close any right-click menu first, as a click elsewhere would: left open, it would
              // act on a canvas that changed under it. Only when the step runs: with nothing to
              // undo or redo, the page stays as it is.
              contextMenuVar.set(None)
              closeToolbarMenusBus.emit(())
              step()
            }
          }
        }
      }
    }

    def networkKeyDown(event: dom.KeyboardEvent): Unit =
      if (event.key == "Escape") {
        if (contextMenuVar.now().isDefined) contextMenuVar.set(None)
      } else if (event.key == "Delete" || event.key == "Backspace") {
        event.preventDefault()
        val selectedIds = network.get.getSelectedNodes()
        if (selectedIds.nonEmpty) {
          val nodes: Seq[QueryUiEvent.Node] = selectedIds.map { (id: vis.IdType) =>
            val visNode: vis.Node = props.graphData.nodeSet.get(id).merge
            visNode.asInstanceOf[QueryUiVisNodeExt].uiNode
          }.toSeq
          val removeEvent = QueryUiEvent.Remove(nodes, Seq.empty, Seq.empty, Seq.empty, None)
          updateHistory(hist => Some(hist.observe(removeEvent)))
        }
      } else if (event.key == "a" && event.ctrlKey) {
        network.get.selectNodes(props.graphData.nodeSet.getIds())
      }

    def currentLayoutEvent(): QueryUiEvent.Layout = {
      val coords = visualization.readNodePositions()
      val positions = coords.map { case (nodeId, (x, y)) =>
        nodeId -> QueryUiEvent.NodePosition(x, y, pinTracker.isPinned(nodeId))
      }
      // Cluster nodes are not in the DataSet, so record their positions
      // separately or checkpoints would lose where dragged clusters sit
      val clusterPositions = readClusterPositions(stateVar.now().history).map { case (clusterId, (x, y)) =>
        clusterId -> QueryUiEvent.NodePosition(x, y, false)
      }
      QueryUiEvent.Layout(positions ++ clusterPositions)
    }

    def afterNetworkInit(net: vis.Network): Unit = {
      import vis._

      network = Some(net)
      props.onNetworkCreate.foreach(func => func(net))

      net.onDoubleClick(networkDoubleClick)
      net.onContext(networkRightClick)
      net.onDeselectNode(networkDeselect)
      net.onDragStart(networkDragStart)
      net.onDragEnd(networkDragEnd)
      net.onHold(networkHold)

      if (props.initialLayout == NetworkLayout.Tree) {
        // Network initializes in graph mode; switch to tree layout.
        // Can't use toggleNetworkLayout() because the `layout` var already says Tree.
        network.get.setOptions(
          new vis.Network.Options {
            override val layout = new vis.Network.Options.Layout {
              override val hierarchical = jsObj(
                enabled = true,
                sortMethod = "directed",
                shakeTowards = "roots",
              )
            }
          },
        )
      }

      // Restore the current namespace's graph from IndexedDB after reload.
      // Non-current namespaces are lazily restored via ExplorerStore.load when
      // setNamespace switches to them; this handles the active one.
      // Read the persisted namespace selection so we restore the correct graph
      // immediately, avoiding a flash of the default namespace's data.
      val persistedNs = BrowserData.session
        .get("thatdot.explorer.selectedGraph")
        .filter(_.nonEmpty)
        .flatMap(NamespaceParameter(_))
      val currentKey = persistedNs.map(namespaceKeyFor).getOrElse(namespaceKeyFor(stateVar.now().namespace))
      val restoredNamespace = persistedNs.getOrElse(stateVar.now().namespace)
      // Set namespace synchronously so that setNamespace (fired later from
      // namespaceSignal when fetchNamespaces completes) sees the namespace
      // already matches and skips, avoiding a race that clears the canvas
      // mid-restore.
      stateVar.update(_.copy(namespace = restoredNamespace))

      // The IndexedDB read is async, so a user switching namespaces before it resolves would
      // otherwise get this stale restore applied on top of the new namespace's canvas. Capture
      // the current version so any setNamespace call in the interim supersedes this restore.
      val mountVersion = setNamespaceVersion
      applySnapshot(
        pending = namespaceSnapshots.remove(currentKey) match {
          case Some(snap) => Future.successful(Some(snap))
          case None => ExplorerStore.load(currentKey).map(_.map(fromFullSnapshot))
        },
        namespace = restoredNamespace,
        reapplyAppearancesEagerly = false,
        stillCurrent = () => setNamespaceVersion == mountVersion,
      )

      ExplorerStore.purgeStale().foreach { count =>
        if (count > 0) dom.console.log(s"[Explorer] Purged $count stale IndexedDB entries")
      }
    }

    def reapplyAppearances(): Unit =
      props.graphData.nodeSet.get().foreach { visNode =>
        val ext = visNode.asInstanceOf[QueryUiVisNodeExt]
        val (uiLabel, iconStyle) = appearanceFor(ext.uiNode)
        props.graphData.nodeSet.update(new vis.Node {
          override val id = ext.uiNode.id
          override val label = uiLabel
          override val icon = iconStyle
        })
      }

    def refetchNodeProperties(namespace: NamespaceParameter, atTime: Option[Long]): Unit = {
      val nodeIds = props.graphData.nodeSet.getIds().map(_.toString).toVector
      if (nodeIds.isEmpty) return
      val idList = nodeIds.map(id => s""""$id"""").mkString("[", ",", "]")
      val query = s"UNWIND $idList AS nId MATCH (n) WHERE strId(n) = nId RETURN n"
      queryRunner
        .runNodeQuery(query, QueryLanguage.Cypher, Map.empty, namespace, atTime)
        .onComplete {
          case Success(Some(freshNodes)) =>
            import js.JSConverters._
            props.graphData.nodeSet.update(freshNodes.map(nodeUi2Vis(_, None)).toJSArray)
            freshNodes.foreach { fresh =>
              val existing = props.graphData.nodeSet.get(fresh.id)
              if (existing != null)
                existing.asInstanceOf[js.Dynamic].uiNode = fresh.asInstanceOf[js.Any]
            }
            reapplyAppearances()
          case Success(None) =>
            dom.console.warn("[Explorer] Node property refetch returned no results")
          case Failure(err) =>
            dom.console.warn(s"[Explorer] Failed to refetch node properties: ${err.getMessage}")
        }
    }

    // --- Checkpoint navigation ---

    /** Events that don't count as a user-visible history step: checkpoint
      * markers (applying one does nothing) and the layout events recorded
      * alongside them at checkpoint creation. Undo/redo slide over these
      * rather than stopping — sliding still applies them, so a layout's
      * positions are restored in passing without ever costing a dead click.
      */
    def isMarker(event: QueryUiEvent): Boolean = event match {
      case _: QueryUiEvent.Checkpoint | _: QueryUiEvent.Layout => true
      case _ => false
    }

    /** Whether [[undoOne]] would change the canvas: what enables both the toolbar's undo button
      * and the undo shortcut. Marker-aware: markers at the head of the past mean "standing at a
      * checkpoint now", so undoing only them changes nothing visible, yet [[undoOne]] would still
      * slide them into the future.
      */
    def canUndo(history: History[QueryUiEvent]): Boolean = history.past.exists(e => !isMarker(e))

    /** Whether there is anything for [[redoOne]] to do: what enables both the toolbar's redo
      * button and the redo shortcut. Not marker-aware: markers only enter the future as a
      * checkpoint's [Layout, Checkpoint] pair, so a marker-only future still holds a whole
      * checkpoint that [[redoOne]] can step onto.
      */
    def canRedo(history: History[QueryUiEvent]): Boolean = history.future.nonEmpty

    /** Plain undo: slide over any markers, then invert one real event. The
      * step count is computed from a single state read because Laminar queues
      * Var updates issued inside an event-handler transaction: a loop that
      * re-reads `stateVar.now()` after each update would spin forever on the
      * stale head event.
      */
    def undoOne(): Unit = {
      val past = stateVar.now().history.past
      val steps = past.indexWhere(e => !isMarker(e)) match {
        case -1 => past.length
        case realEventIdx => realEventIdx + 1
      }
      for (_ <- 0 until steps) updateHistory(_.stepBack())
    }

    /** Plain redo, mirroring [[undoOne]] — but also consume any markers
      * immediately after the real event. Undo slides a checkpoint's marker
      * pair into the future ahead of the event it annotates; a redo that
      * stopped at the real event would strand those markers at the head of
      * the future, costing a dead click to slide back over them. With no real
      * event ahead the whole (marker-only) future is a checkpoint: consume it
      * all, landing on the checkpoint with its layout applied in passing.
      */
    def redoOne(): Unit = {
      val future = stateVar.now().history.future
      val steps = future.indexWhere(e => !isMarker(e)) match {
        case -1 => future.length
        case realEventIdx =>
          val afterReal = realEventIdx + 1
          afterReal + future.drop(afterReal).takeWhile(isMarker).length
      }
      for (_ <- 0 until steps) updateHistory(_.stepForward())
    }

    /** Walk the stream back to the nearest (or named) checkpoint marker,
      * replaying inverses along the way. The marker stays in the past (the
      * "present" position); the layout recorded under it at creation is then
      * re-applied transiently so node positions match the checkpoint. With no
      * marker found this undoes everything.
      */
    def stepBackToCheckpoint(name: Option[String] = None): Unit = {
      val past = stateVar.now().history.past
      // Unnamed = "Undo to checkpoint". Standing at a checkpoint leaves its
      // marker pair at the head of the past; searching from index 0 would
      // match it again and go nowhere, so skip the pair to reach the one
      // before it. A named jump may target the head marker deliberately (the
      // menu's "(present)" entry re-snaps positions), so it searches from 0.
      val searchFrom = (name, past) match {
        case (None, QueryUiEvent.Checkpoint(_) :: (_: QueryUiEvent.Layout) :: _) => 2
        case (None, QueryUiEvent.Checkpoint(_) :: _) => 1
        case _ => 0
      }
      val steps = past.indexWhere(
        {
          case QueryUiEvent.Checkpoint(n) => name.forall(_ == n)
          case _ => false
        },
        searchFrom,
      ) match {
        case -1 => past.length
        case markerIdx => markerIdx
      }
      for (_ <- 0 until steps) updateHistory(_.stepBack())
      past.drop(steps) match {
        case QueryUiEvent.Checkpoint(_) :: (layout: QueryUiEvent.Layout) :: _ =>
          // After the queued step-backs have run, not before
          val _ = window.setTimeout(() => queryUiEvent.applyEvent(layout), 0)
        case _ =>
      }
    }

    /** Forward mirror of [[stepBackToCheckpoint]]; consumes the marker (and
      * the layout event preceding it, which restores the checkpoint's node
      * positions on the way through) so the checkpoint ends at the "present"
      * position.
      */
    def stepForwardToCheckpoint(name: Option[String] = None): Unit = {
      val future = stateVar.now().history.future
      val steps = future.indexWhere {
        case QueryUiEvent.Checkpoint(n) => name.forall(_ == n)
        case _ => false
      } match {
        case -1 => future.length
        case markerIdx => markerIdx + 1
      }
      for (_ <- 0 until steps) updateHistory(_.stepForward())
    }

    /** One menu entry per checkpoint marker in the stream, labeled by where
      * it sits relative to the present; selecting one walks the timeline to
      * it (never truncating the redo stack).
      */
    def checkpointContextMenuItems(): Seq[ContextMenuItem] = {
      val state = stateVar.now()
      val contextItems = Seq.newBuilder[ContextMenuItem]

      for (event <- state.history.future.reverse)
        event match {
          case QueryUiEvent.Checkpoint(name) =>
            val stepForward = () => {
              contextMenuVar.set(None)
              stepForwardToCheckpoint(Some(name))
            }
            contextItems += ContextMenuItem(div(name, em(" (future)")), name, stepForward)
          case _ =>
        }

      for ((event, idx) <- state.history.past.zipWithIndex)
        event match {
          case QueryUiEvent.Checkpoint(name) =>
            val item: HtmlElement = div(name, em(if (idx == 0) " (present)" else " (past)"))
            val stepBack = () => {
              contextMenuVar.set(None)
              stepBackToCheckpoint(Some(name))
            }
            contextItems += ContextMenuItem(item, name, stepBack)
          case _ =>
        }

      contextItems.result()
    }

    def setAtTime(atTime: Option[Long]): Unit =
      if (atTime != stateVar.now().atTime) {
        props.graphData.nodeSet.remove(props.graphData.nodeSet.getIds())
        props.graphData.edgeSet.remove(props.graphData.edgeSet.getIds())
        ExplorerStore.remove(namespaceKeyFor(stateVar.now().namespace))
        stateVar.update(
          _.copy(
            queryBarColor = None,
            history = History.empty,
            animating = false,
            foundNodesCount = None,
            foundEdgesCount = None,
            atTime = atTime,
          ),
        )
        resultsVar.set(None)
        contextMenuVar.set(None)
      }

    /** Switch the explorer to `namespace`. No-op if already on it. Snapshots and persists the
      * outgoing namespace (in-memory `namespaceSnapshots` and `ExplorerStore`), closes its
      * websocket clients, then restores the target namespace from the first source that has
      * it: the in-memory cache, then `ExplorerStore` (IndexedDB), then a fresh/empty state.
      * Every restore path is guarded by `setNamespaceVersion` (via `stillCurrent`) so a rapid
      * second switch can't be clobbered by a slower first one resolving late.
      */
    def setNamespace(namespace: NamespaceParameter): Unit = {
      val previous = stateVar.now()
      if (namespace != previous.namespace) {
        // Close websockets for the old namespace — the new namespace gets
        // its own connection lazily via getWebSocketClient/getWebSocketClientV2
        val oldKey = namespaceKeyFor(previous.namespace)
        wsClients.remove(oldKey).foreach(_.value.flatMap(_.toOption).foreach(_.webSocket.close()))
        wsClientsV2.remove(oldKey).foreach(_.value.flatMap(_.toOption).foreach(_.webSocket.close()))

        // Clear in-flight query state so the spinner and "pending text query"
        // guard don't leak into the target namespace
        stateVar.update(_.copy(runningQueryCount = 0, pendingTextQueries = Set.empty))

        // Snapshot the outgoing namespace's view so its tab can be restored later.
        // Live positions are merged into the stored nodes; physics is disabled at
        // rest, so they hold when the nodes are added back.
        snapshotFor(previous).foreach { case (key, snap) =>
          namespaceSnapshots(key) = snap
          ExplorerStore.save(key, toFullSnapshot(snap))
        }

        // Cards are namespace-scoped, like everything else persisted: the outgoing set
        // was just captured above, so drop it client-side (no server-side closes — the
        // wiretap runtime renews its per-namespace store on switch and closes the old
        // namespace's sockets itself) and forget any in-flight tap opens/restarts so a
        // stale key can't spawn a card in the target namespace.
        cardsStore.resetForNamespaceSwitch()
        pendingTabularOpensVar.set(Set.empty)
        pendingTabularRestartsVar.set(Set.empty)

        // Clear the graph and swap in the target namespace's saved view, if any
        props.graphData.nodeSet.remove(props.graphData.nodeSet.getIds())
        props.graphData.edgeSet.remove(props.graphData.edgeSet.getIds())

        // Swap in the target namespace's search bar state.
        searchStatesByNamespace(namespaceKeyFor(previous.namespace)) = (searchOpenVar.now(), searchTermVar.now())
        val (targetSearchOpen, targetSearchTerm) =
          searchStatesByNamespace.getOrElse(namespaceKeyFor(namespace), (false, ""))
        Var.set(searchOpenVar -> targetSearchOpen, searchTermVar -> targetSearchTerm)

        resultsVar.set(None)
        contextMenuVar.set(None)
        setNamespaceVersion += 1
        val myVersion = setNamespaceVersion
        def stillCurrent(): Boolean = setNamespaceVersion == myVersion
        val targetKey = namespaceKeyFor(namespace)

        namespaceSnapshots.get(targetKey) match {
          case Some(snapshot) =>
            applySnapshot(
              pending = Future.successful(Some(snapshot)),
              namespace = namespace,
              reapplyAppearancesEagerly = true,
              stillCurrent = () => stillCurrent(),
            )

          case None =>
            ExplorerStore.load(targetKey).recover { case _ => None }.foreach {
              case Some(fullSnapshot) =>
                applySnapshot(
                  pending = Future.successful(Some(fromFullSnapshot(fullSnapshot))),
                  namespace = namespace,
                  reapplyAppearancesEagerly = true,
                  stillCurrent = () => stillCurrent(),
                )

              case None =>
                // No saved view for this namespace — set up a fresh/default state. Deferred
                // two animation frames and version-guarded the same way applySnapshot is, so a
                // rapid second switch can't be clobbered by this one resolving late. Only take
                // ownership of restoringVar while still current: a superseded restore that set
                // it true here would never reach the guarded clear below, leaving the loading
                // spinner stuck on after the newer restore already finished.
                if (stillCurrent()) {
                  restoringVar.set(true)
                  val _ = window.requestAnimationFrame { (_: Double) =>
                    val _ = window.requestAnimationFrame { (_: Double) =>
                      if (stillCurrent())
                        try {
                          if (layout != props.initialLayout) {
                            layout = props.initialLayout
                            applyLayoutMode(layout)
                          }
                          pinTracker.resetStateOnly(Set.empty)
                          stateVar.update(
                            _.copy(
                              query = props.initialQuery,
                              queryBarColor = None,
                              history = History.empty,
                              animating = false,
                              foundNodesCount = None,
                              foundEdgesCount = None,
                              atTime = props.initialAtTime,
                              namespace = namespace,
                            ),
                          )
                          resultsHistory.entries.set(Vector.empty)
                          resultsHistory.currentIdx.set(-1)
                          resultsCollapsedVar.set(false)
                          // Run the initial query the first time a namespace is opened
                          if (props.initialQuery.nonEmpty) {
                            val _ = runNodeQueryOntoCanvas(props.initialQuery, namespace)
                          }
                        } finally restoringVar.set(false)
                    }
                  }
                }
            }
        }
      }
    }

    // --- Build the UI ---

    // Step counts come from one state read: Var updates issued inside an
    // event-handler transaction are queued, so a re-reading loop never
    // observes progress (see undoOne)
    def stepBackAll(): Unit =
      for (_ <- 0 until stateVar.now().history.past.length) updateHistory(_.stepBack())
    def stepForwardAll(): Unit =
      for (_ <- 0 until stateVar.now().history.future.length) updateHistory(_.stepForward())

    /** Hidden host for the tap-query match dispatch subscription. Mounted unconditionally
      * so dispatch stays alive for the full lifetime of QueryUi. The wiretap sockets
      * themselves live in the DataService, which renews them per graph namespace.
      */
    val wiretapLifecycle: HtmlElement =
      div(
        display := "none",
        // Tap query dispatch host — joins the service's enabled tap queries (the V2GraphFeed
        // context registered by whichever UI enabled one locally, keyed by tap-query name)
        // with its live handlers under GraphFeedOwner; only names present in both get a
        // dispatch span. `splitSeq` keys those by tap-query name so each span is created
        // once when a tap query becomes (enabled AND live) and torn down when either
        // condition drops — without disturbing the others when the entry set changes.
        children <-- props.dataService.wiretapsSignal
          .combineWith(props.dataService.enabledGraphFeedsSignal)
          .map { case (active, meta) =>
            val tapHandlersByName: Map[String, WiretapHandler] =
              active.getOrElse(ExplorerSettingsModal.GraphFeedOwner, List.empty).map(h => h.key -> h).toMap
            meta.iterator.flatMap { case (name, graphFeed) =>
              tapHandlersByName.get(name).map(h => (name, graphFeed, h))
            }.toList
          }
          .splitSeq(_._1) { strictSignal =>
            val handler = strictSignal.now()._3
            span(
              display := "none",
              handler.matches --> Observer[Json] { message =>
                // Read the tap query fresh on each match rather than capturing it at span
                // creation, so edits to the query or synthetic edges apply live: the tap-query
                // name (and thus this span) is unchanged, so `strictSignal` carries the update.
                val graphFeed = strictSignal.now()._2
                // The wiretap envelope is always a JSON object (`{meta: ..., data: ...}`), so each
                // top-level field becomes a Cypher parameter: queries reference `$data.foo`,
                // `$meta.isPositiveMatch`, etc. Values flow via the parameter map, so no
                //  risk of injection from the wiretap message itself.
                val params = message.asObject.map(_.toMap).getOrElse(Map.empty[String, Json])
                submitQueryWithSyntheticEdges(
                  graphFeed.query,
                  message,
                  graphFeed.syntheticEdges,
                  parameters = params,
                )
              },
            )
          },
      )

    div(
      height := "100%",
      width := "100%",
      overflow := "hidden",
      position := "relative",
      display := "flex",
      flexDirection := "column",
      // Subscribe to external namespace changes (if provided).
      // Using signal --> (not _.updates) so we receive the current value on mount,
      // avoiding a race where fetchNamespaces completes before the subscription is active.
      props.namespaceSignal.map(_ --> { ns => setNamespace(ns) }).getOrElse(emptyMod),
      // Drop saved view state and connections for namespaces deleted server-side,
      // so a recreated graph with the same name starts fresh
      props.invalidatedNamespaces
        .map(_ --> { ns =>
          val key = namespaceKeyFor(ns)
          namespaceSnapshots.remove(key)
          searchStatesByNamespace.remove(key)
          ExplorerStore.remove(key)
          wsClients.remove(key).foreach(_.value.flatMap(_.toOption).foreach(_.webSocket.close()))
          wsClientsV2.remove(key).foreach(_.value.flatMap(_.toOption).foreach(_.webSocket.close()))
          // If the deleted namespace is the one currently displayed, clear its
          // graph data so the user doesn't see stale nodes from a gone namespace
          if (ns == stateVar.now().namespace) {
            props.graphData.nodeSet.remove(props.graphData.nodeSet.getIds())
            props.graphData.edgeSet.remove(props.graphData.edgeSet.getIds())
            stateVar.update(
              _.copy(
                history = History.empty,
                foundNodesCount = None,
                foundEdgesCount = None,
                runningQueryCount = 0,
                pendingTextQueries = Set.empty,
              ),
            )
          }
        })
        .getOrElse(emptyMod),
      // The shared DataService feeds keep the explorer's UI configuration current for as
      // long as it is mounted; saves still write stateVar optimistically and re-converge
      // on the feed's next data change.
      if (canViewUiData)
        List[Modifier[HtmlElement]](
          props.dataService.nodeAppearancesSignal --> { nas =>
            stateVar.update(_.copy(uiNodeAppearances = nas))
          },
          props.dataService.sampleQueriesSignal --> { sqs =>
            stateVar.update(_.copy(sampleQueries = sqs))
          },
          props.dataService.quickQueriesSignal --> { qqs =>
            stateVar.update(_.copy(uiNodeQuickQueries = qqs.map(QuickQueryConversions.v1ToV2)))
          },
        )
      else List.empty[Modifier[HtmlElement]],
      // Subscribe to external refresh trigger (if provided) — re-runs initial query
      props.refreshSignal
        .map(_ --> { _ =>
          if (props.initialQuery.nonEmpty) {
            val _ = runNodeQueryOntoCanvas(props.initialQuery)
          }
        })
        .getOrElse(emptyMod),
      // Results-panel changes (new runs, history navigation, collapse) don't go through
      // updateHistory, so mark persistence dirty here for the periodic autosave. Restores
      // also set these Vars, which costs at most one redundant save per interval.
      resultsHistory.entries.signal.updates --> { _ => persistenceDirty = true },
      resultsHistory.currentIdx.signal.updates --> { _ => persistenceDirty = true },
      resultsCollapsedVar.signal.updates --> { _ => persistenceDirty = true },
      // Card list / expansion changes ride the same periodic autosave. Viewer-level Var
      // tweaks (search, sort, column widths) don't tick these signals — like pan/zoom,
      // they're flushed by the keep-alive save, namespace switch, and beforeunload.
      cardsStore.cards.updates --> { _ => persistenceDirty = true },
      cardsStore.expandedId.updates --> { _ => persistenceDirty = true },
      onMountCallback { _ =>
        val PeriodicSaveIntervalMs = 30000d
        // Force a save at least this often even when nothing is dirty, so this tab's
        // savedAt stays fresh and another tab's purgeStale can't GC a live-but-idle
        // tab's current snapshot as if its tab had closed.
        val KeepAliveTicks = 20 // 10 minutes
        var ticksSinceSave = 0
        val periodicSaveInterval = window.setInterval(
          () => {
            ticksSinceSave += 1
            if (persistenceDirty || ticksSinceSave >= KeepAliveTicks) {
              persistenceDirty = false
              ticksSinceSave = 0
              persistCurrentNamespace()
            }
          },
          PeriodicSaveIntervalMs,
        )
        val beforeUnloadHandler: js.Function1[dom.BeforeUnloadEvent, Unit] = { (_: dom.BeforeUnloadEvent) =>
          window.clearInterval(periodicSaveInterval)
          persistCurrentNamespace()
        }
        window.addEventListener("beforeunload", beforeUnloadHandler)

        // When a namespaceSignal is provided, the signal --> subscription above handles
        // initialization (including the initial value on mount). Otherwise, initialize directly.
        if (props.namespaceSignal.isDefined) () // signal --> handles everything
        else {
          val namespace = stateVar.now().namespace
          props.queryMethod match {
            case QueryMethod.WebSocket => getWebSocketClient(namespace)
            case QueryMethod.WebSocketV2 => getWebSocketClientV2(namespace)
            case _ => ()
          }
          if (props.initialQuery.nonEmpty) {
            val _ = submitQueryBar(UiQueryType.Node)
          }
        }
      },
      // TopBar
      if (props.isQueryBarVisible) {
        // Lifted out of HistoryNavigationButtons' construction (design doc §4: the reload icon
        // moved into the junk drawer's Maintenance section, wired below).
        // Multi-namespace hosts announce themselves one of two ways: enterprise injects a
        // graph selector (`queryBarTrailing`), Novelty drives its Model dropdown through
        // `namespaceSignal`. OSS sets neither — the one single-namespace host — and never
        // sees namespace wording: its confirm drops the scope clause and the drawer offers
        // no all-namespaces purge at all (see JunkDrawer's Maintenance section).
        val multiNamespace = props.queryBarTrailing.isDefined || props.namespaceSignal.isDefined
        val resetGraph: () => Unit = () =>
          if (
            window.confirm(
              "Reset Canvas?\n\nThis will clear all nodes, edges, and results from the canvas " +
              "and delete persisted browser session storage" +
              (if (multiNamespace) " for this namespace." else "."),
            )
          ) {
            val nsKey = namespaceKeyFor(stateVar.now().namespace)
            namespaceSnapshots.remove(nsKey)
            ExplorerStore.remove(nsKey)
            clearCanvas()
          }
        val resetAllNamespaces: () => Unit = () =>
          if (
            window.confirm(
              "Clear All Namespaces?\n\nThis will clear the canvas and delete all persisted " +
              "browser state for every namespace in this tab.",
            )
          ) {
            namespaceSnapshots.clear()
            ExplorerStore.clear()
            wsClients.values.foreach(_.value.flatMap(_.toOption).foreach(_.webSocket.close()))
            wsClientsV2.values.foreach(_.value.flatMap(_.toOption).foreach(_.webSocket.close()))
            wsClients.clear()
            wsClientsV2.clear()
            clearCanvas()
          }
        TopBar(
          query = stateVar.signal.map(_.query),
          updateQuery = (newQuery: String) => stateVar.update(_.copy(queryBarColor = None, query = newQuery)),
          // .distinct: every stateVar update (query-bar color reset, canvas updates, keystrokes)
          // re-emits; downstream `child <--` blocks rebuild the query menu button on each
          // emission, tearing down its open popover and document listeners.
          runningTextQuery = stateVar.signal.map(_.pendingTextQueries.nonEmpty).distinct,
          queryBarColor = stateVar.signal.map(_.queryBarColor),
          sampleQueries = stateVar.signal.map(_.sampleQueries),
          submitButton = (uiQueryType: UiQueryType) => {
            val _ = submitQueryBar(uiQueryType)
          },
          cancelButton = () => cancelPendingTextQueries(),
          // baseUrlOpt is ClientRoutes' effective base URL (empty ⇒ same origin); MonacoQueryInput
          // derives the LSP WebSocket URL from it via lspWebSocketUrl.
          serverUrl = props.routes.baseUrlOpt,
          navButtons = HistoryNavigationButtons(
            canStepBackward = stateVar.signal.map(s => canUndo(s.history)),
            canStepForward = stateVar.signal.map(s => canRedo(s.history)),
            isAnimating = stateVar.signal.map(_.animating),
            undo = () => undoOne(),
            undoMany = () => stepBackToCheckpoint(),
            undoAll = () => stepBackAll(),
            animate = () => stateVar.update(s => s.copy(animating = !s.animating)),
            redo = () => redoOne(),
            redoMany = () => stepForwardToCheckpoint(),
            redoAll = () => stepForwardAll(),
            makeCheckpoint = () => {
              val hist = stateVar.now().history
              val existingNames = (hist.past.iterator ++ hist.future.iterator).collect {
                case QueryUiEvent.Checkpoint(n) => n
              }.toSet
              // Checkpoint names key the navigation menu, so blank or duplicate
              // names would make its entries ambiguous — re-prompt instead
              @tailrec def promptName(message: String): Option[String] =
                Option(window.prompt(message)).map(_.trim) match {
                  case None => None
                  case Some("") => promptName("Name your checkpoint (a name is required)")
                  case Some(name) if existingNames.contains(name) =>
                    promptName(s"""A checkpoint named "$name" already exists. Pick another name""")
                  case some => some
                }
              promptName("Name your checkpoint").foreach { name =>
                // Record the current layout under the marker so checkpoint
                // navigation restores node positions; undo/redo slide over
                // both without costing a click (see isMarker)
                updateHistory(hist => Some(hist.observe(currentLayoutEvent())))
                updateHistory(hist => Some(hist.observe(QueryUiEvent.Checkpoint(name))))
              }
            },
            checkpointMenuItems = () =>
              checkpointContextMenuItems().map { item =>
                ToolbarButton.MenuAction(item.item, item.title, item.action)
              },
            checkpointMenuItemsAvailable = stateVar.signal.map(_.history match {
              case History(past, future) =>
                (past.iterator ++ future.iterator).exists(_.isInstanceOf[QueryUiEvent.Checkpoint])
            }),
            downloadHistory = (snapshotOnly: Boolean) => {
              // Prepend current positions to the downloaded file only: recording a
              // Layout event into live history would truncate the redo stack.
              val layout = currentLayoutEvent()
              val base = if (snapshotOnly) makeSnapshot() else stateVar.now().history
              val history = base.copy(past = layout :: base.past)
              downloadHistoryFile(history, if (snapshotOnly) "snapshot.json" else "history.json")
            },
            downloadGraphJsonLd = () => downloadGraphJsonLd(),
            uploadHistory = files => uploadHistory(files),
            atTime = stateVar.signal.map(_.atTime),
            canSetTime = stateVar.signal.map(_.runningQueryCount == 0),
            openAtTimeModal = () => atTimeModalOpenVar.set(true),
            toggleLayout = toggleNetworkLayout,
            recenterViewport = recenterNetworkViewport,
            isMac = isMac,
            closeOn = closeToolbarMenusBus.events,
          ),
          useV2Api = props.queryMethod match {
            case QueryMethod.RestfulV2 | QueryMethod.WebSocketV2 => true
            case QueryMethod.Restful | QueryMethod.WebSocket => false
          },
          qpEnabled = props.qpEnabled,
          // The JunkDrawer mounts in every host — it carries the only canvas-reset and
          // persisted-state-purge affordances, so it must not depend on the optional
          // enterprise-injected `queryBarTrailing` content. That content (the graph
          // selector) just fills the drawer's Graph section when present.
          trailing = Some(
            JunkDrawer(
              activeGraphName = stateVar.signal.map(_.namespace.namespaceId),
              graphSection = props.queryBarTrailing,
              multiNamespace = multiNamespace,
              // Opens the Explorer Settings modal mounted below (no navigation — the old
              // dedicated settings page is gone). Hidden for users lacking the settings
              // write permissions, matching the gate the old nav item used.
              showExplorerSettings = canEditExplorerSettings,
              onOpenExplorerSettings = () => settingsModalOpenVar.set(true),
              onClearNamespace = resetGraph,
              onResetAllNamespaces = resetAllNamespaces,
              // Selecting a graph in the drawer's namespace list changes the namespace; close
              // the drawer on that change like a menu selection.
              closeOn = stateVar.signal.map(_.namespace).distinct.updates.mapTo(()),
            ),
          ),
          bookmarkDialog = SampleQueryBookmark.editDialog(
            bookmarkDraftVar,
            onSave = (existingIdx, sq) => {
              val current = stateVar.now().sampleQueries
              val updated = existingIdx match {
                case Some(idx) if idx < current.size => current.updated(idx, sq)
                case _ => current :+ sq
              }
              saveSampleQueries(updated)
            },
            onDelete = idx => {
              val current = stateVar.now().sampleQueries
              saveSampleQueries(current.patch(idx, Nil, 1))
            },
          ),
          onBookmark = () => toggleBookmarkDialog(),
          onOpenTapModal = () => openTapModal(),
          onRunInBackground = () => openBackgroundRunModal(),
          // A host with no V2 API document can't start a background run (the dialog is generated
          // from it), so the "Run in background" row is offered only when one is present.
          backgroundQueriesEnabled = props.documentationV2Url.nonEmpty,
          permissions = props.permissions,
          onNewGraphFeed = openFeedEditor,
        )
      } else emptyNode,
      // Canvas region: everything below the TopBar (VisNetwork plus every overlay anchored to
      // it — Loader, node-properties popup, result cards, the ephemeral count indicator, the
      // context menu). `position: relative` here — not on the outer flex container above, which
      // spans the TopBar too — is what makes `.cards-drawer` / `.card-popup` / the loader's
      // `right: 0` etc. resolve against the visible canvas box instead of a box that starts at
      // the TopBar's top edge. `flex: 1` + `min-height: 0` lets it fill exactly the space the
      // TopBar doesn't take (flex-basis 0 avoids the intrinsic min-content height a plain flex
      // item would otherwise impose, which is what let this region overflow its own container).
      div(
        cls := Styles.canvasRegion,
        position := "relative",
        flex := "1 1 0%",
        minHeight := "0",
        width := "100%",
        overflow := "hidden",
        // Loader — shows for running queries and during graph restore
        child <-- stateVar.signal.map(_.runningQueryCount).combineWith(restoringVar.signal).map {
          case (queryCount, restoring) =>
            val pendingCount = queryCount + (if (restoring) 1 else 0)
            Loader(
              pendingCount,
              if (
                queryCount > 0 &&
                (props.queryMethod == QueryMethod.WebSocket || props.queryMethod == QueryMethod.WebSocketV2)
              )
                Some(() => cancelAllRunningQueries())
              else None,
            )
        },
        // VisNetwork
        VisNetwork(
          data = props.graphData,
          afterNetworkInit = afterNetworkInit,
          clickHandler = _ => contextMenuVar.set(None),
          contextMenuHandler = _.preventDefault(),
          keyDownHandler = networkKeyDown,
          options = networkOptions,
        ),
        stateVar.signal.map(_.uiNodeAppearances).distinct.updates --> { _ =>
          reapplyAppearances()
        },
        // The document-wide shortcuts (Cmd+F / Ctrl+F for canvas search, undo and redo), followed by
        // what keeps the canvas search results current and the search bar itself.
        inContext(canvasRegion => documentEvents(_.onKeyDown) --> (e => documentKeyDown(e, canvasRegion.ref))),
        onMountUnmountCallback(
          mount = _ => props.graphData.nodeSet.on("*", onNodeSetChange),
          unmount = _ => props.graphData.nodeSet.off("*", onNodeSetChange),
        ), {
          var lastActiveSearchTerm = ""
          activeSearchTermSignal.updates --> { term =>
            onActiveSearchTermChange(lastActiveSearchTerm, term)
            lastActiveSearchTerm = term
          }
        },
        child <-- searchOpenVar.signal.map {
          case true =>
            CanvasSearch.bar(
              termVar = searchTermVar,
              resultCount = searchResultsVar.signal.map(_.size),
              currentPosition = searchResultsVar.signal.combineWith(searchCurrentIdVar.signal).map {
                case (results, current) => current.map(results.indexOf).filter(_ >= 0)
              },
              focusRequests = searchFocusBus.events,
              onNext = () => stepSearchResult(1),
              onPrevious = () => stepSearchResult(-1),
              onClose = () => searchOpenVar.set(false),
            )
          case false => emptyNode
        },
        // Physics toggle
        // `.distinct` is essential: `Signal.map` does not dedupe, so without it this
        // subscriber fires on every unrelated `stateVar` update and overrides the
        // physics state that `withPhysics` is trying to maintain.
        stateVar.signal.map(_.animating).distinct.updates --> { animating =>
          network.foreach(_.setOptions(new vis.Network.Options {
            override val physics = new vis.Network.Options.Physics {
              override val enabled = animating
            }
          }))
        },
        // Node properties popup
        child <-- nodePopupVar.signal.map {
          case Some(state) =>
            NodePropertiesPopup(
              state,
              closePopup = () => nodePopupVar.set(None),
              submitQuery = query => runNodeQueryOntoCanvas(query).getOrElse(Future.successful(())),
              onBack = (bx, by) => nodePopupBackVar.now().fold(nodePopupVar.set(None))(_(bx, by)),
              onRefreshProperties = (rx, ry) => nodePopupRefreshVar.now().foreach(_(rx, ry)),
              onEditingChange = nodePopupEditingVar.writer,
              editDisabled = props.nodePropertiesEditDisabled,
              searchTerm = activeSearchTermSignal,
            )
          case None => emptyNode
        },
        // Result cards (exploration UI redesign): right-edge minimized drawer + the one
        // expanded popup, floating over the canvas. Adhoc query results auto-capture into
        // cards via cardsStore.lifecycleMods; the old ResultsPanel drawer/CanvasDoor no
        // longer mount here, so adhoc runs land only in cards (design doc §3, phase 1).
        MinimizedDrawer(
          cardsStore.minimizedCards,
          cardsStore.drawerSearch,
          cardsStore.dispatch,
          hasCards = cardsStore.cards.map(_.nonEmpty),
          popupOpen = cardsStore.expandedId.map(_.isDefined),
        ),
        CardPopup(
          cardsStore.expandedCard,
          cardsStore.dispatch,
          editVisible = props.resultCardEditVisible,
        ),
        // Bottom-left graph-feed pills: the live on/off switch for each feed the
        // user keeps in their graph menu (see GraphFeedChips). Mounted unconditionally:
        // it needs only tap-query read, and `graphFeedsSignal` self-gates to `Pot.Empty`
        // without that permission, so no unpermitted polling starts.
        GraphFeedChips(
          graphFeeds = props.dataService.graphFeedsSignal,
          wiretap = props.dataService,
          prefs = graphMenuPrefs,
          currentNamespace = props.dataService.currentNamespaceSignal.map(_.namespaceId),
        ),
        graphMenuPrefs.mods,
        cardsStore.lifecycleMods,
        resolvePendingTabularOpens,
        // Ephemeral result-count overlay (design doc §5), same layer/positioning family as
        // the Loader above.
        ResultCountIndicator(
          resultCountBus.events,
          // `.distinct` so the indicator's counters DOM isn't rebuilt on every unrelated
          // stateVar tick (e.g. per keystroke in the query bar) — same reason the other
          // stateVar projections below distinct.
          nodeCount = stateVar.signal.map(_.foundNodesCount).distinct,
          edgeCount = stateVar.signal.map(_.foundEdgesCount).distinct,
          fadeMs = CardDefaults.IndicatorFadeMs,
        ),
        // "as of 3 hours ago" in the top-left corner while a query time is pinned; opens the
        // query-time dialog like the toolbar's clock.
        AtTimeTag(
          atTime = stateVar.signal.map(_.atTime).distinct,
          canSetTime = stateVar.signal.map(_.runningQueryCount == 0).distinct,
          openAtTimeModal = () => atTimeModalOpenVar.set(true),
        ),
        // ContextMenu
        child <-- contextMenuVar.signal.map {
          case Some(ContextMenuState(x, y, model)) => ContextMenu.fromModel(x, y, model)
          case None => emptyNode
        },
      ), // end canvas region
      // Standing-query tap modal (design doc §2): opened from the query split button's
      // "Standing query results…" item. Fixed-position overlay (`.tap-modal-overlay`
      // is `position: fixed; inset: 0`), so it is mounted outside the canvas region rather
      // than anchored to it — a true viewport-level modal, not a canvas overlay.
      TapModal(
        openSignal = tapModalOpenVar.signal,
        setOpen = tapModalOpenVar.writer,
        catalog = tapCatalogSignal,
        tappedKeys = tappedKeys,
        onOpenTabular = (target: TapTarget) => openTabularTap(target),
        onFocusExisting = (target: TapTarget) => cardsStore.focusTarget(target),
      ),
      // Run-in-background dialog (query bar → ⌄ → "Run in background"). Same viewport-level
      // fixed overlay as the tap modal above, for the same reason.
      BackgroundRunModal(
        openSignal = backgroundRunOpenVar.signal,
        setOpen = backgroundRunOpenVar.writer,
        query = stateVar.signal.map(_.query),
        spec = backgroundRunSpecVar.signal,
        editorConfig = editorConfig,
        onSubmit = body => runInBackground(body),
        submitting = backgroundRunSubmittingVar.signal,
        error = backgroundRunErrorVar.signal,
      ),
      // Query-time dialog (toolbar → clock button): live now, or pin every query to one
      // instant. Same viewport-level fixed overlay as the tap modal above.
      AtTimeModal(
        openSignal = atTimeModalOpenVar.signal,
        setOpen = atTimeModalOpenVar.writer,
        atTime = stateVar.signal.map(_.atTime),
        onSet = setAtTime(_),
      ),
      // Explorer Settings modal (junk drawer → Configure → "Explorer settings…"): the
      // tap-query / sample-query / quick-query / node-appearance catalogs, overlaying the
      // explorer instead of navigating to the old dedicated settings page. Same
      // viewport-level fixed overlay as the tap modal above. Mounted only for users
      // allowed to edit settings: the modal's feed binders subscribe on mount (the modal
      // is always mounted, only display-toggled), and an unpermitted user's subscription
      // would start the very polls `canViewUiData` gates off above.
      if (canEditExplorerSettings)
        ExplorerSettingsModal(
          openSignal = settingsModalOpenVar.signal,
          setOpen = settingsModalOpenVar.writer,
          dataService = props.dataService,
          editorConfig = editorConfig,
          menuPrefs = graphMenuPrefs,
        )
      else emptyNode,
      // Standalone graph-feed dialog (query menu → "New graph feed"): just the feed editor,
      // without the rest of the settings modal.
      // Same viewport-level fixed overlay and the same permission gate as the settings
      // modal, for the same reasons.
      if (canEditExplorerSettings)
        GraphFeedModal(
          requests = feedEditorRequests.events,
          onOpenChange = graphFeedModalOpenVar.writer,
          dataService = props.dataService,
          editorConfig = editorConfig,
          onSaved = (feed, drawing) =>
            toastVar.set(
              Some(
                ToastMessage(
                  if (drawing) s"""Feed "${feed.name}" saved (shared with everyone) and drawing on your graph"""
                  else s"""Feed "${feed.name}" saved (shared with everyone)""",
                  ToastVariant.Success,
                ),
              ),
            ),
        )
      else emptyNode,
      // WiretapStore lifecycle + tap-query dispatch host. Mounted as long as QueryUi is
      // mounted so subscriptions survive across UI state; the namespace-keyed inner child
      // renews the WiretapStore on namespace change and tears down all open WebSockets
      // on unmount.
      wiretapLifecycle,
      // Toast notifications
      Toast(toastVar),
    )
  }

  /** Create a QueryUi from options (replacing makeQueryUi) */
  def fromOptions(
    options: QueryUiOptions,
    routes: ClientRoutes,
    dataService: DataService,
    permissions: Option[Set[String]] = None,
    namespaceSignal: Option[Signal[NamespaceParameter]] = None,
    initialNamespace: NamespaceParameter = NamespaceParameter.defaultNamespaceParameter,
    refreshSignal: Option[EventStream[Unit]] = None,
    queryBarTrailing: Option[HtmlElement] = None,
    invalidatedNamespaces: Option[EventStream[NamespaceParameter]] = None,
    documentationV2Url: Option[String] = None,
    nodePropertiesEditDisabled: Option[String] = None,
    resultCardEditVisible: Boolean = true,
  ): HtmlElement = {
    val nodeSet = options.visNodeSet.getOrElse(new vis.DataSet(js.Array[vis.Node]()))
    val edgeSet = options.visEdgeSet.getOrElse(new vis.DataSet(js.Array[vis.Edge]()))
    val visData = new vis.Data {
      override val nodes = nodeSet
      override val edges = edgeSet
    }

    val queryMethod = QueryMethod.parseQueryMethod(options)

    apply(
      Props(
        routes = routes,
        dataService = dataService,
        graphData = VisData(visData, nodeSet, edgeSet),
        initialQuery = options.initialQuery.getOrElse(""),
        nodeResultSizeLimit = options.nodeResultSizeLimit.getOrElse(100).toLong,
        onNetworkCreate = options.onNetworkCreate.toOption,
        isQueryBarVisible = options.isQueryBarVisible.getOrElse(true),
        showEdgeLabels = options.showEdgeLabels.getOrElse(true),
        showHostInTooltip = options.showHostInTooltip.getOrElse(true),
        nodePropertiesEditDisabled = nodePropertiesEditDisabled,
        resultCardEditVisible = resultCardEditVisible,
        initialAtTime = options.queryHistoricalTime.toOption.map(_.toLong),
        initialLayout = options.layout.getOrElse("graph").toLowerCase match {
          case "tree" => NetworkLayout.Tree
          case "graph" | _ => NetworkLayout.Graph
        },
        queryMethod = queryMethod,
        qpEnabled = options.qpEnabled.getOrElse(false),
        permissions = permissions,
        namespaceSignal = namespaceSignal,
        initialNamespace = initialNamespace,
        refreshSignal = refreshSignal,
        queryBarTrailing = queryBarTrailing,
        invalidatedNamespaces = invalidatedNamespaces,
        documentationV2Url = documentationV2Url,
      ),
    )
  }
}
