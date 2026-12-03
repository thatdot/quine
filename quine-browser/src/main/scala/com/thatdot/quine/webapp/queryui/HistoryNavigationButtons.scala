package com.thatdot.quine.webapp.queryui

import com.raquo.laminar.api.L._
import org.scalajs.dom

import com.thatdot.quine.webapp.Styles
import com.thatdot.quine.webapp.components.ToolbarButton

/** Bar of buttons for adjusting history */
object HistoryNavigationButtons {

  private def currentTime(atTimeOpt: Option[Long]): String = atTimeOpt.fold("now")(AtTimeInput.formatIso)

  /** The clock button. While a time is pinned the glyph fills and turns amber, the hue the app
    * already uses for a paused stream, not the blue that means hover or pressed elsewhere in
    * the bar; the words ("as of 3 hours ago") are on the canvas, in [[AtTimeTag]].
    */
  private def queryTime(
    atTime: Signal[Option[Long]],
    canSetTime: Signal[Boolean],
    openAtTimeModal: () => Unit,
  ): HtmlElement =
    htmlTag("i")(
      cls <-- atTime
        .combineWith(canSetTime)
        .map { case (t, canSet) =>
          val icon = if (t.isDefined) "ion-ios-time" else "ion-ios-time-outline"
          val state = if (canSet) Styles.clickable else Styles.disabled
          val pin = if (t.isDefined) s" ${AtTimeModalStyles.toolbarPinned}" else ""
          s"$icon ${Styles.navBarButton} $state$pin"
        }
        .distinct,
      title <-- atTime.map(t => s"Querying for time: ${currentTime(t)}").distinct,
      onClick.compose(_.sample(canSetTime)) --> Observer[Boolean](canSet => if (canSet) openAtTimeModal()),
    )

  def apply(
    canStepBackward: Signal[Boolean],
    canStepForward: Signal[Boolean],
    isAnimating: Signal[Boolean],
    undo: () => Unit,
    undoMany: () => Unit,
    undoAll: () => Unit,
    animate: () => Unit,
    redo: () => Unit,
    redoMany: () => Unit,
    redoAll: () => Unit,
    makeCheckpoint: () => Unit,
    checkpointMenuItems: () => Seq[ToolbarButton.MenuAction],
    checkpointMenuItemsAvailable: Signal[Boolean],
    downloadHistory: Boolean => Unit,
    downloadGraphJsonLd: () => Unit,
    uploadHistory: dom.FileList => Unit,
    atTime: Signal[Option[Long]],
    canSetTime: Signal[Boolean],
    openAtTimeModal: () => Unit,
    toggleLayout: () => Unit,
    recenterViewport: () => Unit,
    isMac: Boolean,
    closeOn: EventStream[Unit],
  ): HtmlElement = {
    var uploadInputEl: Option[dom.html.Input] = None

    div(
      flexGrow := "0",
      flexShrink := "0",
      display := "flex",
      alignItems := "center",
      // Play/Pause: first, so the three most-used buttons (play/pause, undo, redo) sit together
      // at the left end of the toolbar.
      ToolbarButton.dynamic(
        ionClass = isAnimating.map(a => if (a) "ion-ios-pause" else "ion-ios-play"),
        tooltipTitle = isAnimating.map(a => if (a) "Stop animating graph" else "Animate graph"),
        onClickAction = _ => animate(),
      ),
      // Undo button: left-click = undo, right-click = {Undo, Undo to checkpoint, Undo all}
      ToolbarButton(
        "ion-ios-undo",
        if (isMac) "Undo (⌘Z). Right-click for more options." else "Undo (Ctrl+Z). Right-click for more options.",
        enabled = canStepBackward,
        onClickAction = _ => undo(),
        menuActions = () =>
          Seq(
            ToolbarButton.MenuAction("Undo", "Undo previous change", undo),
            ToolbarButton.MenuAction("Undo to checkpoint", "Undo until previous checkpoint", undoMany),
            ToolbarButton.MenuAction("Undo all", "Undo all changes", undoAll),
          ),
        closeOn = closeOn,
      ),
      // Redo button: left-click = redo, right-click = {Redo, Redo to checkpoint, Redo all}
      ToolbarButton(
        "ion-ios-redo",
        // Ctrl+Shift+Z also redoes elsewhere; the tooltip names the one Windows and Linux users expect.
        if (isMac) "Redo (⇧⌘Z). Right-click for more options." else "Redo (Ctrl+Y). Right-click for more options.",
        enabled = canStepForward,
        onClickAction = _ => redo(),
        menuActions = () =>
          Seq(
            ToolbarButton.MenuAction("Redo", "Redo next change", redo),
            ToolbarButton.MenuAction("Redo to checkpoint", "Redo until next checkpoint", redoMany),
            ToolbarButton.MenuAction("Redo all", "Redo all changes", redoAll),
          ),
        closeOn = closeOn,
      ),
      // Checkpoint button: left-click = create, right-click = navigate to checkpoint
      ToolbarButton(
        "ion-ios-location-outline",
        "Create a checkpoint (right-click to navigate checkpoints)",
        onClickAction = _ => makeCheckpoint(),
        menuActions = checkpointMenuItems,
        hasExtraOptions = checkpointMenuItemsAvailable,
        closeOn = closeOn,
      ),
      // Data button: left-click = download history, right-click = {History Log, Snapshot, Graph, Upload}
      ToolbarButton(
        "ion-ios-cloud-download-outline",
        "Download history log (right-click for more options)",
        onClickAction = _ => downloadHistory(false),
        menuActions = () =>
          Seq(
            ToolbarButton.MenuAction("History Log", "Download the full history log", () => downloadHistory(false)),
            ToolbarButton
              .MenuAction("History Snapshot", "Download the current history snapshot", () => downloadHistory(true)),
            ToolbarButton
              .MenuAction("Current Graph", "Download the current graph as JSON-LD", () => downloadGraphJsonLd()),
            ToolbarButton
              .MenuAction("Upload History", "Upload a history log file", () => uploadInputEl.foreach(_.click())),
          ),
        closeOn = closeOn,
      ),
      // Hidden file input for upload
      input(
        typ := "file",
        nameAttr := "file",
        display := "none",
        onMountCallback(ctx => uploadInputEl = Some(ctx.thisNode.ref)),
        onChange --> { e =>
          val files = e.target.asInstanceOf[dom.html.Input].files
          uploadHistory(files)
        },
      ),
      // Time button: opens the query-time dialog (AtTimeModal), mounted by the host at viewport
      // level alongside the other explorer modals.
      queryTime(atTime, canSetTime, openAtTimeModal),
      // Layout toggle
      ToolbarButton.simple(
        "ion-android-share-alt",
        "Toggle between a tree and graph layout of nodes",
        onClickAction = _ => toggleLayout(),
      ),
      // Recenter viewport
      ToolbarButton.simple(
        "ion-pinpoint",
        "Recenter the viewport to the initial location",
        onClickAction = _ => recenterViewport(),
      ),
      // Reset canvas (clear canvas / reset persisted state) lives in the junk drawer's
      // Maintenance section (design doc §4), wired directly by the host.
    )
  }
}
