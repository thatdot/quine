package com.thatdot.apidocs.interactive

import com.raquo.laminar.api.L._

import com.thatdot.apidocs.readonly.{Operation, ReadOnlyDocs}

/** The tabs of a docs page: an overview tab, and a tab per opened operation.
  *
  * This class holds which operation tabs are open and which tab is active. Its methods open and
  * close tabs, and build the row of tabs and the pages beneath it. Every open tab's page stays
  * mounted while hidden, so switching tabs keeps its scroll position and everything else about it.
  */
final class Tabs {
  private val open = Var(List.empty[Operation])
  // None means the overview tab.
  private val activeKey = Var(Option.empty[String])

  /** The operations that have a tab, in tab order. */
  val openOperations: Signal[List[Operation]] = open.signal

  /** The operation whose tab is active, or None if the overview is. */
  val active: Signal[Option[Operation]] =
    activeKey.signal.combineWithFn(open.signal)((key, ops) => ops.find(op => key.contains(op.key))).distinct

  /** Opens a tab for `op`, or switches to its tab if one is already open. */
  def openTab(op: Operation): Unit = {
    open.update(ops => if (ops.exists(_.key == op.key)) ops else ops :+ op)
    activeKey.set(Some(op.key))
  }

  /** Switches to the overview. */
  def openOverview(): Unit = activeKey.set(None)

  /** Closes the tab of the operation with the given key. Closing the active tab activates its right
    * neighbour, else its left neighbour, else the overview.
    */
  def closeTab(key: String): Unit = {
    val index = open.now().indexWhere(_.key == key)
    val remaining = open.now().filterNot(_.key == key)
    open.set(remaining)
    if (activeKey.now().contains(key))
      activeKey.set(remaining.lift(index).orElse(remaining.lift(index - 1)).map(_.key))
  }

  private def isActive(key: Option[String]): Signal[Boolean] = activeKey.signal.map(_ == key)

  /** Returns the row of tabs. The first tab, a menu icon, is the overview. */
  def bar: HtmlElement =
    div(
      cls := "api-docs-tabbar",
      button(
        cls := "api-docs-tab-home",
        title := "All endpoints",
        aria.label := "All endpoints",
        cls("active") <-- isActive(None),
        onClick --> (_ => openOverview()),
        menuIcon,
      ),
      div(
        cls := "api-docs-tabs",
        role := "tablist",
        children <-- open.signal.splitSeq(_.key)(tab => operationTab(tab.now())),
      ),
    )

  private def operationTab(op: Operation): HtmlElement =
    div(
      cls := "api-docs-tab",
      role := "tab",
      title := s"${op.method} ${op.path}",
      cls("active") <-- isActive(Some(op.key)),
      onClick --> (_ => activeKey.set(Some(op.key))),
      // A middle click closes the tab, as in a web browser.
      onMouseUp.filter(_.button == 1) --> (_ => closeTab(op.key)),
      ReadOnlyDocs.methodBadge(op.method),
      span(cls := "api-docs-tab-title", op.title),
      button(
        cls := "api-docs-tab-close",
        title := "Close tab",
        "×",
        onClick.stopPropagation --> (_ => closeTab(op.key)),
      ),
    )

  /** Returns the overview tab's page, which shows `content` while the tab is active. */
  def overviewPage(content: HtmlElement): HtmlElement = page(None, content)

  /** Returns the page of `op`'s tab, which shows `content` while the tab is active. */
  def operationPage(op: Operation, content: HtmlElement): HtmlElement = page(Some(op.key), content)

  private def page(key: Option[String], content: HtmlElement): HtmlElement =
    div(
      cls := "api-docs-page",
      display <-- isActive(key).map(if (_) "block" else "none"),
      content,
    )

  /** Three horizontal lines. */
  private def menuIcon: SvgElement =
    svg.svg(
      svg.viewBox := "0 0 16 16",
      svg.width := "16",
      svg.height := "16",
      svg.path(
        svg.d := "M2 4h12M2 8h12M2 12h12",
        svg.stroke := "currentColor",
        svg.strokeWidth := "1.75",
        svg.strokeLineCap := "round",
        svg.fill := "none",
      ),
    )
}
