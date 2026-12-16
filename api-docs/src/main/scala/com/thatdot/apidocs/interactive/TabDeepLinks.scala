package com.thatdot.apidocs.interactive

import com.raquo.laminar.api.L._
import org.scalajs.dom

import com.thatdot.apidocs.readonly.{ApiSpec, DeepLinks, Operation}

/** Contains the code that connects the [[Tabs]] of a docs page to [[DeepLinks]]. */
object TabDeepLinks {

  /** Keeps a docs page's active tab and the hash of the browser's URL in step while deep links are enabled.
    *
    *  - When deep links become enabled, the page opens the operation that the hash links to, or the
    *    overview if there is no such operation. If there is no
    *    hash, the page keeps its active tab and the hash is set to match.
    *  - When the user changes the hash, the page opens the operation that the hash links to, or the overview
    *    if there is no such operation.
    *  - When the active tab changes, the hash is replaced, without adding to the browser's history.
    *
    * A nonempty hash that does not begin with `#/` belongs to something else on the host page, so the docs
    * page neither acts on it nor replaces it until the active tab changes.
    *
    * @param enabled whether deep links are enabled, which should be so for at most one docs page at a time
    */
  def apply(spec: ApiSpec, tabs: Tabs, enabled: Signal[Boolean]): Modifier[HtmlElement] = {
    def follow(hash: String): Unit = DeepLinks.operationAt(spec, hash) match {
      case Some(op) => tabs.openTab(op)
      case None => tabs.openOverview()
    }
    List(
      enabled.withCurrentValueOf(tabs.active) --> { case (isEnabled, active) =>
        if (isEnabled) {
          val hash = dom.window.location.hash
          if (hash.startsWith("#/")) follow(hash)
          else if (hash.isEmpty) writeHash(spec, active)
        }
      },
      // The event's URL is used because the hash may have been rewritten since the event was triggered: a
      // host page's router can respond to the same change by enabling deep links again.
      windowEvents(_.onHashChange).withCurrentValueOf(enabled) --> { case (event, isEnabled) =>
        val hash = event.newURL.dropWhile(_ != '#')
        if (isEnabled && DeepLinks.isForDocs(hash)) follow(hash)
      },
      tabs.active.updates.withCurrentValueOf(enabled) --> { case (active, isEnabled) =>
        if (isEnabled) writeHash(spec, active)
      },
    )
  }

  /** Replaces the hash of the browser's URL by one that links to `active`, or removes it for the overview,
    * unless it links there already. Keeps the rest of the URL and the state of its history entry.
    */
  private def writeHash(spec: ApiSpec, active: Option[Operation]): Unit = {
    val location = dom.window.location
    if (DeepLinks.operationAt(spec, location.hash) != active) {
      val url = location.pathname + location.search + active.fold("")(DeepLinks.hashOf(spec, _))
      dom.window.history.replaceState(dom.window.history.state, "", url)
    }
  }
}
