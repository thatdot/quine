package com.thatdot.quine.webapp.views

import com.raquo.laminar.api.L._

import com.thatdot.apidocs.interactive.InteractiveDocs
import com.thatdot.quine.webapp.{AuthEvents, QuineUiOptions}

object DocsV2View {
  def apply(options: QuineUiOptions, deepLinksEnabled: Signal[Boolean]): HtmlElement =
    InteractiveDocs(
      openApiSpecUrl = options.documentationV2Url,
      serverUrl = options.serverUrl.toOption.filter(_.nonEmpty),
      bearerTokenVariable = "QUINE_TOKEN",
      tryItStorageKey = "quine.apiDocs.tryIt",
      deepLinksEnabled = deepLinksEnabled,
      onUnauthorized = () => AuthEvents.unauthorized.emit(()),
    )
}
