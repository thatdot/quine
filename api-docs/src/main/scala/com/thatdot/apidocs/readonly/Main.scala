package com.thatdot.apidocs.readonly

import com.raquo.laminar.api.L._
import org.scalajs.dom

object Main {

  /** This is what gets called when a website loads the `<script>` element for these read-only API docs.
    * It builds the docs and attaches them to the `<div id="api-docs" data-openapi-spec-url="...">` element.
    */
  def main(args: Array[String]): Unit = {
    val container = dom.document.getElementById("api-docs")
    render(container, ReadOnlyDocs(container.getAttribute("data-openapi-spec-url")))
    ()
  }
}
