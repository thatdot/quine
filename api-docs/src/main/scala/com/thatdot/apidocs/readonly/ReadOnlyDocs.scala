package com.thatdot.apidocs.readonly

import scala.scalajs.js

import com.raquo.laminar.api.L._
import io.circe.Json
import org.scalajs.dom

/** Read-only documentation for an OpenAPI document. */
object ReadOnlyDocs {

  /** Returns the read-only docs page.
    *
    * @param openApiSpecUrl The URL from which the OpenAPI document is downloaded.
    */
  def apply(openApiSpecUrl: String): HtmlElement =
    div(
      cls := "api-docs",
      child <-- SpecDownloadState.download(openApiSpecUrl).map {
        case SpecDownloadState.Loading => SpecDownloadState.loadingView
        case failed: SpecDownloadState.Failed => SpecDownloadState.failedView(failed)
        case SpecDownloadState.Loaded(spec) => loaded(spec)
      },
    )

  /** What the docs page is showing.
    *
    * @param operation the operation being shown, or None for the overview
    * @param overviewScroll how far down the window was scrolled when the overview was last left
    */
  final private case class Showing(operation: Option[Operation], overviewScroll: Double)

  private def loaded(spec: ApiSpec): HtmlElement = {
    val showing: Signal[Showing] = windowEvents(_.onHashChange)
      .map(_ => dom.window.location.hash)
      .filter(DeepLinks.isForDocs)
      .scanLeft(Showing(DeepLinks.operationAt(spec, dom.window.location.hash), overviewScroll = 0)) { (last, hash) =>
        val operation = DeepLinks.operationAt(spec, hash)
        if (operation == last.operation) last
        else Showing(operation, if (last.operation.isEmpty) dom.window.pageYOffset else last.overviewScroll)
      }
      .distinct
    // The group that the overview should scroll to when it is next shown.
    var requestedGroup = Option.empty[OperationGroup]
    // The overview stays mounted while it is hidden, which keeps the text of its filter.
    val overviewPage = div(
      cls := "api-docs-page",
      display <-- showing.map(s => if (s.operation.isEmpty) "block" else "none"),
      overview(spec, onOpen = None),
    )
    div(
      overviewPage,
      child.maybe <-- showing.map(_.operation.map { op =>
        div(
          cls := "api-docs-page",
          operationPage(spec, op, Observer[OperationGroup](group => requestedGroup = Some(group))),
        )
      }),
      manualScrollRestoration,
      showing.updates --> { s =>
        val groupName = requestedGroup.map(_.name)
        requestedGroup = None
        // By the next frame, the page has been built and is about to be painted.
        dom.window.requestAnimationFrame { _ =>
          val groupElement = groupName.flatMap { name =>
            overviewPage.ref.querySelectorAll("[data-group]").find(_.getAttribute("data-group") == name)
          }
          s.operation match {
            case Some(_) => scrollWindowTo(0)
            case None => groupElement.fold(scrollWindowTo(s.overviewScroll))(scrollWindowTo)
          }
        }
        ()
      },
    )
  }

  /** While mounted, stops the browser from scrolling the window when the user goes back or forward. The
    * browser would do so before the docs page shows the content that the scroll position is for.
    */
  private def manualScrollRestoration: Modifier[HtmlElement] = {
    val history = dom.window.history.asInstanceOf[js.Dynamic]
    onMountUnmountCallback(
      mount = _ => history.scrollRestoration = "manual",
      unmount = _ => history.scrollRestoration = "auto",
    )
  }

  // These scroll instantly even if the host page's stylesheet asks for smooth scrolling.
  private def scrollWindowTo(y: Double): Unit = {
    dom.window.asInstanceOf[js.Dynamic].scrollTo(js.Dynamic.literal(top = y, behavior = "instant"))
    ()
  }
  private def scrollWindowTo(element: dom.Element): Unit = {
    element.asInstanceOf[js.Dynamic].scrollIntoView(js.Dynamic.literal(block = "start", behavior = "instant"))
    ()
  }

  private def operationPage(spec: ApiSpec, op: Operation, onOpenGroup: Observer[OperationGroup]): HtmlElement =
    div(
      cls := "api-docs-operation",
      div(
        cls := "api-docs-op-head",
        breadcrumb(spec, op, onOpenGroup),
        titleRow(op),
        endpointBar(op),
      ),
      operationDescription(op),
      operationContent(spec, op),
    )

  /** Returns links to the overview and to the operation's group within it.
    *
    * @param onOpenGroup receives the operation's group when the user follows the link to it
    */
  private def breadcrumb(spec: ApiSpec, op: Operation, onOpenGroup: Observer[OperationGroup]): HtmlElement =
    navTag(
      cls := "api-docs-breadcrumb",
      aria.label := "Breadcrumb",
      a(href := "#/", spec.title),
      spec.groups.find(_.operations.contains(op)).map { group =>
        List(
          span(aria.hidden := true, "›"),
          a(href := "#/", group.name, onClick.filterNot(opensElsewhere).mapTo(group) --> onOpenGroup),
        )
      },
    )

  /** Whether a click on a link opens the link elsewhere, such as in a new browser tab. */
  private def opensElsewhere(e: dom.MouseEvent): Boolean = e.ctrlKey || e.metaKey || e.shiftKey || e.altKey

  // ---------------------------------------------------------------------------------------------
  // Pieces of the overview

  /** Returns a filterable list of every operation, grouped by tag. Each operation is a link to itself (see
    * [[DeepLinks]]).
    *
    * @param onOpen receives the operation that the user clicks, instead of the browser following its link.
    *        If None, the browser follows the link.
    */
  def overview(spec: ApiSpec, onOpen: Option[Observer[Operation]]): HtmlElement = {
    val filter = Var("")
    div(
      cls := "api-docs-overview",
      div(
        cls := "api-docs-page-head",
        h2(cls := "api-docs-title", spec.title),
        spec.version.map(v => span(cls := "api-docs-version", s"v$v")),
        input(
          typ := "search",
          cls := "api-docs-input api-docs-filter",
          placeholder := "Filter operations",
          controlled(value <-- filter.signal, onInput.mapToValue --> filter),
        ),
      ),
      spec.description.map(Markdown(_)),
      children <-- filter.signal.map(_.trim.toLowerCase).map { f =>
        spec.groups.flatMap { group =>
          val ops = group.operations.filter { op =>
            f.isEmpty || op.title.toLowerCase.contains(f) || op.path.toLowerCase.contains(f) ||
            op.method.toLowerCase == f || group.name.toLowerCase.contains(f)
          }
          if (ops.isEmpty) None
          else
            Some(
              section(
                group.name,
                dataAttr("group") := group.name,
                div(
                  cls := "api-docs-overview-ops",
                  group.description.map(d => div(cls := "api-docs-overview-group-description", Markdown(d))),
                  ops.map { op =>
                    a(
                      cls := "api-docs-overview-op",
                      cls("deprecated") := op.deprecated,
                      href := DeepLinks.hashOf(spec, op),
                      onOpen.map(observer => onClick.filterNot(opensElsewhere).preventDefault.mapTo(op) --> observer),
                      methodBadge(op.method),
                      span(cls := "api-docs-overview-op-title", op.title),
                      code(cls := "api-docs-overview-op-path", op.path),
                    )
                  },
                ),
              ),
            )
        }
      },
    )
  }

  def methodBadge(method: String): HtmlElement =
    span(
      cls := s"api-docs-method api-docs-method-${method.toLowerCase}",
      method match {
        case "DELETE" => "DEL"
        case "OPTIONS" => "OPT"
        case other => other
      },
    )

  // ---------------------------------------------------------------------------------------------
  // Pieces of an operation's page

  /** Returns the operation's title, followed by `extras`. */
  def titleRow(op: Operation, extras: Modifier[HtmlElement]*): HtmlElement =
    div(
      cls := "api-docs-op-title-row",
      h2(cls := "api-docs-op-title", op.title),
      if (op.deprecated) span(cls := "api-docs-badge-deprecated", "deprecated") else emptyNode,
      extras,
    )

  /** Returns a bar showing the operation's method and path. */
  def endpointBar(op: Operation): HtmlElement =
    div(
      cls := "api-docs-request-bar is-static",
      methodBadge(op.method),
      code(cls := "api-docs-request-url", op.path),
    )

  def operationDescription(op: Operation): Option[HtmlElement] =
    op.description.map(d => div(cls := "api-docs-operation-description", Markdown(d)))

  /** Returns the documentation of the operation's parameters, request body, and responses. */
  def operationContent(spec: ApiSpec, op: Operation): HtmlElement =
    div(
      parametersSection(op.parameters.map(p => parameterBox(spec, p))),
      op.requestBody.map(rb => requestBodySection(spec, rb)),
      responsesSection(spec, op),
    )

  def section(title: String, content: Modifier[HtmlElement]*): HtmlElement =
    div(cls := "api-docs-section", h4(cls := "api-docs-section-title", title), content)

  /** Returns the section holding the given [[parameterBox]]es, or None if there are none. */
  def parametersSection(parameterBoxes: List[HtmlElement]): Option[HtmlElement] =
    Option.when(parameterBoxes.nonEmpty)(section("Parameters", div(cls := "api-docs-props", parameterBoxes)))

  /** Returns the documentation of a parameter, with `extras` at the end of its first line. */
  def parameterBox(spec: ApiSpec, p: Parameter, extras: Modifier[HtmlElement]*): HtmlElement =
    div(
      cls := s"api-docs-prop ${SchemaDocs.boxClass(0)}",
      div(
        cls := "api-docs-prop-head",
        span(cls := "api-docs-prop-toggle-spacer"),
        span(cls := "api-docs-prop-name", p.name),
        span(cls := "api-docs-prop-type", SchemaDocs.typeLabel(spec.root, p.schema)),
        span(cls := "api-docs-param-in", p.in),
        if (p.required) SchemaDocs.requiredBadge else emptyNode,
        extras,
      ),
      div(
        cls := "api-docs-prop-detail",
        p.description.orElse(p.schema.hcursor.get[String]("description").toOption).map(Markdown(_)),
      ),
    )

  private def requestBodySection(spec: ApiSpec, rb: RequestBody): HtmlElement = {
    val mediaTypeIndex = Var(0)
    section(
      "Request body",
      requestBodyMeta(rb, mediaTypeIndex.signal, mediaTypeIndex.writer),
      rb.description.map(Markdown(_)),
      child <-- mediaTypeIndex.signal.map { i =>
        rb.contents.lift(i).fold[Node](emptyNode) { mt =>
          div(
            mt.schema.map(SchemaDocs(spec.root, _)),
            mt.examples.map { case (name, ex) => collapsible(name, pre(cls := "api-docs-code", exampleText(ex))) },
          )
        }
      },
    )
  }

  /** Returns the line above a request body's documentation: whether the body is required, its media
    * type (a menu when there are several), and then `extras`.
    *
    * @param selected index of the chosen media type
    * @param onSelect receives the index of the media type that the user picks
    */
  def requestBodyMeta(
    rb: RequestBody,
    selected: Signal[Int],
    onSelect: Observer[Int],
    extras: Modifier[HtmlElement]*,
  ): HtmlElement =
    div(
      cls := "api-docs-section-meta",
      if (rb.required) SchemaDocs.requiredBadge else emptyNode,
      if (rb.contents.size > 1)
        select(
          cls := "api-docs-select api-docs-small-select",
          title := "Media type",
          rb.contents.zipWithIndex.map { case (mt, i) => option(value := i.toString, mt.contentType) },
          value <-- selected.map(_.toString),
          onChange.mapToValue.map(_.toIntOption.getOrElse(0)) --> onSelect,
        )
      else rb.contents.headOption.map(mt => contentType(mt.contentType)),
      extras,
    )

  /** Returns the operation's documented responses, one per status, picked with a row of status buttons. */
  def responsesSection(spec: ApiSpec, op: Operation): Option[HtmlElement] =
    Option.when(op.responses.nonEmpty) {
      val selected = Var(op.responses.indexWhere(_.status.startsWith("2")) max 0)
      section(
        "Responses",
        div(
          cls := "api-docs-status-tabs",
          op.responses.zipWithIndex.map { case (r, i) =>
            button(
              cls := s"api-docs-status-tab ${statusClass(r.status)}",
              cls("active") <-- selected.signal.map(_ == i),
              onClick --> (_ => selected.set(i)),
              r.status,
            )
          },
        ),
        child <-- selected.signal.map { i =>
          val r = op.responses(i)
          div(
            cls := "api-docs-response",
            r.description.map(Markdown(_)),
            r.contents.headOption.fold[Node](emptyNode) { m =>
              div(
                div(cls := "api-docs-section-meta", contentType(m.contentType)),
                m.schema.map(SchemaDocs(spec.root, _)),
                m.examples.headOption.map { case (_, ex) =>
                  collapsible("Example", pre(cls := "api-docs-code", ex.spaces2))
                },
              )
            },
          )
        },
      )
    }

  def contentType(name: String): HtmlElement = code(cls := "api-docs-content-type", name)

  /** Given an HTTP status, returns the CSS class that colors it. */
  def statusClass(status: String): String = status.headOption match {
    case Some('2') => "status-success"
    case Some('3') => "status-info"
    case Some('4') => "status-warning"
    case Some('5') => "status-danger"
    case _ => "status-info"
  }

  /** An example as display text: strings (such as YAML examples) as they are, other JSON indented. */
  private def exampleText(j: Json): String = j.asString.getOrElse(j.spaces2)

  /** A toggle labelled `label` that shows or hides `content`, which is built only when shown. */
  private def collapsible(label: String, content: => HtmlElement): HtmlElement = {
    val open = Var(false)
    div(
      cls := "api-docs-collapsible",
      button(
        cls := "api-docs-collapsible-toggle",
        child.text <-- open.signal.map(o => (if (o) "▾ " else "▸ ") + label),
        onClick --> (_ => open.update(!_)),
      ),
      child <-- open.signal.map(if (_) content else emptyNode),
    )
  }
}
