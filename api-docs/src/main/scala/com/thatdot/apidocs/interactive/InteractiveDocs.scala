package com.thatdot.apidocs.interactive

import scala.scalajs.js

import com.raquo.laminar.api.L._
import org.scalajs.dom

import com.thatdot.apidocs.readonly.ReadOnlyDocs._
import com.thatdot.apidocs.readonly.{
  ApiSpec,
  JsonSchemas,
  Markdown,
  MediaType,
  Operation,
  Parameter,
  SchemaDocs,
  SpecDownloadState,
}

/** Interactive documentation for an OpenAPI document: an overview tab listing the operations by
  * tag, and a tab per opened operation that describes it and lets the user send it.
  */
object InteractiveDocs {

  /** Returns the interactive docs page.
    *
    * @param openApiSpecUrl The URL from which the OpenAPI document is downloaded.
    * @param serverUrl The URL that API requests get sent to when the user clicks the send button.
    *        `None` means same-origin.
    * @param bearerTokenVariable An environment variable that these docs assume contains a bearer token. When an
    *        endpoint declares that it accepts bearer authorization, the `curl` command that gets displayed to the
    *        user adds an `Authorization: Bearer` header (RFC 6750) that reads the token from this variable.
    * @param tryItStorageKey The browser local storage key that remembers whether the user is in
    *        Learn mode or Try it mode.
    * @param deepLinksEnabled While this signal is true, this page's active tab and the hash of the browser's URL
    *        are kept in sync. Typically, this signal should track whether this page is visible.
    * @param onUnauthorized Called whenever the server responds with HTTP status 401.
    */
  def apply(
    openApiSpecUrl: String,
    serverUrl: Option[String],
    bearerTokenVariable: String,
    tryItStorageKey: String,
    deepLinksEnabled: Signal[Boolean],
    onUnauthorized: () => Unit,
  ): HtmlElement = {
    val download = SpecDownloadState.download(openApiSpecUrl)
    div(
      cls := "api-docs",
      download.updates --> {
        case SpecDownloadState.Failed(_, Some(401)) => onUnauthorized()
        case _ => ()
      },
      child <-- download.map {
        case SpecDownloadState.Loading => SpecDownloadState.loadingView
        case failed: SpecDownloadState.Failed => SpecDownloadState.failedView(failed)
        case SpecDownloadState.Loaded(spec) =>
          val tabs = new Tabs
          // Whether operation pages show the request-building controls ("Try it") or only documentation
          // ("Learn"). One setting for every tab, remembered in this browser.
          val trying = Var(readTryingPreference(tryItStorageKey))
          div(
            cls := "api-docs-layout",
            trying.signal.updates --> (writeTryingPreference(tryItStorageKey, _)),
            TabDeepLinks(spec, tabs, deepLinksEnabled),
            tabs.bar,
            div(
              cls := "api-docs-pages",
              tabs.overviewPage(overview(spec, onOpen = Some(Observer[Operation](tabs.openTab)))),
              children <-- tabs.openOperations.splitSeq(_.key) { tab =>
                val op = tab.now()
                val state = new RequestState(spec, op, serverUrl, bearerTokenVariable, onUnauthorized)
                tabs.operationPage(op, operationPage(spec, state, trying))
              },
            ),
          )
      },
    )
  }

  private def readTryingPreference(storageKey: String): Boolean =
    try dom.window.localStorage.getItem(storageKey) == "true"
    catch { case _: Throwable => false }

  private def writeTryingPreference(storageKey: String, on: Boolean): Unit =
    try dom.window.localStorage.setItem(storageKey, on.toString)
    catch { case _: Throwable => () }

  /** One operation's page, in one of two modes chosen with the Learn / Try it switch in its header.
    *
    * In Learn mode the page is documentation only: the endpoint, its parameters, its request body
    * schema (with the request examples), and its possible responses.
    *
    * In Try it mode the same page gains the controls for building a request in place: parameters
    * have inputs in their rows, and the request-body schema edits the body. The header shows the
    * resulting URL, a Send button (Ctrl/Cmd+Enter also sends), and buttons that open the body as
    * JSON, the equivalent curl command, or the raw response in a panel beneath the header. The
    * Response section shows the response that came back, each returned value beside the
    * documentation of the field it fills.
    *
    * The header sticks to the top of the page's scroll area, so all of it stays in reach.
    */
  private def operationPage(spec: ApiSpec, state: RequestState, trying: Var[Boolean]): HtmlElement = {
    val op = state.operation
    val openTool = Var(Option.empty[Tool])
    val toolHeights = Var(Map.empty[Tool, Double])
    div(
      cls := "api-docs-operation",
      onKeyDown.filter(e => (e.metaKey || e.ctrlKey) && e.key == "Enter" && trying.now()) --> (_ => state.send()),
      onKeyDown.filter(_.key == "Escape") --> (_ => openTool.set(None)),
      div(
        cls := "api-docs-op-head",
        titleRow(op, modeSwitch(trying)),
        child <-- trying.signal.map {
          case false => endpointBar(op)
          case true => requestBar(state, openTool)
        },
        child <-- trying.signal.combineWith(openTool.signal).map {
          case (true, Some(tool)) => toolPanel(state, tool, toolHeights)
          case _ => emptyNode
        },
      ),
      operationDescription(op),
      child <-- trying.signal.map {
        case false => operationContent(spec, op)
        case true =>
          div(
            parametersSection(op.parameters.map(p => parameterBox(spec, p, parameterInput(state, p)))),
            requestBodySection(state),
            child <-- state.result.signal.map(result => responseSection(spec, op, result)),
          )
      },
    )
  }

  /** A switch between Learn mode (off) and Try it mode (on), with each mode's name on its side.
    * Clicking a name switches to that mode.
    */
  private def modeSwitch(trying: Var[Boolean]): HtmlElement = {
    val id = s"api-docs-try-${scala.util.Random.alphanumeric.take(8).mkString}"
    div(
      cls := "api-docs-mode-switch",
      span(
        cls := "api-docs-mode-label",
        cls("active") <-- trying.signal.map(!_),
        title := "Read the documentation",
        "Learn",
        onClick --> (_ => trying.set(false)),
      ),
      input(
        cls := "api-docs-checkbox api-docs-switch",
        typ := "checkbox",
        role := "switch",
        idAttr := id,
        aria.label := "Try it",
        checked <-- trying.signal,
        onChange.mapToChecked --> trying,
      ),
      label(
        cls := "api-docs-mode-label",
        cls("active") <-- trying.signal,
        forId := id,
        title := "Build and send this request",
        "Try it",
      ),
    )
  }

  /** A view that Try it mode can open in a panel beneath the page header. */
  sealed abstract private class Tool(val label: String)
  private object Tool {
    case object BodyJson extends Tool("Body JSON")
    case object Curl extends Tool("curl")
    case object RawResponse extends Tool("Raw response")
  }

  /** The endpoint with its live URL, the buttons that open each [[Tool]], and the Send button. */
  private def requestBar(state: RequestState, openTool: Var[Option[Tool]]): HtmlElement = {
    val tools =
      (if (state.mediaTypes.exists(_.contentType.contains("json"))) List(Tool.BodyJson) else Nil) ++
      List(Tool.Curl, Tool.RawResponse)
    val hasResponse = state.result.signal.map(_.exists(_.isInstanceOf[RequestResult.Received]))
    div(
      cls := "api-docs-request-bar",
      methodBadge(state.operation.method),
      code(cls := "api-docs-request-url", child.text <-- state.paramValues.signal.map(state.url)),
      div(
        cls := "api-docs-tool-buttons",
        tools.map { tool =>
          button(
            cls := "api-docs-tool-button",
            cls("active") <-- openTool.signal.map(_.contains(tool)),
            if (tool == Tool.RawResponse) disabled <-- hasResponse.map(!_) else emptyMod,
            tool.label,
            onClick --> (_ => openTool.update(cur => if (cur.contains(tool)) None else Some(tool))),
          )
        },
      ),
      button(
        cls := "api-docs-button api-docs-button-primary api-docs-send",
        title := "Send this request (Ctrl/Cmd+Enter)",
        disabled <-- state.sending.signal,
        child.text <-- state.sending.signal.map(if (_) "Sending…" else "Send"),
        onClick --> (_ => state.send()),
      ),
    )
  }

  /** The panel beneath the page header that shows `tool`. Escape closes it. The panel fits its
    * content until the user drags its bottom edge.
    *
    * @param toolHeights the height in px of each tool's panel that the user has resized, updated
    *                    when the user drags the panel's bottom edge
    */
  private def toolPanel(state: RequestState, tool: Tool, toolHeights: Var[Map[Tool, Double]]): HtmlElement = {
    val content: List[HtmlElement] = tool match {
      case Tool.BodyJson =>
        List(jsonEditor(state))
      case Tool.Curl =>
        val tokenNote = div(
          cls := "api-docs-tool-note",
          "Set ",
          code(state.bearerTokenVariable),
          " to an access token before running this command.",
        )
        (if (state.operation.acceptsBearerToken) List(tokenNote) else Nil) :+ copyableCode(state.curl)
      case Tool.RawResponse =>
        List(
          copyableCode(state.result.signal.map {
            case Some(r: RequestResult.Received) => io.circe.parser.parse(r.body).toOption.fold(r.body)(_.spaces2)
            case _ => ""
          }),
        )
    }
    div(
      cls := "api-docs-tool-panel",
      height <-- toolHeights.signal.map(_.get(tool).fold("auto")(h => s"${h}px")),
      content,
      bottomResizeHandle(h => toolHeights.update(_.updated(tool, h))),
    )
  }

  /** Returns the input for parameter `p`. A cookie parameter's input says that its value only goes
    * into the curl command, because a page cannot choose the cookies that the browser sends.
    */
  private def parameterInput(state: RequestState, p: Parameter): HtmlElement = {
    val key = (p.in, p.name)
    val res = JsonSchemas.resolve(state.spec.root, p.schema)
    val enumValues = JsonSchemas.enumValues(res).map(SchemaDocs.compact)
    val choices =
      if (enumValues.nonEmpty) Some(enumValues)
      else if (JsonSchemas.typeOf(res).contains("boolean")) Some(List("true", "false"))
      else None
    val current = state.paramValues.signal.map(_.getOrElse(key, ""))
    val update = Observer[String](v => state.paramValues.update(_ + (key -> v)))
    val isCookie = p.in == "cookie"
    val cookieTitle =
      if (isCookie)
        title := "Your browser sends its own cookies with the request; this value is only used in the curl command."
      else emptyMod

    choices match {
      case Some(values) =>
        select(
          cls := "api-docs-select api-docs-prop-input",
          cookieTitle,
          option(value := "", if (p.required) "Choose…" else "(not set)"),
          values.map(v => option(value := v, v)),
          value <-- current,
          onChange.mapToValue --> update,
        )
      case None =>
        input(
          cls := "api-docs-input api-docs-prop-input",
          typ := "text",
          spellCheck := false,
          cookieTitle,
          placeholder := {
            val base = p.example.map(SchemaDocs.compact).orElse(JsonSchemas.typeOf(res)).getOrElse("")
            if (isCookie) s"$base (curl only)".trim else base
          },
          controlled(value <-- current, onInput.mapToValue --> update),
        )
    }
  }

  private def requestBodySection(state: RequestState): Option[HtmlElement] =
    state.operation.requestBody.map { rb =>
      section(
        "Request body",
        requestBodyMeta(rb, state.mediaTypeIndex.signal, Observer[Int](state.selectMediaType), resetMenu(state)),
        rb.description.map(Markdown(_)),
        child <-- state.mediaType.map {
          case Some(MediaType(ct, Some(schema), _)) if ct.contains("json") => BodyEditor(schema, state)
          case Some(MediaType(_, schema, _)) =>
            // Not JSON (plain text or YAML), so the body is edited as text.
            div(
              schema.map(SchemaDocs(state.spec.root, _)),
              textArea(
                cls := "api-docs-input api-docs-body-text",
                spellCheck := false,
                rows <-- state.bodyText.signal.map(t => math.min(20, math.max(3, t.count(_ == '\n') + 2))),
                controlled(value <-- state.bodyText.signal, onInput.mapToValue --> state.bodyText),
              ),
            )
          case None => emptyNode
        },
      )
    }

  /** A menu that replaces the whole body with one of the media type's examples or with only its
    * required fields.
    */
  private def resetMenu(state: RequestState): HtmlElement =
    select(
      cls := "api-docs-select api-docs-small-select",
      title := "Replace the body",
      children <-- state.mediaType.map { mt =>
        option(value := "", "Start over from…") ::
        mt.toList.flatMap(_.examples).zipWithIndex.map { case ((name, _), i) => option(value := i.toString, name) } ++
        mt.filter(m => m.contentType.contains("json") && m.schema.isDefined)
          .map(_ => option(value := "skeleton", "Required fields only"))
          .toList
      },
      value := "",
      inContext { el =>
        onChange.mapToValue --> { v =>
          if (v == "skeleton") state.resetToSkeleton() else v.toIntOption.foreach(state.loadExample)
          el.ref.value = ""
        }
      },
    )

  /** A handle for the bottom edge of its parent element. Dragging the handle calls `setHeight` with
    * the parent's new height in px.
    */
  private def bottomResizeHandle(setHeight: Double => Unit): HtmlElement = {
    var start: Option[(Double, Double)] = None
    div(
      cls := "api-docs-resize-handle",
      title := "Drag to resize",
      inContext { handle =>
        onMouseDown.filter(_.button == 0) --> { e =>
          start = Option(handle.ref.parentElement).map(panel => (e.pageY, panel.getBoundingClientRect().height))
          e.preventDefault()
        }
      },
      // The pointer can leave the thin handle during a drag, so the drag is tracked on the document.
      documentEvents(_.onMouseMove) --> { e =>
        start.foreach { case (startY, startHeight) =>
          setHeight((startHeight + e.pageY - startY).max(0))
          e.preventDefault()
        }
      },
      documentEvents(_.onMouseUp) --> { _ => start = None },
    )
  }

  /** The JSON body as editable text, for edits the form cannot make. */
  private def jsonEditor(state: RequestState): HtmlElement = {
    val parseError: Signal[Option[String]] = state.bodyText.signal.map { text =>
      if (text.trim.isEmpty) None else io.circe.parser.parse(text).left.toOption.map(_.message)
    }
    div(
      cls := "api-docs-json-editor",
      textArea(
        cls := "api-docs-input api-docs-body-text",
        spellCheck := false,
        cls("is-invalid") <-- parseError.map(_.isDefined),
        controlled(value <-- state.bodyText.signal, onInput.mapToValue --> state.bodyText),
      ),
      child <-- parseError.map(_.fold[Node](emptyNode)(msg => div(cls := "api-docs-invalid", s"Invalid JSON: $msg"))),
    )
  }

  /** A code block showing `text`, with a button that copies it. After a click, the button says
    * "Copied" or "Copy failed" for a moment, and then "Copy" again.
    */
  private def copyableCode(text: Signal[String]): HtmlElement = {
    import org.scalajs.macrotaskexecutor.MacrotaskExecutor.Implicits._
    val label = Var("Copy")
    var revert: Option[js.timers.SetTimeoutHandle] = None
    def flash(message: String): Unit = {
      label.set(message)
      revert.foreach(js.timers.clearTimeout)
      revert = Some(js.timers.setTimeout(1500)(label.set("Copy")))
    }
    div(
      cls := "api-docs-copyable",
      pre(cls := "api-docs-code", child.text <-- text),
      button(
        cls := "api-docs-button api-docs-copy",
        cls("is-copied") <-- label.signal.map(_ == "Copied"),
        child.text <-- label.signal,
        onClick(_.sample(text)) --> { t =>
          // The clipboard is missing outside secure contexts (HTTPS or localhost).
          val clipboard = dom.window.navigator.asInstanceOf[js.Dynamic].clipboard
          if (js.isUndefined(clipboard)) flash("Copy failed")
          else
            dom.window.navigator.clipboard.writeText(t).toFuture.onComplete { r =>
              flash(if (r.isSuccess) "Copied" else "Copy failed")
            }
        },
      ),
    )
  }

  /** Try it mode's Response section: the response to the last request sent (or why there is none),
    * shown beside the documentation of its status. The section scrolls itself into view whenever
    * it is built with a result.
    */
  private def responseSection(spec: ApiSpec, op: Operation, result: Option[RequestResult]): HtmlElement =
    div(
      cls := "api-docs-section api-docs-response-section",
      h4(cls := "api-docs-section-title", "Response"),
      if (result.isDefined)
        onMountCallback { ctx =>
          ctx.thisNode.ref
            .asInstanceOf[js.Dynamic]
            .scrollIntoView(js.Dynamic.literal(behavior = "smooth", block = "start"))
          ()
        }
      else emptyMod,
      result match {
        case None => div(cls := "api-docs-schema-note", "Send the request to see its response here.")
        case Some(RequestResult.NotSent(reason)) =>
          div(cls := "api-docs-alert api-docs-alert-warning api-docs-alert-compact", reason)
        case Some(RequestResult.Failed(reason)) =>
          div(cls := "api-docs-alert api-docs-alert-danger api-docs-alert-compact", reason)
        case Some(rec: RequestResult.Received) => receivedView(spec, op, rec)
      },
    )

  /** A received response: its status, timing, and the documentation of its status (the exact
    * status, else the range covering it, else `default`), then its body laid out by the documented
    * schema (each value beside the documentation of its field) when the body is JSON, or else the
    * raw body.
    */
  private def receivedView(spec: ApiSpec, op: Operation, rec: RequestResult.Received): HtmlElement = {
    val status = rec.status.toString
    val documented = op.responses
      .find(_.status == status)
      .orElse(op.responses.find(_.status.equalsIgnoreCase(s"${rec.status / 100}XX")))
      .orElse(op.responses.find(_.status == "default"))
    val mediaType = documented.flatMap { r =>
      r.contents.find(m => rec.contentType.startsWith(m.contentType)).orElse(r.contents.headOption)
    }
    val json = io.circe.parser.parse(rec.body).toOption
    div(
      cls := "api-docs-received",
      div(
        cls := "api-docs-section-meta",
        span(cls := s"api-docs-status-tab active ${statusClass(status)}", s"$status ${rec.statusText}".trim),
        span(cls := "api-docs-timing", f"${rec.millis}%.0f ms"),
        if (rec.contentType.nonEmpty) contentType(rec.contentType) else emptyNode,
      ),
      documented match {
        case Some(r) => r.description.map(d => div(cls := "api-docs-response-description", Markdown(d)))
        case None => Some(div(cls := "api-docs-schema-note", "This status is not documented for this endpoint."))
      },
      (json, mediaType.flatMap(_.schema)) match {
        case (Some(j), Some(schema)) => ValueView(spec.root, schema, j)
        case _ if rec.body.isEmpty => div(cls := "api-docs-schema-note", "(empty body)")
        case _ => pre(cls := "api-docs-code api-docs-result-body", json.fold(rec.body)(_.spaces2))
      },
    )
  }

}
