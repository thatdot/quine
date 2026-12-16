package com.thatdot.apidocs.readonly

import scala.scalajs.js
import scala.scalajs.js.|

import com.raquo.laminar.api.L._
import org.scalajs.dom

/** The progress of downloading an OpenAPI document. */
sealed abstract class SpecDownloadState

object SpecDownloadState {
  case object Loading extends SpecDownloadState
  final case class Loaded(spec: ApiSpec) extends SpecDownloadState

  /** @param httpStatus the status of the response, if the server sent an unsuccessful one */
  final case class Failed(reason: String, httpStatus: Option[Int]) extends SpecDownloadState

  private val openApiUrlPlaceholder = "{{openapi_url}}"

  final private case class UnsuccessfulResponse(httpStatus: Int) extends Exception(s"HTTP $httpStatus")

  /** Starts downloading the OpenAPI document at `openApiSpecUrl`, and returns the download's progress.
    * Occurrences of `{{openapi_url}}` in the document are replaced by `openApiSpecUrl` up to the first `?`.
    */
  def download(openApiSpecUrl: String): Signal[SpecDownloadState] = {
    val state = Var[SpecDownloadState](Loading)
    dom
      .fetch(openApiSpecUrl)
      .`then`[String]({ (response: dom.Response) =>
        if (!response.ok) js.Promise.reject(UnsuccessfulResponse(response.status))
        else response.text()
      }: js.Function1[dom.Response, String | js.Thenable[String]])
      .`then`[ApiSpec]({ (responseText: String) =>
        ApiSpec.parse(responseText.replace(openApiUrlPlaceholder, openApiSpecUrl.takeWhile(_ != '?'))).get
      }: js.Function1[String, ApiSpec | js.Thenable[ApiSpec]])
      .`then`[Unit](
        { (spec: ApiSpec) => state.set(Loaded(spec)) }: js.Function1[ApiSpec, Unit | js.Thenable[Unit]],
        {
          case err @ UnsuccessfulResponse(status) => state.set(Failed(err.getMessage, Some(status)))
          case err: Throwable => state.set(Failed(err.getMessage, None))
          case other => state.set(Failed(String.valueOf(other), None))
        }: js.Function1[Any, Unit | js.Thenable[Unit]],
      )
    state.signal
  }

  /** Returns what a docs page shows while its document is loading. */
  def loadingView: HtmlElement =
    div(
      cls := "api-docs-status",
      div(cls := "api-docs-spinner", role := "status"),
      p(cls := "api-docs-status-text", "Loading API specification..."),
    )

  /** Returns what a docs page shows when its document could not be loaded. */
  def failedView(failed: Failed): HtmlElement =
    div(cls := "api-docs-status", div(cls := "api-docs-alert api-docs-alert-danger", failed.reason))
}
