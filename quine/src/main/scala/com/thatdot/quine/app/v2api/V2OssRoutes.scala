package com.thatdot.quine.app.v2api

import scala.concurrent.Future

import sttp.apispec.Tag
import sttp.apispec.openapi.Info
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.{EndpointInput, header}

import com.thatdot.common.logging.Log.LogConfig
import com.thatdot.quine.app.v2api.definitions._
import com.thatdot.quine.graph.NamespaceId
import com.thatdot.quine.routes.exts.NamespaceParameter

/** Gathering of Quine OSS tapir-defined routes.
  */
class V2OssRoutes(val appMethods: OssApiMethods, override val openApiServerUrl: String = "/")(implicit
  protected val logConfig: LogConfig,
) extends TapirRoutes
    with V2OssEndpointProvider {

  override val apiEndpoints: List[ServerEndpoint[TapirRoutes.Requirements, Future]] =
    standingQueryTapWebSocketEndpoints ++
    backgroundQueryTapWebSocketEndpoints ++
    reactiveStreamIngestEndpoints ++
    lspWebSocketEndpoints ++
    V2ApiInfo.endpointSequences(this)

  def memberIdxParameter: EndpointInput[Option[Int]] =
    header[Option[Int]]("Quine-Member-Idx").schema(_.hidden(true))
  def namespaceParameter: EndpointInput[Option[NamespaceParameter]] =
    CommonParameters.hiddenValidatingNamespaceQuery

  def graphPrefix: EndpointInput[NamespaceId] = CommonParameters.defaultGraphPrefix

  val apiInfo: Info = V2ApiInfo.info

  val globalTags: List[Tag] = V2ApiInfo.globalTags
}
