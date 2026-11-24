package com.thatdot.quine.app.v2api.endpoints

import scala.concurrent.{ExecutionContext, Future}

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.{Flow, Source}
import org.apache.pekko.util.ByteString

import sttp.capabilities.WebSockets
import sttp.capabilities.pekko.PekkoStreams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.{Endpoint, path, webSocketBodyRaw}
import sttp.ws.WebSocketFrame

import com.thatdot.api.v2.ErrorResponse.{NotFound, ServerError}
import com.thatdot.api.v2.ErrorResponseHelpers.{notFoundError, serverError}
import com.thatdot.api.v2.{ResourceName, V2EndpointDefinitions}
import com.thatdot.common.logging.Log.{LogConfig, Safe, SafeLoggableInterpolator}
import com.thatdot.quine.app.v2api.definitions.{CommonParameters, GraphScopedEndpoints, QuineApiMethods}
import com.thatdot.quine.graph.NamespaceId

/** V2 Tapir WebSocket endpoint for the ''ingest'' side of a reactive stream.
  *
  * A reactive-stream ingest is a server: reactive-stream ''outputs'' running on other thatDot
  * products connect to this endpoint and push their standing-query results in. Each producing host
  * opens its own connection; the connections are merged into the single ingest via its `MergeHub`.
  *
  * The producer streams 4-byte big-endian length-prefixed binary frames — exactly what the
  * reactive-stream output emits. Each connection gets its own sink from
  * [[QuineApiMethods.reactiveStreamIngestSink]], which de-frames per-connection and delivers to the
  * ingest wherever it runs; nothing is sent back to the producer. When the ingest stops, the
  * connection is closed, so the producer reconnects and finds the ingest again.
  */
trait V2ReactiveStreamIngestEndpoints extends V2EndpointDefinitions with CommonParameters with GraphScopedEndpoints {
  val appMethods: QuineApiMethods
  implicit protected def logConfig: LogConfig

  private val reactiveStreamIngestBase: Endpoint[Unit, NamespaceId, Either[ServerError, NotFound], Unit, Any] =
    graphScopedEndpoint("ingests")
      .tag("Ingest Streams")
      .errorOut(serverError())
      .errorOutEither(notFoundError("Ingest not found or not a reactive-stream ingest."))

  val reactiveStreamIngest: Endpoint[
    Unit,
    (NamespaceId, ResourceName),
    Either[ServerError, NotFound],
    PekkoStreams.Pipe[WebSocketFrame, WebSocketFrame],
    WebSockets with PekkoStreams,
  ] = reactiveStreamIngestBase
    .name("reactive-stream-ingest")
    .summary("Reactive Stream Ingest")
    .description(
      "WebSocket that receives data pushed by reactive-stream outputs on other thatDot products. " +
      "Producers connect here and stream length-prefixed binary result frames into this ingest. " +
      "For a cluster ingest, producers may connect to any member.",
    )
    .in(path[ResourceName]("ingestName").description("Unique name for an Ingest Stream."))
    .in("reactive-stream")
    .get
    .out(webSocketBodyRaw(PekkoStreams).autoPongOnPing(true))

  protected[endpoints] val reactiveStreamIngestLogic: ((NamespaceId, ResourceName)) => Future[
    Either[Either[ServerError, NotFound], PekkoStreams.Pipe[WebSocketFrame, WebSocketFrame]],
  ] = { case (namespaceId, ingestName) =>
    appMethods
      .reactiveStreamIngestSink(ingestName.value, namespaceId)
      .map {
        case None =>
          Left(
            Right(
              NotFound(
                s"No running reactive-stream ingest named '${ingestName.value}'.",
              ),
            ),
          )
        case Some(intoIngest) =>
          // Coupled, so the ingest ending its side (it stopped, or moved) closes the WebSocket too, and
          // so does ending the inbound side here.
          val connection: Flow[WebSocketFrame, WebSocketFrame, NotUsed] =
            Flow.fromSinkAndSourceCoupled(
              Flow[WebSocketFrame]
                // A reactive-stream output only sends binary frames, so a text frame means the producer
                // is something else: close the connection rather than silently discard its data.
                .takeWhile {
                  case _: WebSocketFrame.Text =>
                    logger.warn(
                      safe"Reactive-stream ingest ${Safe(ingestName.value)} closed a producer's connection: " +
                      safe"it sent a text frame, but only binary frames are accepted",
                    )
                    false
                  case _ => true
                }
                .collect { case WebSocketFrame.Binary(payload, _, _) => ByteString(payload) }
                .to(intoIngest),
              Source.maybe[WebSocketFrame],
            )
          Right(connection)
      }(ExecutionContext.parasitic)
      .recover { case e =>
        Left(Left(ServerError(s"Could not reach reactive-stream ingest '${ingestName.value}': ${e.getMessage}")))
      }(ExecutionContext.parasitic)
  }

  val reactiveStreamIngestEndpoints: List[ServerEndpoint[PekkoStreams with WebSockets, Future]] = List(
    reactiveStreamIngest.serverLogic(reactiveStreamIngestLogic),
  )
}
