package com.thatdot.quine.app.model.ingest2.sources

import java.nio.ByteOrder

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Framing.FramingException
import org.apache.pekko.stream.scaladsl.{Flow, Framing, Source}
import org.apache.pekko.util.ByteString

import com.thatdot.common.logging.Log.{LazySafeLogging, Safe, SafeLoggableInterpolator}
import com.thatdot.data.DataFoldableFrom
import com.thatdot.outputs2.destination.ReactiveStream
import com.thatdot.quine.app.model.ingest2.codec.FrameDecoder
import com.thatdot.quine.app.model.ingest2.source.{DecodedSource, FramedSource}
import com.thatdot.quine.app.routes.IngestMeter

/** Ingest side of a reactive stream, inverted onto a served endpoint.
  *
  * A reactive-stream ingest is a ''server'': it hosts a WebSocket endpoint that reactive-stream
  * ''outputs'' (running on other thatDot products) connect to and push results into. Each producing
  * host opens its own connection; each connection is de-framed on its own ([[deframingFlow]]) and
  * pushed into the [[RunScopedDecodingHub]] of the ingest's running stream.
  *
  * The hub is stashed on the running ingest's control state so the endpoint handler can find it by
  * ingest name; see `IngestStreamState` and the reactive-stream ingest WebSocket endpoint. This class
  * is a thin wrapper over `inner` (a `FramedSource.toDecoded`) whose responsibilities are to carry
  * that hub and be matchable by type.
  */
class ReactiveStreamSource(
  val decodingHub: RunScopedDecodingHub[ByteString],
  val inner: DecodedSource,
) extends DecodedSource(inner.meter) {

  override type Decoded = inner.Decoded
  override type Frame = inner.Frame

  override val foldableFrame = inner.foldableFrame
  override val foldable = inner.foldable

  override def content(input: Frame): Array[Byte] = inner.content(input)

  override def stream = inner.stream

  override def ack = inner.ack

  override def onTermination(): Unit = inner.onTermination()
}

object ReactiveStreamSource extends LazySafeLogging {

  /** A reactive-stream ingest decoding each pushed frame with `decoder`. Nothing runs until the
    * ingest's stream does, so building one and discarding it (say, because the rest of the ingest
    * failed validation) leaves nothing behind.
    */
  def apply[A](decoder: FrameDecoder[A], meter: IngestMeter): ReactiveStreamSource = {
    val decodingHub = hub(meter.name)
    // Meter the de-framed bytes, then decode with FrameDecoder so that a frame which fails to
    // decode is surfaced through the normal `() => Try[Decoded]` path (and thus the DLQ).
    val framed = FramedSource[ByteString](
      withKillSwitches(decodingHub.source.via(metered[ByteString](meter, _.size))),
      meter,
      (bs: ByteString) => bs.toArray,
      DataFoldableFrom.byteStringDataFoldable,
    )
    new ReactiveStreamSource(decodingHub, framed.toDecoded(decoder))
  }

  /** A hub whose connections each carry a reactive-stream output's length-prefixed frames, for the
    * ingest named `ingestName`.
    */
  def hub(ingestName: String): RunScopedDecodingHub[ByteString] =
    new RunScopedDecodingHub(deframingFlow(ingestName), DataFoldableFrom.byteStringDataFoldable)

  /** Per-connection inbound flow the endpoint applies before pushing into the hub: reassemble the
    * 4-byte big-endian length-prefixed frames a reactive-stream output emits, and strip the prefix.
    *
    * A frame that cannot be de-framed (its prefix announces more than `maxPayloadBytes`, or the bytes
    * are not this framing at all) ends the connection with a warning naming the ingest. The output
    * never sends an oversized result, so this means a producer that does not match the output.
    */
  def deframingFlow(
    ingestName: String,
    maxPayloadBytes: Int = ReactiveStream.MaxPayloadBytes,
  ): Flow[ByteString, ByteString, NotUsed] =
    Framing
      .lengthField(
        fieldLength = 4,
        fieldOffset = 0,
        maximumFrameLength = maxPayloadBytes + 4, // Pekko counts the prefix in the frame
        byteOrder = ByteOrder.BIG_ENDIAN,
      )
      .map(_.drop(4))
      .recoverWithRetries(
        1,
        { case e: FramingException =>
          logger.warn(
            safe"Reactive-stream ingest ${Safe(ingestName)} closed a producer's connection: " +
            safe"${Safe(e.getMessage)}",
          )
          Source.empty[ByteString]
        },
      )
}
