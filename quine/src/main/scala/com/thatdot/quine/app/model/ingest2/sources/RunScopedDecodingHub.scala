package com.thatdot.quine.app.model.ingest2.sources

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.ExecutionContext

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.{Flow, MergeHub, Sink, Source}
import org.apache.pekko.util.ByteString

import com.thatdot.data.DataFoldableFrom

/** The hub of an ingest fed by connections pushed to a served endpoint (reactive stream, WebSocket
  * file upload), bound to whichever run of the ingest's stream is current.
  *
  * The hub belongs to the stream rather than existing beside it: each run of [[source]] starts its
  * own `MergeHub` and publishes that hub's sink as current, and when that run ends the `MergeHub` ends
  * with it, cancelling every connection pushing into it. So the hub lives exactly as long as a run:
  * building the ingest and discarding it (because the rest of the ingest failed validation) starts
  * nothing, ending the ingest leaves nothing running, and a restart (the ingest may be wrapped in
  * `RestartSource`) starts a fresh hub for the new run while closing the old run's connections.
  *
  * [[sink]] looks up the current run each time it is materialized, i.e. once per connection, and
  * refuses the connection (cancels at once) when no run is current: before the first run starts,
  * between a failed run and its restart, and after the ingest has ended.
  *
  * @param decoding         per-connection flow from the connection's bytes to elements; it runs on
  *                         the connection's side of the hub, so stateful decoding is never shared
  * @param dataFoldableFrom how the ingest folds an element
  */
final class RunScopedDecodingHub[E](
  decoding: Flow[ByteString, E, NotUsed],
  override val dataFoldableFrom: DataFoldableFrom[E],
) extends DecodingHub {
  override type Element = E

  private val current = new AtomicReference[Option[Sink[E, NotUsed]]](None)

  override val source: Source[E, NotUsed] =
    MergeHub
      .source[E](perProducerBufferSize = 16)
      .watchTermination() { (hubSink, done) =>
        val thisRun = Some(hubSink)
        current.set(thisRun)
        // Only clear our own entry: a later run may already have replaced it.
        done.onComplete(_ => current.compareAndSet(thisRun, None))(ExecutionContext.parasitic)
        NotUsed
      }

  override def sink: Sink[E, NotUsed] =
    Sink
      .fromMaterializer((_, _) => current.get.getOrElse(Sink.cancelled[E]))
      .mapMaterializedValue(_ => NotUsed)

  override def decodingFlow: Flow[ByteString, E, NotUsed] = decoding
}
