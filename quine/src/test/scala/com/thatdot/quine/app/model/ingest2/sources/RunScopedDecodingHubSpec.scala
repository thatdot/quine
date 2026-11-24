package com.thatdot.quine.app.model.ingest2.sources

import java.nio.ByteBuffer

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Flow, Framing, Keep, Sink, Source}
import org.apache.pekko.stream.{KillSwitches, Materializer, UniqueKillSwitch}
import org.apache.pekko.util.ByteString

import com.codahale.metrics.MetricRegistry
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import com.thatdot.data.DataFoldableFrom
import com.thatdot.quine.app.model.ingest2.codec.JsonDecoder
import com.thatdot.quine.app.routes.IngestMetered
import com.thatdot.quine.graph.defaultNamespaceId
import com.thatdot.quine.graph.metrics.HostQuineMetrics

class RunScopedDecodingHubSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("RunScopedDecodingHubSpec")
  implicit private val mat: Materializer = Materializer.matFromSystem(system)

  override def afterAll(): Unit = Await.result(system.terminate(), 10.seconds): Unit

  private def framed(payload: String): ByteString = {
    val bytes = ByteString(payload)
    ByteString(ByteBuffer.allocate(4).putInt(bytes.length).array()) ++ bytes
  }

  /** One run of the ingest's stream: stoppable, collecting the first `n` frames it receives. */
  private def run(hub: RunScopedDecodingHub[ByteString], n: Int): (UniqueKillSwitch, Future[Seq[ByteString]]) =
    hub.source.viaMat(KillSwitches.single)(Keep.right).take(n.toLong).toMat(Sink.seq)(Keep.both).run()

  /** An open producer connection; the future completes when the hub ends it. */
  private def connect(hub: RunScopedDecodingHub[ByteString]): Future[Done] =
    Source.maybe[ByteString].watchTermination()(Keep.right).to(hub.decodingFlow.to(hub.sink)).run()

  describe("RunScopedDecodingHub") {
    it("starts nothing until the ingest's stream runs, so a connection before then is refused") {
      val meter = IngestMetered.unregisteredIngestMeter(
        defaultNamespaceId,
        "rs-in",
        HostQuineMetrics(enableDebugMetrics = false, new MetricRegistry(), omitDefaultNamespace = false),
      )
      val hub = ReactiveStreamSource(JsonDecoder, meter).decodingHub // discarded, as on a failed create
      Await.ready(connect(hub), 5.seconds).isCompleted shouldBe true
    }

    it("de-frames each connection and merges them into the running stream") {
      val hub = ReactiveStreamSource.hub("rs-in")
      val (_, received) = run(hub, 3)
      Source(List(framed("a1"), framed("a2"))).runWith(hub.decodingFlow.to(hub.sink))
      // One frame split across two chunks, as a connection might deliver it.
      val b = framed("b1")
      Source(List(b.take(3), b.drop(3))).runWith(hub.decodingFlow.to(hub.sink))
      Await.result(received, 5.seconds).map(_.utf8String).sorted shouldBe Seq("a1", "a2", "b1")
    }

    it("closes a connection whose frame announces more than the payload limit, without failing the run") {
      val hub = new RunScopedDecodingHub(
        ReactiveStreamSource.deframingFlow("rs-in", maxPayloadBytes = 4),
        DataFoldableFrom.byteStringDataFoldable,
      )
      val (_, received) = run(hub, 1)
      val oversized =
        Source(List(framed("toolong"))).via(hub.decodingFlow).watchTermination()(Keep.right).to(hub.sink).run()
      // Ends rather than failing into the hub, so the producer's WebSocket closes cleanly.
      Await.result(oversized, 5.seconds) shouldBe Done
      Source.single(framed("ok")).runWith(hub.decodingFlow.to(hub.sink))
      Await.result(received, 5.seconds).map(_.utf8String) shouldBe Seq("ok")
    }

    it("ends its connections when the run ends, and refuses new ones afterwards") {
      val hub = ReactiveStreamSource.hub("rs-in")
      val (stop, _) = run(hub, Int.MaxValue)
      val open = connect(hub)
      stop.shutdown()
      Await.ready(open, 5.seconds).isCompleted shouldBe true
      Await.ready(connect(hub), 5.seconds).isCompleted shouldBe true
    }

    it("serves a restarted run: connections after the restart reach the new run") {
      val hub = ReactiveStreamSource.hub("rs-in")
      val (firstStop, _) = run(hub, Int.MaxValue)
      val beforeRestart = connect(hub)
      firstStop.shutdown()
      Await.ready(beforeRestart, 5.seconds).isCompleted shouldBe true

      val (_, received) = run(hub, 1)
      Source.single(framed("after")).runWith(hub.decodingFlow.to(hub.sink))
      Await.result(received, 5.seconds).map(_.utf8String) shouldBe Seq("after")
    }

    it("restarts a WebSocket file upload's stream, which a single-subscriber hub could not") {
      // Decodes newline-delimited lines, like a line-based file upload.
      val lines = new RunScopedDecodingHub[String](
        Flow[ByteString].via(Framing.delimiter(ByteString("\n"), 1024)).map(_.utf8String),
        DataFoldableFrom.stringDataFoldable,
      )
      val firstStop =
        lines.source.viaMat(KillSwitches.single)(Keep.right).toMat(Sink.ignore)(Keep.left).run()
      firstStop.shutdown()

      val received = lines.source.take(2).runWith(Sink.seq)
      Source.single(ByteString("one\ntwo\n")).runWith(lines.decodingFlow.to(lines.sink))
      Await.result(received, 5.seconds) shouldBe Seq("one", "two")
    }
  }
}
