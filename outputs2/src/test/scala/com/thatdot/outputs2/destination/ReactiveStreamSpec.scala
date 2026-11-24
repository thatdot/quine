package com.thatdot.outputs2.destination

import java.nio.ByteOrder
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.jdk.CollectionConverters._

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.ws.{BinaryMessage, Message}
import org.apache.pekko.http.scaladsl.server.Directives._
import org.apache.pekko.stream.scaladsl.{Flow, Framing, Keep, Sink, Source}
import org.apache.pekko.util.ByteString
import org.apache.pekko.{Done, NotUsed}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.common.logging.Log.LogConfig
import com.thatdot.quine.graph.defaultNamespaceId

class ReactiveStreamSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll with Eventually {

  implicit val system: ActorSystem = ActorSystem("ReactiveStreamSpec")
  implicit val logConfig: LogConfig = LogConfig.permissive

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds): Unit
    super.afterAll()
  }

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(timeout = 10.seconds, interval = 50.millis)

  /** A connection state that is connected now. */
  private def connectedState(): ReactiveStream.ConnectionState = {
    val state = new ReactiveStream.ConnectionState(System.nanoTime())
    state.connected(state.nextAttempt())
    state
  }

  /** A connection state that has been disconnected, without ever connecting, for an hour. */
  private def longDisconnectedState(): ReactiveStream.ConnectionState =
    new ReactiveStream.ConnectionState(System.nanoTime() - 1.hour.toNanos)

  /** A WebSocket route collecting the length-prefixed frames it receives into `received`. */
  private def intoReceived(received: ConcurrentLinkedQueue[ByteString]): Flow[Message, Message, NotUsed] =
    Flow.fromSinkAndSource(
      Flow[Message]
        .collect { case b: BinaryMessage => b }
        .mapAsync(1)(_.toStrict(5.seconds).map(_.data)(system.dispatcher))
        .via(Framing.lengthField(4, 0, 1024 * 1024, ByteOrder.BIG_ENDIAN).map(_.drop(4)))
        .to(Sink.foreach(frame => received.add(frame): Unit)),
      Source.maybe[Message],
    )

  /** A finite upstream whose completion says whether the stage let it run dry. */
  private def upstream(n: Int): (Source[Int, NotUsed], Future[Done]) = {
    val (done, source) = Source(1 to n).watchTermination()(Keep.right).preMaterialize()
    (source, done)
  }

  test("before the first connection the output is in an outage that began when it started") {
    val state = new ReactiveStream.ConnectionState(startedNanos = 0L)
    state.outageLongerThan(1.second, nowNanos = 500.millis.toNanos) shouldBe false
    state.outageLongerThan(1.second, nowNanos = 2.seconds.toNanos) shouldBe true
  }

  test("an outage starts when the connected attempt disconnects, not when a replaced one does") {
    val state = new ReactiveStream.ConnectionState(startedNanos = 0L)
    val first = state.nextAttempt()
    state.connected(first)
    state.outageLongerThan(1.second, nowNanos = 10.seconds.toNanos) shouldBe false

    val second = state.nextAttempt()
    state.connected(second)
    // The first attempt's termination arrives late: the second is still connected.
    state.disconnected(first, nowNanos = 11.seconds.toNanos)
    state.outageLongerThan(1.second, nowNanos = 20.seconds.toNanos) shouldBe false

    state.disconnected(second, nowNanos = 21.seconds.toNanos)
    state.outageLongerThan(1.second, nowNanos = 21500.millis.toNanos) shouldBe false
    state.outageLongerThan(1.second, nowNanos = 23.seconds.toNanos) shouldBe true
  }

  test("a result over the payload limit is dropped rather than sent, and the stream carries on") {
    val small = Array.fill[Byte](3)(1)
    val limit = Array.fill[Byte](ReactiveStream.MaxPayloadBytes)(2)
    val over = Array.fill[Byte](ReactiveStream.MaxPayloadBytes + 1)(3)
    val sent = Await.result(
      Source(List(small, over, limit)).via(ReactiveStream.lengthPrefixed("test")).runWith(Sink.seq),
      10.seconds,
    )
    sent.map { case m: BinaryMessage.Strict => m.data.length - 4; case other => fail(s"unexpected $other") } shouldBe
    Seq(small.length, limit.length)
  }

  test("within the grace, a stalled downstream backpressures rather than dropping") {
    // Far more than any buffer between here and the queue holds, so draining it means dropping.
    val (source, upstreamDone) = upstream(1000)
    val stage = new ReactiveStream.SendWhenConnected[Int](connectedState(), 1.hour, 10.millis, label = "test")
    val queue = source.via(stage).runWith(Sink.queue[Int]())

    Thread.sleep(300)
    upstreamDone.isCompleted shouldBe false

    val received = Iterator.continually(Await.result(queue.pull(), 5.seconds)).takeWhile(_.isDefined).flatten.toList
    received shouldBe (1 to 1000).toList
  }

  test("past the grace, a stalled downstream no longer holds upstream back") {
    val (source, upstreamDone) = upstream(1000)
    val stage = new ReactiveStream.SendWhenConnected[Int](longDisconnectedState(), 1.second, 10.millis, "test")
    // Never pulled: nothing downstream is ready, as during a long outage.
    val _ = source.via(stage).runWith(Sink.queue[Int]())

    Await.result(upstreamDone, 10.seconds) shouldBe Done
  }

  test("within the grace, nothing is sent while disconnected, even to a downstream that is asking") {
    val state = new ReactiveStream.ConnectionState(System.nanoTime())
    val stage = new ReactiveStream.SendWhenConnected[Int](state, 1.hour, 10.millis, label = "test")
    val queue = Source(1 to 5).via(stage).runWith(Sink.queue[Int]())

    val first = queue.pull()
    Thread.sleep(300)
    first.isCompleted shouldBe false

    state.connected(state.nextAttempt())
    Await.result(first, 5.seconds) shouldBe Some(1)
    val rest = Iterator.continually(Await.result(queue.pull(), 5.seconds)).takeWhile(_.isDefined).flatten.toList
    rest shouldBe (2 to 5).toList
  }

  test("results queued while connect attempts fail are all delivered once the ingest accepts") {
    val received = new ConcurrentLinkedQueue[ByteString]()
    val accepting = new AtomicBoolean(false)
    // Refuses the upgrade (as an ingest that is not running yet does) until `accepting` is set.
    val route = path("ingest") {
      extractRequest { _ =>
        if (accepting.get) handleWebSocketMessages(intoReceived(received))
        else complete(StatusCodes.NotFound)
      }
    }
    val binding = Await.result(Http().newServerAt("127.0.0.1", 0).bind(route), 10.seconds)
    val url = s"ws://127.0.0.1:${binding.localAddress.getPort}/ingest"

    val results = (1 to 50).map(_.toString)
    Source(results)
      .map(_.getBytes)
      .concat(Source.never)
      .runWith(ReactiveStream(url).sink("retrying", defaultNamespaceId))
    // Long enough for several refused attempts at the output's 1s minimum backoff.
    Thread.sleep(3500)
    received.isEmpty shouldBe true
    accepting.set(true)

    eventually(timeout(20.seconds))(received.asScala.toList.map(_.utf8String) shouldBe results)
    Await.result(binding.unbind(), 10.seconds): Unit
  }

  test("results reach a reactive-stream ingest endpoint, and an unreachable one does not stall the output") {
    val received = new ConcurrentLinkedQueue[ByteString]()
    val binding = Await.result(
      Http().newServerAt("127.0.0.1", 0).bind(path("ingest")(handleWebSocketMessages(intoReceived(received)))),
      10.seconds,
    )
    val url = s"ws://127.0.0.1:${binding.localAddress.getPort}/ingest"
    val results = List("a", "bb", "ccc").map(_.getBytes)

    Source(results).concat(Source.never).runWith(ReactiveStream(url).sink("connected", defaultNamespaceId))
    eventually(received.asScala.toList.map(_.utf8String) shouldBe List("a", "bb", "ccc"))
    Await.result(binding.unbind(), 10.seconds): Unit

    // Nothing listening: once the grace passes, the output drains its upstream instead of stalling it.
    val (source, upstreamDone) = upstream(1000)
    source
      .map(i => i.toString.getBytes)
      .runWith(ReactiveStream(url).sinkWithGrace("unreachable", outageGrace = 300.millis))
    Await.result(upstreamDone, 10.seconds) shouldBe Done
  }
}
