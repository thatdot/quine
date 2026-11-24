package com.thatdot.outputs2.destination

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.{DurationInt, FiniteDuration}

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.ws.{
  BinaryMessage,
  InvalidUpgradeResponse,
  Message,
  ValidUpgrade,
  WebSocketRequest,
}
import org.apache.pekko.stream.scaladsl.{Flow, RestartFlow, Sink}
import org.apache.pekko.stream.stage.{GraphStage, GraphStageLogic, InHandler, OutHandler, TimerGraphStageLogic}
import org.apache.pekko.stream.{Attributes, FlowShape, Inlet, Outlet, RestartSettings}
import org.apache.pekko.util.ByteString

import com.thatdot.common.logging.Log.{LazySafeLogging, LogConfig, Safe, SafeLoggableInterpolator}
import com.thatdot.outputs2.ResultDestination
import com.thatdot.quine.graph.NamespaceId

/** Reactive-stream output: a WebSocket ''client'' that connects to a reactive-stream ''ingest''
  * endpoint and pushes each result as a length-prefixed binary frame.
  *
  * This inverts the roles of the old design. Previously each output bound its own TCP server port,
  * which — because a standing query output runs on every cluster host — could only work in a
  * single-host deployment. Here the output dials out instead, so any number of reactive-stream
  * outputs can coexist on a host and across a cluster; the ingest side (a single-entry server on a
  * shared HTTP endpoint) merges the connections from every producing host.
  *
  * Flow control is the same as every other destination's: a slow ingest backpressures this sink,
  * and so does a disconnect while the client reconnects, which the standing query absorbs the
  * usual way (its result queue fills, then this member's ingest valve closes). Results are only
  * handed to a connection once its upgrade has succeeded, so a connect attempt that fails consumes
  * none of them. The one exception is an outage longer than [[ReactiveStream.OutageGrace]]: a
  * target that stays unreachable would otherwise throttle ingest indefinitely, so past that the
  * output drops results until it reconnects, and logs that it is doing so. Results already sent on
  * a connection that then drops are lost.
  *
  * The output sends no credentials, so the ingest's endpoint must accept unauthenticated
  * connections. A target that refuses the connection (an auth-protected ingest answers 401, one
  * that is not running 404) is logged with the status it answered.
  */
final case class ReactiveStream(
  url: String,
)(implicit system: ActorSystem)
    extends ResultDestination.Bytes.ReactiveStream {
  override def slug: String = "reactive-stream"

  override def sink(name: String, inNamespace: NamespaceId)(implicit
    logConfig: LogConfig,
  ): Sink[Array[Byte], NotUsed] = sinkWithGrace(name, ReactiveStream.OutageGrace)

  private[destination] def sinkWithGrace(name: String, outageGrace: FiniteDuration): Sink[Array[Byte], NotUsed] = {

    // Short backoff so the output reconnects promptly once the ingest's endpoint is ready (a cluster
    // ingest takes a little while to place and register its hub, and closes its producers'
    // connections when it moves); capped at 10s so a persistently-unreachable target doesn't
    // reconnect faster than that.
    val restartSettings =
      RestartSettings(minBackoff = 1.second, maxBackoff = 10.seconds, randomFactor = 0.2)

    val connection = new ReactiveStream.ConnectionState(System.nanoTime())
    val rejections = new ReactiveStream.RejectionLog

    // The ingest server never sends anything back, so the client flow's return messages are dropped.
    val clientFlow: Flow[Message, Message, NotUsed] =
      RestartFlow.withBackoff(restartSettings) { () =>
        val attempt = connection.nextAttempt()
        Http()(system)
          .webSocketClientFlow(WebSocketRequest(url))
          .watchTermination() { (upgrade, done) =>
            upgrade.foreach {
              case _: ValidUpgrade =>
                rejections.connected()
                connection.connected(attempt)
              // The flow fails, and the outage carries on.
              case InvalidUpgradeResponse(response, cause) =>
                rejections.rejected(sinkName(name), url, response.status.toString, cause)
            }(ExecutionContext.parasitic)
            done.onComplete(_ => connection.disconnected(attempt, System.nanoTime()))(ExecutionContext.parasitic)
            NotUsed
          }
      }

    ReactiveStream
      .lengthPrefixed(sinkName(name))
      .via(
        new ReactiveStream.SendWhenConnected[Message](
          connection,
          outageGrace,
          checkEvery = ReactiveStream.OutageCheckInterval.min(outageGrace),
          label = sinkName(name),
        ),
      )
      .via(clientFlow)
      .to(Sink.ignore)
      .named(sinkName(name))
  }
}

object ReactiveStream extends LazySafeLogging {

  /** The largest result, in bytes and excluding its length prefix, that a reactive stream carries.
    * The output drops larger results, and the ingest closes a connection that announces one.
    */
  val MaxPayloadBytes: Int = 10 * 1024 * 1024

  /** Frames each result as one binary message with a 4-byte big-endian length prefix, matching the
    * ingest's length-field de-framing.
    *
    * A result over [[MaxPayloadBytes]] is dropped with a warning naming `label`. Sending it would
    * only make the ingest close the connection, losing the other results in flight with it.
    */
  private[destination] def lengthPrefixed(label: String): Flow[Array[Byte], Message, NotUsed] =
    Flow[Array[Byte]].mapConcat { bytes =>
      if (bytes.length > MaxPayloadBytes) {
        logger.warn(
          safe"Reactive-stream output ${Safe(label)} dropped a result of ${Safe(bytes.length.toString)} bytes; " +
          safe"the limit is ${Safe(MaxPayloadBytes.toString)} bytes",
        )
        Nil
      } else {
        val data = ByteString(bytes)
        val length = ByteString.fromArray(java.nio.ByteBuffer.allocate(4).putInt(data.length).array())
        List(BinaryMessage(length ++ data): Message)
      }
    }

  /** How long an outage is treated like a slow target, backpressuring, before results are dropped
    * instead. Long enough to ride out a reconnect or the ingest moving to another member; short
    * enough that a target that is gone for good does not hold this member's ingest back for long.
    */
  val OutageGrace: FiniteDuration = 30.seconds

  /** How often a backpressured output checks whether its outage has outlasted the grace. */
  val OutageCheckInterval: FiniteDuration = 1.second

  /** Logs a target refusing the connection with the status it answered: at warn level when the
    * status differs from the previous refusal's, otherwise at debug, so a target that keeps refusing
    * for the same reason (say, a 401 from an auth-protected ingest) is reported once rather than on
    * every reconnect. A successful connection resets it, so the next refusal is reported again.
    */
  final class RejectionLog {
    private val lastStatus = new AtomicReference[Option[String]](None)

    def rejected(label: String, url: String, status: String, cause: String): Unit = {
      val message =
        safe"Reactive-stream output ${Safe(label)} was refused by ${Safe(url)} with status ${Safe(status)}: " +
        safe"${Safe(cause)}"
      if (lastStatus.getAndSet(Some(status)).contains(status)) logger.debug(message)
      else logger.warn(message)
    }

    def connected(): Unit = lastStatus.set(None)
  }

  /** Whether the client is connected, across all of its reconnect attempts, and if not, since when.
    *
    * An attempt reports its own connect and disconnect, and a disconnect only counts if it belongs
    * to the attempt that is currently connected. That keeps a late report from an attempt that has
    * already been replaced from ending the current connection. Before the first connection the
    * output is in an outage that began when it started, so a target that never comes up is dropped
    * after the grace like any other.
    *
    * Listeners are told whenever the status may have changed. They are called on whichever thread
    * reported the change, so two notifications can arrive out of order: a listener carries no state
    * and is only a prompt to read [[isConnected]] again.
    */
  final class ConnectionState(startedNanos: Long) {
    private val status = new AtomicReference[ConnectionState.Status](ConnectionState.Disconnected(startedNanos))
    private val attempts = new AtomicLong(0L)
    private val listeners = new CopyOnWriteArrayList[() => Unit]()

    def nextAttempt(): Long = attempts.incrementAndGet()

    def connected(attempt: Long): Unit = {
      status.set(ConnectionState.Connected(attempt))
      listeners.forEach(_())
    }

    def disconnected(attempt: Long, nowNanos: Long): Unit = {
      val _ = status.updateAndGet {
        case ConnectionState.Connected(`attempt`) => ConnectionState.Disconnected(nowNanos)
        case other => other
      }
      listeners.forEach(_())
    }

    def isConnected: Boolean = status.get.isInstanceOf[ConnectionState.Connected]

    def subscribe(listener: () => Unit): Unit = { val _ = listeners.add(listener) }

    def unsubscribe(listener: () => Unit): Unit = { val _ = listeners.remove(listener) }

    def outageLongerThan(grace: FiniteDuration, nowNanos: Long): Boolean = status.get match {
      case ConnectionState.Disconnected(sinceNanos) => nowNanos - sinceNanos > grace.toNanos
      case ConnectionState.Connected(_) => false
    }
  }
  object ConnectionState {
    sealed abstract private class Status
    final private case class Connected(attempt: Long) extends Status
    final private case class Disconnected(sinceNanos: Long) extends Status
  }

  /** Passes elements through with backpressure, but only while `connection` is connected; while
    * it is not, an element is held rather than handed to a connect attempt that may fail and lose it.
    * Once the outage has lasted longer than `outageGrace`, the element held is dropped instead, so
    * upstream keeps flowing.
    *
    * Holds at most one element. Reconsiders it whenever an element arrives, downstream pulls, or the
    * connection changes, and every `checkEvery` while one is held, so an outage that crosses the
    * grace mid-backpressure is noticed without waiting for anything else to happen. Logs once when an
    * outage starts costing results, and once when sending resumes, with how many were dropped.
    *
    * When upstream finishes, the stage completes once the element it holds is sent or dropped.
    */
  final class SendWhenConnected[T](
    connection: ConnectionState,
    outageGrace: FiniteDuration,
    checkEvery: FiniteDuration,
    label: String,
  ) extends GraphStage[FlowShape[T, T]] {
    val in: Inlet[T] = Inlet("SendWhenConnected.in")
    val out: Outlet[T] = Outlet("SendWhenConnected.out")
    override val shape: FlowShape[T, T] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic =
      new TimerGraphStageLogic(shape) with InHandler with OutHandler {
        private var held: Option[T] = None
        private var dropped: Long = 0L
        private val onConnectionChange = getAsyncCallback[Unit](_ => release())
        private val listener: () => Unit = () => onConnectionChange.invoke(())

        override def preStart(): Unit = {
          connection.subscribe(listener)
          scheduleWithFixedDelay("outage-check", checkEvery, checkEvery)
          pull(in)
        }

        override def postStop(): Unit = connection.unsubscribe(listener)

        private def pullIfIdle(): Unit = if (!isClosed(in) && !hasBeenPulled(in)) pull(in)

        /** The held element is done with (sent or dropped): finish, or ask for the next one. */
        private def heldDone(): Unit = {
          held = None
          if (isClosed(in)) completeStage() else pullIfIdle()
        }

        /** Send the held element if it can go now; otherwise drop it if the outage is too long. */
        private def release(): Unit = held.foreach { elem =>
          if (isAvailable(out) && connection.isConnected) {
            send(elem)
            heldDone()
          } else if (connection.outageLongerThan(outageGrace, System.nanoTime())) {
            dropped += 1
            if (dropped == 1)
              logger.warn(
                safe"Reactive-stream output ${Safe(label)} has been disconnected longer than its grace; " +
                safe"dropping results until it reconnects",
              )
            heldDone()
          }
        }

        private def send(elem: T): Unit = {
          if (dropped > 0) {
            logger.info(
              safe"Reactive-stream output ${Safe(label)} is sending again after dropping " +
              safe"${Safe(dropped.toString)} result(s)",
            )
            dropped = 0
          }
          push(out, elem)
        }

        override def onPush(): Unit = {
          held = Some(grab(in))
          release()
        }

        override def onPull(): Unit = release()

        override def onUpstreamFinish(): Unit = if (held.isEmpty) completeStage()

        override protected def onTimer(timerKey: Any): Unit = release()

        setHandlers(in, out, this)
      }
  }
}
