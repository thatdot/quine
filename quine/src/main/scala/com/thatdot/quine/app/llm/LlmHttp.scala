package com.thatdot.quine.app.llm

import java.net.InetSocketAddress

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise, blocking}
import scala.util.control.{NoStackTrace, NonFatal}
import scala.util.{Failure, Success, Try}

import org.apache.pekko.actor.{ActorSystem, Scheduler}
import org.apache.pekko.http.impl.engine.client.ProxyConnectionFailedException
import org.apache.pekko.http.scaladsl.model.headers.{BasicHttpCredentials, `User-Agent`}
import org.apache.pekko.http.scaladsl.model.{
  ContentTypes,
  HttpEntity,
  HttpHeader,
  HttpMethods,
  HttpRequest,
  HttpResponse,
  StatusCode,
  Uri,
}
import org.apache.pekko.http.scaladsl.settings.{ClientConnectionSettings, ConnectionPoolSettings}
import org.apache.pekko.http.scaladsl.{ClientTransport, Http}
import org.apache.pekko.pattern.retry
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.stream.{
  KillSwitches,
  QueueCompletionResult,
  QueueOfferResult,
  StreamLimitReachedException,
  StreamTcpException,
}
import org.apache.pekko.util.ByteString

import com.codahale.metrics.MetricRegistry
import io.circe.Json
import io.circe.parser.parse

import com.thatdot.common.logging.Log.{LazySafeLogging, LogConfig, Safe, SafeLoggableInterpolator}
import com.thatdot.common.security.Secret
import com.thatdot.quine.app.config.{LlmProfile, LlmProxy}
import com.thatdot.quine.graph.metrics.HostQuineMetrics.LlmMetricComponent

/** The one HTTP exchange every model api performs: POST a JSON body, get JSON back. */
object LlmHttp {

  /** A response read in full: its status and every body byte. The pool answers at the headers, so the promise
    * completes only once the body is in, keeping the request timeout over the whole exchange.
    */
  type StrictResponse = (StatusCode, ByteString)

  /** A connection pool as Pekko hands it out: a flow from a request and its tag to the response, or the transport
    * failure, and the same tag. The tag is the promise the caller waits on, completed with the fully read body.
    */
  type Pool = Flow[(HttpRequest, Promise[StrictResponse]), (Try[HttpResponse], Promise[StrictResponse]), Any]

  /** How a profile gets its pool. Production asks Pekko for a new one; tests pass a flow that answers in-process. */
  type PoolFor = (LlmProfile, ConnectionPoolSettings) => Pool

  /** A pool of this profile's own, never shared, on the host and port of its base url. */
  def pekkoPool(implicit system: ActorSystem): PoolFor = (profile, settings) => {
    val uri = Uri(profile.baseUrl)
    val host = uri.authority.host.address
    if (uri.scheme == "https") Http(system).newHostConnectionPoolHttps(host, uri.effectivePort, settings = settings)
    else Http(system).newHostConnectionPool(host, uri.effectivePort, settings)
  }

  /** One JSON exchange with one profile's endpoint. The only effectful function in the package; production
    * builds a [[PostToLlmProfile]], tests pass a stub.
    */
  type Post = (String, List[HttpHeader], Json) => Future[Json]

  /** Waiting calls allowed per concurrency slot before a call is rejected. */
  val queueDepthPerSlot: Int = 128

  /** The transport for a profile with an explicit proxy: `CONNECT` tunneling through it, with `Basic`
    * credentials when the profile carries them. The address stays unresolved so the proxy's name resolves
    * at connect time, by the same rules as a direct connection.
    */
  def proxyTransport(proxy: LlmProxy): ClientTransport = {
    val address = InetSocketAddress.createUnresolved(proxy.host, proxy.port)
    proxy.username.zip(proxy.password) match {
      case Some((username, password)) =>
        import Secret.Unsafe._
        ClientTransport.httpsProxy(address, BasicHttpCredentials(username.unsafeValue, password.unsafeValue))
      case None => ClientTransport.httpsProxy(address)
    }
  }

  /** Ceiling on a whole-read response body, far above any real answer; Pekko's `max-content-length` is infinite. */
  val maxResponseBytes: Long = 8L * 1024 * 1024
}

/** The [[LlmHttp.Post]] for one profile: holds the profile's connection pool, its waiting queue, and its
  * meters, and runs each call's timeout and retries. Construction starts the pool and registers the meters,
  * which is why one is built per profile at startup and not per call.
  *
  * @param minBackoff wait before the first retry, doubled with jitter up to four seconds; tests shorten it
  * @param maxResponseBytes ceiling on a response body; tests shrink it
  * @param sign request signing, for profiles with an `aws` block, applied as each attempt leaves the waiting
  *             queue; absent sends requests as built
  */
final class PostToLlmProfile(
  profileName: String,
  profile: LlmProfile,
  poolFor: LlmHttp.PoolFor,
  metrics: MetricRegistry,
  minBackoff: FiniteDuration = 500.millis,
  maxResponseBytes: Long = LlmHttp.maxResponseBytes,
  sign: Option[HttpRequest => HttpRequest] = None,
)(implicit system: ActorSystem, logConfig: LogConfig)
    extends LlmHttp.Post
    with LazySafeLogging {

  import LlmHttp.StrictResponse

  implicit private val ec: ExecutionContext = system.dispatcher
  implicit private val scheduler: Scheduler = system.scheduler

  private val maxErrorBodyExcerpt = 300

  /** Where AWS's signature errors start to repeat the request they expected, session token included. */
  private val requestEchoMarkers = List("The Canonical String", "x-amz-security-token")

  /** The start of an error body for the query's message, cut before any echo of the signed request. */
  private def errorExcerpt(text: String): String = {
    val echoAt = requestEchoMarkers.map(text.indexOf).filter(_ >= 0).minOption.getOrElse(text.length)
    text.take(echoAt).take(maxErrorBodyExcerpt)
  }

  /** Aborts a body read whose promise already settled, so nothing is waiting for the bytes; no caller sees it. */
  private case object AbandonedRead extends Exception("the body read was abandoned") with NoStackTrace

  /** Standard 5xx statuses the HTTP specifications call permanent: the same request fails the same
    * way until someone changes the server or the network. 501 is the one a model server sends,
    * e.g. Ollama 0.40.0 answers 501 to `response_format` for a model without structured output.
    */
  private val permanentServerErrors: Set[Int] = Set(501, 505, 506, 508, 510, 511)

  /** AWS's answer to a stale signature, which a retry clears because every attempt signs anew. The native AWS APIs
    * answer 403 and Bedrock's compatible endpoints answer 401, both with this text in the body. Every other 401 or
    * 403 stays final, including a signature that does not match because the secret key is wrong.
    */
  private val staleSignatureMarker: String = "Signature expired"

  /** The statuses a rejected signature arrives with, see [[staleSignatureMarker]]. */
  private val signatureRejectedStatuses: Set[Int] = Set(401, 403)

  /** Pekko's own retry count, so every call is this many retries plus the first attempt. */
  private val retries: Int = 2

  /** The proxy's answer to `CONNECT`. Pekko carries it only in the text of a [[ProxyConnectionFailedException]]. */
  private val proxyStatus = """status code: (\d{3})""".r.unanchored

  /** Pekko's text for a TCP connect that failed. Under an explicit proxy the one TCP connection goes to the
    * proxy, and the endpoint is reached through a `CONNECT` tunnel, so a failed connect names the proxy.
    */
  private val failedConnectPrefix = "Tcp command [Connect("

  /** The config restricts profile names to characters legal in an HTTP product token and a metric name
    * component, so the name rides as it is.
    */
  private val userAgent: `User-Agent` = `User-Agent`(s"quine-llm/$profileName")

  // The idle timeout sits above request-timeout so our own timeout fires first, not the pool's 60 second default.
  // Pekko doubles the connection backoff per failed connect, up to a 2 minute default that outlasts any request
  // timeout; capped at one second, a dead endpoint fails fast with its transport error. It governs only failed
  // connects, so it cannot hammer a live server, and it assumes request timeouts well above a second.
  private val queueCapacity: Int = profile.maxConcurrentRequests * LlmHttp.queueDepthPerSlot

  // An explicit proxy, when the profile has one, replaces the transport under this pool only
  private val connectionSettings: ClientConnectionSettings = {
    val direct = ClientConnectionSettings(system)
      .withIdleTimeout(profile.requestTimeout + 5.seconds)
      .withUserAgentHeader(Some(userAgent))
    profile.proxy.fold(direct)(proxy => direct.withTransport(LlmHttp.proxyTransport(proxy)))
  }

  private val poolSettings: ConnectionPoolSettings = ConnectionPoolSettings(system)
    .withMaxConnections(profile.maxConcurrentRequests)
    .withMaxOpenRequests(queueCapacity)
    .withMaxConnectionBackoff(1.second)
    .withConnectionSettings(connectionSettings)

  /** Read the response body in full, each failure a classified [[LlmError]] whose message holds no response
    * bytes or host. The request timer is the only deadline: once `settled` completes the read is cancelled,
    * not drained, closing the connection so a stalled or trickling body cannot hold its pool slot.
    */
  private def readBody(response: HttpResponse, settled: Future[StrictResponse]): Future[StrictResponse] = {
    val (stop, folded) = response.entity.dataBytes
      // The ceiling is enforced here rather than through `toStrict(maxBytes)`, whose failure is the same
      // exception class a truncated body raises, so the two could not be classified apart
      .limitWeighted(maxResponseBytes)(_.size.toLong)
      .viaMat(KillSwitches.single)(Keep.right)
      .toMat(Sink.fold(ByteString.empty)(_ ++ _))(Keep.both)
      .run()
    settled.onComplete(_ => stop.abort(AbandonedRead))
    folded
      .map(bytes => (response.status, bytes))
      .recoverWith {
        // The settled promise ignores it, so it is not an error: wrapping it as one would log a
        // misleading line about a read this code cancelled itself
        case AbandonedRead => Future.failed(AbandonedRead)
        case _: StreamLimitReachedException =>
          Future.failed(
            LlmError(
              s"the model endpoint sent a response over $maxResponseBytes bytes",
              LlmError.Kind.Final,
              LlmError.Fault.BadResponse,
              Some(response.status.intValue),
            )(),
          )
        case NonFatal(e) =>
          logger.debug(
            log"Model request from profile ${Safe(profileName)} failed while the response body streamed"
            withException e,
          )
          Future.failed(
            new LlmError(
              s"the connection to the model endpoint failed before the full response arrived (${e.getClass.getSimpleName})",
              LlmError.Kind.Retryable,
              LlmError.Fault.Unavailable,
            )(Some(e)),
          )
      }
  }

  /** Sign a call that has reached the front of the queue, or fail that call alone. A failure must not escape:
    * this runs in the one stage every queued call passes through, and a stream that stops is never rebuilt.
    */
  private def signAtTurn(signRequest: HttpRequest => HttpRequest)(
    request: HttpRequest,
    promise: Promise[StrictResponse],
  ): Option[(HttpRequest, Promise[StrictResponse])] =
    try Some(signRequest(request) -> promise)
    catch {
      // `NonFatal` does not match a `LinkageError`, which Pekko answers by exiting the JVM
      case e @ (NonFatal(_) | _: LinkageError) =>
        // The SDK's message lists every credential source it tried, which is what an operator needs;
        // the query sees only the advice, since the message may name local paths and profiles
        logger.warn(
          log"Signing a model request from profile ${Safe(profileName)} failed, no AWS credentials resolved"
          withException e,
        )
        promise.tryFailure(
          new LlmError(
            "could not obtain AWS credentials to sign the request, check the environment, role, or SSO session",
            LlmError.Kind.CannotServe,
            LlmError.Fault.BadResponse,
          )(Some(e)),
        )
        None
    }

  // The queue is the waiting room in front of the pool's max-concurrent-requests slots; a full queue refuses the
  // call. A call waits here unsigned, so waiting cannot age its signature. A credential lookup may block, so
  // signing is marked `blocking`: the dispatcher is a fork-join pool, which adds a thread while one waits. Calls
  // sign one at a time, and nothing bounds a lookup, so one that hangs holds the calls queued behind it.
  private val waiting = {
    val queued = Source.queue[(HttpRequest, Promise[StrictResponse])](queueCapacity)
    sign.fold(queued) { signRequest =>
      queued
        .mapAsync(1) { case (request, promise) => Future(blocking(signAtTurn(signRequest)(request, promise))) }
        .collect { case Some(call) => call }
    }
  }

  // The request timer starts as the pool takes a request, not while it waits, and runs to the last body byte.
  // A timeout is not retried: retrying a 60 second timeout twice would hold a query three minutes.
  private val (queue, done) = waiting
    .map { case (request, promise) =>
      // LlmProfile.maxRequestTimeout caps request-timeout, since a delay the scheduler refuses fails this stream
      val expiry = scheduler.scheduleOnce(profile.requestTimeout) {
        promise.tryFailure(
          LlmError(
            s"the model endpoint did not answer within ${profile.requestTimeout}",
            LlmError.Kind.CannotServe,
            LlmError.Fault.Unavailable,
          ),
        )
        ()
      }
      promise.future.onComplete(_ => expiry.cancel())
      (request, promise)
    }
    .via(poolFor(profile, poolSettings))
    .toMat(Sink.foreach { case (sent, promise) =>
      sent match {
        // A response whose promise the timer already settled is cancelled at once by readBody's
        // abort, so a late body never holds its connection
        case Success(response) =>
          promise.completeWith(readBody(response, promise.future))
          ()
        case Failure(e) =>
          promise.tryFailure(e)
          ()
      }
    })(Keep.both)
    .run()
  done.failed.foreach { e =>
    logger.error(log"The connection pool for model profile ${Safe(profileName)} stopped" withException e)
  }

  private def metricName(suffix: String): String =
    MetricRegistry.name(LlmMetricComponent, profileName, suffix)
  private val requests = metrics.meter(metricName("requests"))
  private val attempts = metrics.meter(metricName("attempts"))
  private val failures = metrics.meter(metricName("failures"))
  private val latency = metrics.timer(metricName("latency"))
  private val inputTokens = metrics.meter(metricName("input-tokens"))
  private val outputTokens = metrics.meter(metricName("output-tokens"))

  /** Every api bills by tokens and reports what a call cost in its `usage` object, under its own field names:
    * Jev and Anthropic say `input_tokens` and `output_tokens`, OpenAI says `prompt_tokens` and `completion_tokens`.
    */
  private def markUsage(json: Json): Unit = {
    val usage = json.hcursor.downField("usage")
    def count(names: String*): Option[Long] = names.flatMap(name => usage.get[Long](name).toOption).headOption
    count("input_tokens", "prompt_tokens").foreach(inputTokens.mark)
    count("output_tokens", "completion_tokens").foreach(outputTokens.mark)
  }

  /** A proxy's refusal to open the tunnel, by its status. A 407 is the proxy's own credential check, which
    * an operator must fix, so it is final; a 5xx is the proxy failing to reach the endpoint, which may clear;
    * any other status is the proxy's policy refusing the endpoint, which an operator must change. The
    * status is the proxy's, not the endpoint's, so it stays out of [[LlmError.status]].
    */
  private def proxyRefused(status: Int, cause: Throwable): LlmError =
    if (status == 407) {
      val fix =
        if (profile.proxy.exists(_.username.isDefined)) "check proxy.username and proxy.password"
        else "set proxy.username and proxy.password"
      new LlmError(
        s"the profile's proxy rejected the proxy credentials (status 407), $fix",
        LlmError.Kind.Final,
        LlmError.Fault.BadResponse,
      )(Some(cause))
    } else if (status >= 500)
      new LlmError(
        s"the profile's proxy could not open a tunnel to the model endpoint (status $status)",
        LlmError.Kind.Retryable,
        LlmError.Fault.Unavailable,
      )(Some(cause))
    else
      new LlmError(
        s"the profile's proxy refused a tunnel to the model endpoint (status $status), " +
        "check that the proxy allows the model endpoint",
        LlmError.Kind.Final,
        LlmError.Fault.BadResponse,
      )(Some(cause))

  /** A failure before any response, as an [[LlmError]] that names no host. The cause may hold one, so it rides
    * on the error for operator logs and the message names only what failed.
    */
  private def transportError(e: Throwable): LlmError = e match {
    case ProxyConnectionFailedException(proxyStatus(status)) => proxyRefused(status.toInt, e)
    case _: ProxyConnectionFailedException =>
      new LlmError(
        "the profile's proxy refused a tunnel to the model endpoint",
        LlmError.Kind.Retryable,
        LlmError.Fault.Unavailable,
      )(Some(e))
    case tcp: StreamTcpException if profile.proxy.isDefined && tcp.getMessage.startsWith(failedConnectPrefix) =>
      new LlmError(
        "could not connect to the profile's proxy",
        LlmError.Kind.Retryable,
        LlmError.Fault.Unavailable,
      )(Some(e))
    case _ =>
      new LlmError(
        s"could not reach the model endpoint (${e.getClass.getSimpleName})",
        LlmError.Kind.Retryable,
        LlmError.Fault.Unavailable,
      )(Some(e))
  }

  /** Classify the exchange; a timeout or body-read failure is already an [[LlmError]] and passes through. */
  private def readJson(sent: Try[StrictResponse]): Future[Json] = sent match {
    case Failure(e: LlmError) => Future.failed(e)
    case Failure(NonFatal(e)) =>
      // Logged per attempt at debug; a failure that outlasts its retries is logged at warn in `apply`
      logger.debug(log"Model request from profile ${Safe(profileName)} failed before a response" withException e)
      Future.failed(transportError(e))
    case Failure(fatal) => Future.failed(fatal)
    case Success((statusCode, bytes)) =>
      val text = bytes.utf8String
      val status = statusCode.intValue
      if (!statusCode.isSuccess()) {
        // A 504 is slow by construction, a gateway sends it only after its own timeout, so
        // like our own timeout it is not retried in place and moves to the next profile.
        // Other 5xx and 429 are retried unless the specifications call the status permanent.
        val kind: LlmError.Kind =
          if (status == 504) LlmError.Kind.CannotServe
          else if (status == 429 || (status >= 500 && !permanentServerErrors(status))) LlmError.Kind.Retryable
          else if (signatureRejectedStatuses(status) && text.contains(staleSignatureMarker))
            LlmError.Kind.Retryable
          else LlmError.Kind.Final
        val fault: LlmError.Fault =
          if (kind == LlmError.Kind.Final) LlmError.Fault.BadResponse else LlmError.Fault.Unavailable
        Future.failed(
          LlmError(
            s"the model endpoint returned status $status: ${errorExcerpt(text)}",
            kind,
            fault,
            Some(status),
          )(),
        )
      } else
        parse(text).fold(
          e => Future.failed(LlmError.malformed(s"body is not JSON (${e.getMessage})", Some(e))),
          json => {
            markUsage(json)
            Future.successful(json)
          },
        )
  }

  /** Queue the request. A refusal by the queue is final and never reaches `readJson`. */
  private def send(request: HttpRequest): Future[Json] = {
    val promise = Promise[StrictResponse]()
    queue.offer((request, promise)) match {
      case QueueOfferResult.Enqueued => promise.future.transformWith(readJson)
      case QueueOfferResult.Dropped => Future.failed(LlmError.overloaded(profileName, queueCapacity))
      case _: QueueCompletionResult =>
        Future.failed(
          // The pool is built once at startup and never rebuilt, so this is permanent for the
          // process: an operator must restart it, which is BadResponse, not an outage that clears
          LlmError(
            s"""profile "$profileName" no longer accepts requests, its pool has stopped""",
            LlmError.Kind.CannotServe,
            LlmError.Fault.BadResponse,
          ),
        )
    }
  }

  def apply(uri: String, headers: List[HttpHeader], body: Json): Future[Json] = {
    val payload = body.noSpaces
    // The payload holds untrusted query data, so the redaction settings decide whether it is logged
    logger.debug(log"Sending model request: $payload")
    val request = HttpRequest(HttpMethods.POST, uri, headers, HttpEntity(ContentTypes.`application/json`, payload))
    // Every attempt goes back through the queue, so every retry carries a fresh X-Amz-Date and currently
    // valid credentials
    val attempt: () => Future[Json] = () => {
      attempts.mark()
      send(request)
    }
    requests.mark()
    val timing = latency.time()
    // Pekko's `attempts` counts the retries it may schedule; after them it makes one last call it does not
    // judge, so this is three calls in all: the first, then two retries on a rate limit, server error, or
    // transport failure.
    retry(
      attempt,
      shouldRetry = (_: Json, e: Throwable) =>
        e match {
          case e: LlmError => e.retryable
          case _ => false
        },
      attempts = retries,
      minBackoff = minBackoff,
      maxBackoff = 4.seconds,
      randomFactor = 0.2,
    ).transform { outcome =>
      timing.stop()
      outcome.failed.foreach { e =>
        failures.mark()
        // A retryable error comes out only when every retry is spent. A chain warns as it moves to the next
        // profile, but a single-profile call has no other record above debug of an endpoint or proxy that
        // stayed down or rate limited
        e match {
          case e: LlmError if e.retryable =>
            logger.warn(
              log"Model request from profile ${Safe(profileName)} failed after ${Safe((retries + 1).toString)} attempts"
              withException e,
            )
          case _ => ()
        }
      }
      outcome
    }
  }
}
