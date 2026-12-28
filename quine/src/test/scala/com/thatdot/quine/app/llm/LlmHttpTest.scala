package com.thatdot.quine.app.llm

import java.net.{ConnectException, ServerSocket}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration.DurationInt
import scala.concurrent.{Future, Promise}
import scala.util.Try

import org.apache.pekko.http.impl.engine.client.ProxyConnectionFailedException
import org.apache.pekko.http.scaladsl.ClientTransport
import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpRequest, HttpResponse, StatusCodes}
import org.apache.pekko.http.scaladsl.settings.ConnectionPoolSettings
import org.apache.pekko.pattern.after
import org.apache.pekko.stream.StreamTcpException
import org.apache.pekko.stream.scaladsl.{Flow, Source}
import org.apache.pekko.util.ByteString
import org.apache.pekko.{Done, NotUsed}

import com.codahale.metrics.MetricRegistry
import io.circe.Json
import io.circe.syntax._
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Millis, Seconds, Span}

import com.thatdot.common.security.Secret
import com.thatdot.quine.app.config.{LlmApi, LlmProfile, LlmProxy}
import com.thatdot.quine.app.llm.LlmStubServer.{json, text}

/** [[PostToLlmProfile]]: the timeout, the retry, and the mapping of each failure to a [[LlmError]]. */
class LlmHttpTest extends AnyFunSuite with LlmTestSupport {

  private val profile = LlmProfile.Completion(
    api = LlmApi.OpenAiChat(),
    baseUrl = "http://model.test/v1",
    model = "m",
    maxConcurrentRequests = 3,
    requestTimeout = 20.seconds,
  )
  private val quick = profile.copy(requestTimeout = 200.millis)
  private val uri = "http://model.test/v1/chat/completions"
  private val body = Json.obj("q" -> "hi".asJson)
  private val ok = Json.obj("ok" -> Json.True)

  /** A `post` for `profile` whose retries wait a millisecond, so the retry cases run at test speed. */
  private def post(
    poolFor: LlmHttp.PoolFor,
    metrics: MetricRegistry = new MetricRegistry,
    profile: LlmProfile = profile,
    maxResponseBytes: Long = LlmHttp.maxResponseBytes,
  ): LlmHttp.Post =
    new PostToLlmProfile(
      "test-profile",
      profile,
      poolFor,
      metrics,
      minBackoff = 1.milli,
      maxResponseBytes = maxResponseBytes,
    )

  /** A response whose body streams the given chunks rather than arriving whole, as every real pool response does. */
  private def streamed(chunks: Source[ByteString, Any]): HttpResponse =
    HttpResponse(StatusCodes.OK, entity = HttpEntity(ContentTypes.`application/json`, chunks))

  private def meter(metrics: MetricRegistry, suffix: String): Long =
    metrics.meter(s"llm.test-profile.$suffix").getCount

  /** `chunks` plus a promise settled when the source terminates, so a test can prove a read was stopped. */
  private def watched(chunks: Source[ByteString, Any]): (Source[ByteString, Any], Promise[Done]) = {
    val terminated = Promise[Done]()
    val source = chunks.watchTermination() { (_, done) =>
      terminated.completeWith(done)
      NotUsed
    }
    (source, terminated)
  }

  /** Awaits the source's end, which the abort may deliver as a failure: either way it terminated. */
  private def assertTerminates(terminated: Promise[Done]): Unit = {
    await(terminated.future.recover { case _ => Done })
    ()
  }

  test("a call that outlives the request timeout fails with the timeout message and is not retried") {
    val metrics = new MetricRegistry
    val error = intercept[LlmError](await(post(LlmStubServer.never, metrics, profile = quick)(uri, Nil, body)))
    assert(error.getMessage == "the model endpoint did not answer within 200 milliseconds")
    assert(!error.retryable)
    assert(error.cannotServe, "a timeout is not retried, but a fallback profile may serve the call")
    assert(error.fault == LlmError.Fault.Unavailable)
    assert(error.status.isEmpty, "no response arrived, so there is no status")
    assert(meter(metrics, "attempts") == 1)
  }

  test("429 then 503 then 200 succeeds on the third attempt; 400 fails on the first") {
    val metrics = new MetricRegistry
    val calls = new AtomicInteger(0)
    val flaky = new LlmStubServer(_ =>
      calls.incrementAndGet() match {
        case 1 => text("slow down", StatusCodes.TooManyRequests)
        case 2 => text("still down", StatusCodes.ServiceUnavailable)
        case _ => json(ok)
      },
    )
    assert(await(post(flaky.pool, metrics)(uri, Nil, body)) == ok)
    assert(calls.get() == 3)
    assert(meter(metrics, "attempts") == 3)

    val bad = new LlmStubServer(_ => text("bad schema", StatusCodes.BadRequest))
    val error = intercept[LlmError](await(post(bad.pool, metrics)(uri, Nil, body)))
    assert(error.getMessage == "the model endpoint returned status 400: bad schema")
    assert(!error.retryable)
    assert(!error.cannotServe, "the endpoint answered 400, so no fallback profile changes the outcome")
    assert(error.fault == LlmError.Fault.BadResponse, "the service rejected the request, an operator must act")
    assert(error.status.contains(400), "the status rides as a field, not only as message text")
    assert(bad.received.size == 1)
  }

  test("a transport failure is retried, and its message keeps the cause's class but not its text") {
    val refusing = new LlmStubServer(_ => throw new ConnectException("Connection refused: model.test/10.0.0.1:80"))
    val error = intercept[LlmError](await(post(refusing.pool)(uri, Nil, body)))
    assert(error.getMessage == "could not reach the model endpoint (ConnectException)")
    assert(error.retryable)
    assert(error.cannotServe)
    assert(error.fault == LlmError.Fault.Unavailable)
    assert(error.cause.exists(_.isInstanceOf[ConnectException]), "the exception rides as the cause, for operator logs")
    assert(error.getCause.getMessage.contains("model.test"), "the cause keeps the host the message may not")
    assert(refusing.received.size == 3, "three attempts for the refused call")
  }

  test("a body that stalls after the headers fails with the timeout message: the deadline covers the body") {
    val metrics = new MetricRegistry
    val (chunks, terminated) = watched(Source.single(ByteString("{")).concat(Source.never))
    val stalling = new LlmStubServer(_ => streamed(chunks))
    val error = intercept[LlmError](await(post(stalling.pool, metrics, profile = quick)(uri, Nil, body)))
    assert(error.getMessage == "the model endpoint did not answer within 200 milliseconds")
    assert(!error.retryable)
    assert(error.cannotServe)
    assert(error.fault == LlmError.Fault.Unavailable)
    assert(meter(metrics, "attempts") == 1)
    // Settling the promise aborts the read: without the abort this await fails the test by timing out
    assertTerminates(terminated)
  }

  test("a response that arrives after the timeout is cancelled, not drained") {
    val (chunks, terminated) = watched(Source.single(ByteString("{")).concat(Source.never))
    // A pool that answers past `quick`'s 200 millisecond timeout, with a body that never ends
    val late: LlmHttp.PoolFor = (_, _) =>
      Flow[(HttpRequest, Promise[LlmHttp.StrictResponse])].mapAsync(1) { case (_, promise) =>
        after(400.millis)(Future.successful((Try(streamed(chunks)): Try[HttpResponse], promise)))
      }
    val error = intercept[LlmError](await(post(late, profile = quick)(uri, Nil, body)))
    assert(error.getMessage == "the model endpoint did not answer within 200 milliseconds")
    // Draining instead of cancelling would hold this body, and its connection, forever
    assertTerminates(terminated)
  }

  test("a connection that fails while the body streams is classified, keeps its cause, and is retried") {
    val reset = new RuntimeException("Connection reset by model.test/10.0.0.1:80")
    val truncating = new LlmStubServer(_ => streamed(Source.single(ByteString("{\"ok\"")).concat(Source.failed(reset))))
    val error = intercept[LlmError](await(post(truncating.pool)(uri, Nil, body)))
    assert(
      error.getMessage == "the connection to the model endpoint failed before the full response arrived (RuntimeException)",
    )
    assert(error.retryable)
    assert(error.cannotServe)
    assert(error.fault == LlmError.Fault.Unavailable)
    assert(error.cause.contains(reset), "the exception rides as the cause, for operator logs")
    assert(truncating.received.size == 3, "three attempts for the truncated body")
  }

  test("a body over the ceiling fails at once, names the ceiling and not the body, and is not retried") {
    val metrics = new MetricRegistry
    val oversized = new LlmStubServer(_ => streamed(Source.single(ByteString("\"" + "x" * 100 + "\""))))
    val error = intercept[LlmError](await(post(oversized.pool, metrics, maxResponseBytes = 64)(uri, Nil, body)))
    assert(error.getMessage == "the model endpoint sent a response over 64 bytes")
    assert(!error.retryable)
    assert(!error.cannotServe, "an oversized answer is an answer, so no fallback profile changes the outcome")
    assert(error.fault == LlmError.Fault.BadResponse)
    assert(error.status.contains(200), "the status arrived, so it rides as a field")
    assert(meter(metrics, "attempts") == 1)
  }

  test("each attempt signs anew, so a retry carries fresh auth headers") {
    val stamps = new AtomicInteger(0)
    val sign: HttpRequest => HttpRequest =
      r => r.withHeaders(r.headers :+ RawHeader("authorization", s"stamp-${stamps.incrementAndGet()}"))
    val calls = new AtomicInteger(0)
    val flaky =
      new LlmStubServer(_ => if (calls.incrementAndGet() < 3) text("busy", StatusCodes.TooManyRequests) else json(ok))
    val send = new PostToLlmProfile("test-profile", profile, flaky.pool, new MetricRegistry, 1.milli, sign = Some(sign))
    assert(await(send(uri, Nil, body)) == ok)
    val sent = flaky.received.map(_.headers.collectFirst { case h if h.name == "authorization" => h.value })
    assert(
      sent == Vector(Some("stamp-1"), Some("stamp-2"), Some("stamp-3")),
      "the third attempt carries the third signature, never a replay of the first",
    )
  }

  test("a sign failure surfaces as a profile fault a fallback may serve, not a retry loop") {
    val signFails: HttpRequest => HttpRequest = _ => throw new IllegalStateException("Unable to load credentials")
    val never = new LlmStubServer(_ => fail("an unsigned request must never reach the pool"))
    val send =
      new PostToLlmProfile("test-profile", profile, never.pool, new MetricRegistry, 1.milli, sign = Some(signFails))
    val error = intercept[LlmError](await(send(uri, Nil, body)))
    assert(
      error.getMessage ==
        "could not obtain AWS credentials to sign the request, check the environment, role, or SSO session",
      "the SDK's class name tells an operator nothing, and its message goes to the warn log, not the query",
    )
    assert(!error.retryable, "an expired session or missing role does not fix itself in a backoff window")
    assert(error.cannotServe, "a fallback profile with its own authentication may serve the call")
    assert(error.fault == LlmError.Fault.BadResponse)
    assert(error.cause.exists(_.isInstanceOf[IllegalStateException]), "the exception rides as the cause")
    assert(never.received.isEmpty)
  }

  test("a call waiting in the queue is not signed until its turn comes, so waiting cannot age its signature") {
    val signed = new AtomicInteger(0)
    val countSigns: HttpRequest => HttpRequest = r => { signed.incrementAndGet(); r }
    val firstMayAnswer = new CountDownLatch(1)
    val held = new LlmStubServer(_ => { firstMayAnswer.await(10, TimeUnit.SECONDS); json(ok) })
    val oneSlot = profile.copy(maxConcurrentRequests = 1)
    val send =
      new PostToLlmProfile("test-profile", oneSlot, held.pool, new MetricRegistry, 1.milli, sign = Some(countSigns))
    val calls = List.fill(5)(send(uri, Nil, body))
    eventually(timeout(Span(5, Seconds)), interval(Span(10, Millis)))(assert(held.received.size == 1))
    // Long enough for a stage that signs ahead of its turn to do so, which only ever makes this test fail
    Thread.sleep(200)
    assert(
      signed.get == 2,
      "only the call at the pool and the one next for its slot are signed, the other three are still waiting",
    )
    firstMayAnswer.countDown()
    assert(calls.map(await(_)) == List.fill(5)(ok))
    assert(signed.get == 5)
  }

  List[Throwable](
    new IllegalStateException("Unable to load credentials"),
    new NoClassDefFoundError("software/amazon/awssdk/services/ssooidc/SsoOidcClient"),
  ).foreach { cause =>
    test(s"a ${cause.getClass.getSimpleName} while signing fails that call and the next call still gets through") {
      val attempts = new AtomicInteger(0)
      val failsOnce: HttpRequest => HttpRequest = r => if (attempts.incrementAndGet() == 1) throw cause else r
      val stub = new LlmStubServer(_ => json(ok))
      val send =
        new PostToLlmProfile("test-profile", profile, stub.pool, new MetricRegistry, 1.milli, sign = Some(failsOnce))
      val error = intercept[LlmError](await(send(uri, Nil, body)))
      assert(error.cause.contains(cause), "the failure reaches the caller, and does not leave the call hanging")
      assert(
        await(send(uri, Nil, body)) == ok,
        "signing shares one stage with every queued call, and a pool that stops is never rebuilt",
      )
      assert(stub.received.size == 1)
    }
  }

  test("an AWS error body that repeats the signed request is cut before it, so no session token reaches the query") {
    // Shaped like Bedrock's 401 to a wrong secret key on 2026-11-17, with a stand-in token
    val advice =
      """{"error":{"message":"The request signature we calculated does not match the signature you provided. """ +
      """Check your AWS Secret Access Key and signing method. Consult the service documentation for details.\n\n"""
    val echoed = advice +
      """The Canonical String for this request should have been\n'POST\n/openai/v1/chat/completions\n\n""" +
      """content-type:application/json\nhost:bedrock-runtime.us-west-2.amazonaws.com\n""" +
      """x-amz-date:20261117T164238Z\nx-amz-security-token:STAND-IN-SESSION-TOKEN\n\n'"}}"""
    val mismatch = new LlmStubServer(_ => text(echoed, StatusCodes.Unauthorized))
    val error = intercept[LlmError](await(post(mismatch.pool)(uri, Nil, body)))
    assert(error.getMessage == s"the model endpoint returned status 401: $advice")
    assert(!error.getMessage.contains("STAND-IN-SESSION-TOKEN"))

    // A token early in a body is cut even inside the usual excerpt length
    val early = new LlmStubServer(_ =>
      text("""{"message":"denied, x-amz-security-token:STAND-IN-SESSION-TOKEN"}""", StatusCodes.Forbidden),
    )
    val earlyError = intercept[LlmError](await(post(early.pool)(uri, Nil, body)))
    assert(earlyError.getMessage == """the model endpoint returned status 403: {"message":"denied, """)
  }

  // Bodies as Bedrock sent them on 2026-11-03 to requests signed ten minutes in the past; neither
  // compat endpoint sent an x-amzn-ErrorType header
  private val staleDetail =
    "Signature expired: 20261103T175831Z is now earlier than 20261103T180331Z (20261103T180831Z - 5 min.)"
  private val anthropicCompatStale =
    s"""{"type":"error","error":{"type":"authentication_error","message":"$staleDetail"}}"""
  private val openAiCompatStale =
    s"""{"error":{"message":"$staleDetail","type":"permission_denied_error","param":null,"code":"access_denied"}}"""
  private val invalidToken =
    """{"type":"error","error":{"type":"authentication_error","message":"The security token included in the request is invalid."}}"""

  private val staleSignatureCases = List(
    ("the Anthropic-compatible endpoint's 401", anthropicCompatStale, StatusCodes.Unauthorized),
    ("the OpenAI-compatible endpoint's 401", openAiCompatStale, StatusCodes.Unauthorized),
    ("a native AWS API's 403", "Signature expired: 20261028T000000Z", StatusCodes.Forbidden),
  )

  staleSignatureCases.foreach { case (name, staleBody, status) =>
    test(s"a stale signature in $name is retried, and the retry is signed anew") {
      val calls = new AtomicInteger(0)
      val stale = new LlmStubServer(_ => if (calls.incrementAndGet() == 1) text(staleBody, status) else json(ok))
      assert(await(post(stale.pool)(uri, Nil, body)) == ok)
      assert(stale.received.size == 2, "re-signing per attempt makes a stale signature the one denial a retry fixes")
    }
  }

  List(StatusCodes.Unauthorized, StatusCodes.Forbidden).foreach { status =>
    test(s"a ${status.intValue} that names no stale signature is final") {
      val denied = new LlmStubServer(_ => text(invalidToken, status))
      val error = intercept[LlmError](await(post(denied.pool)(uri, Nil, body)))
      assert(!error.retryable)
      assert(error.status.contains(status.intValue))
      assert(denied.received.size == 1, "a denial is final, a wrong key or role does not fix itself")
    }
  }

  // A retry signs with the same secret key and the same clock, so these fail the same way every time.
  // Bedrock's OpenAI-compatible 401 to a request signed with a wrong secret key, on 2026-11-17, cut before the
  // canonical request it echoes, which holds the session token. No x-amzn-ErrorType header came with it.
  private val bedrockSignatureMismatch =
    """{"error":{"message":"The request signature we calculated does not match the signature you provided. """ +
    """Check your AWS Secret Access Key and signing method. Consult the service documentation for details.",""" +
    """"type":"permission_denied_error","param":null,"code":"access_denied"}}"""
  // Shaped like AWS's JSON error bodies, not captured: Bedrock sends the type only in a header
  private val signatureMismatch =
    """{"__type":"InvalidSignatureException","message":"The request signature we calculated does not match the """ +
    """signature you provided. Check your AWS Secret Access Key and signing method."}"""
  private val clockSkew =
    """{"__type":"RequestTimeTooSkewed","message":"The difference between the request time and the current time """ +
    """is too large."}"""

  for {
    (name, deniedBody) <- List(
      "Bedrock's signature mismatch from a wrong secret key" -> bedrockSignatureMismatch,
      "a signature mismatch that names InvalidSignatureException" -> signatureMismatch,
      "clock skew" -> clockSkew,
    )
    status <- List(StatusCodes.Unauthorized, StatusCodes.Forbidden)
  } test(s"a ${status.intValue} for $name is final") {
    val denied = new LlmStubServer(_ => text(deniedBody, status))
    val error = intercept[LlmError](await(post(denied.pool)(uri, Nil, body)))
    assert(!error.retryable)
    assert(denied.received.size == 1, "only a stale signature is retried, a retry cannot fix a wrong key or clock")
  }

  private val viaProxy = profile.copy(proxy = Some(LlmProxy("proxy.corp.example", 3128)))
  private val viaProxyWithCredentials =
    profile.copy(proxy = Some(LlmProxy("proxy.corp.example", 3128, Some(Secret("quine")), Some(Secret("wrong")))))

  /** Pekko's own exception for a refused `CONNECT`, with its own message format. */
  private def proxyAnswers(status: String): ProxyConnectionFailedException =
    ProxyConnectionFailedException(
      s"The HTTP(S) proxy rejected to open a connection to model.test:443 with status code: $status",
    )

  test("a proxy's 407 is final and names the proxy credentials, not the endpoint") {
    val rejecting = new LlmStubServer(_ => throw proxyAnswers("407 Proxy Authentication Required"))
    val error = intercept[LlmError](await(post(rejecting.pool, profile = viaProxyWithCredentials)(uri, Nil, body)))
    assert(
      error.getMessage ==
        "the profile's proxy rejected the proxy credentials (status 407), check proxy.username and proxy.password",
    )
    assert(!error.retryable, "wrong proxy credentials do not fix themselves in a backoff window")
    assert(!error.cannotServe, "a configuration fault surfaces, like a wrong api key")
    assert(error.fault == LlmError.Fault.BadResponse, "an operator must change the config")
    assert(error.status.isEmpty, "the status is the proxy's, not the model endpoint's")
    assert(error.cause.exists(_.isInstanceOf[ProxyConnectionFailedException]))
    assert(rejecting.received.size == 1, "no retry for a credential fault")
  }

  test("a proxy's 407 to a profile with no proxy credentials says to set them") {
    val rejecting = new LlmStubServer(_ => throw proxyAnswers("407 Proxy Authentication Required"))
    val error = intercept[LlmError](await(post(rejecting.pool, profile = viaProxy)(uri, Nil, body)))
    assert(
      error.getMessage ==
        "the profile's proxy rejected the proxy credentials (status 407), set proxy.username and proxy.password",
    )
  }

  test("a proxy's 5xx to CONNECT is retried, since the proxy could not reach the endpoint") {
    val gateway = new LlmStubServer(_ => throw proxyAnswers("502 Bad Gateway"))
    val error = intercept[LlmError](await(post(gateway.pool, profile = viaProxy)(uri, Nil, body)))
    assert(error.getMessage == "the profile's proxy could not open a tunnel to the model endpoint (status 502)")
    assert(error.retryable)
    assert(error.fault == LlmError.Fault.Unavailable)
    assert(gateway.received.size == 3)
  }

  test("a proxy's policy refusal of CONNECT is final") {
    val policy = new LlmStubServer(_ => throw proxyAnswers("403 Forbidden"))
    val error = intercept[LlmError](await(post(policy.pool, profile = viaProxy)(uri, Nil, body)))
    assert(
      error.getMessage ==
        "the profile's proxy refused a tunnel to the model endpoint (status 403), " +
        "check that the proxy allows the model endpoint",
    )
    assert(!error.retryable)
    assert(error.fault == LlmError.Fault.BadResponse)
    assert(policy.received.size == 1)
  }

  test("a failed TCP connect names the proxy under a proxy profile and the endpoint without one") {
    val connectFailed = new StreamTcpException(
      "Tcp command [Connect(proxy.corp.example:3128,None,List(),Some(10 seconds),true)] failed because of " +
      "java.net.ConnectException: Connection refused",
    )
    val proxied = intercept[LlmError](
      await(post(new LlmStubServer(_ => throw connectFailed).pool, profile = viaProxy)(uri, Nil, body)),
    )
    assert(proxied.getMessage == "could not connect to the profile's proxy")
    assert(proxied.retryable)
    assert(proxied.fault == LlmError.Fault.Unavailable)
    val direct = intercept[LlmError](await(post(new LlmStubServer(_ => throw connectFailed).pool)(uri, Nil, body)))
    assert(direct.getMessage == "could not reach the model endpoint (StreamTcpException)")
  }

  test("a real pool whose proxy refuses connections fails with the proxy message") {
    // A port just released by the OS, so nothing listens there
    val closedPort = {
      val socket = new ServerSocket(0)
      try socket.getLocalPort
      finally socket.close()
    }
    val unreachable = profile.copy(
      baseUrl = "https://model.test/v1",
      proxy = Some(LlmProxy("127.0.0.1", closedPort)),
      requestTimeout = 5.seconds,
    )
    val error = intercept[LlmError](
      await(post(LlmHttp.pekkoPool, profile = unreachable)("https://model.test/v1/chat/completions", Nil, body)),
    )
    assert(
      error.getMessage == "could not connect to the profile's proxy",
      "Pekko's text for a failed connect is what tells the proxy apart, so an upgrade that rewords it fails here",
    )
  }

  test("a profile with a proxy builds its pool over the proxy transport; without one it stays direct") {
    var captured: Option[ConnectionPoolSettings] = None
    val capture: LlmHttp.PoolFor = (p, settings) => { captured = Some(settings); LlmStubServer.never(p, settings) }
    post(capture, profile = profile.copy(proxy = Some(LlmProxy("proxy.corp.example", 3128))))
    assert(
      captured.exists(_.connectionSettings.transport != ClientTransport.TCP),
      "an explicit proxy replaces the transport under this profile's pool",
    )
    captured = None
    post(capture)
    assert(captured.exists(_.connectionSettings.transport == ClientTransport.TCP))
  }

  test("a pool that stops leaves the call in flight to the timeout and refuses every later call") {
    val send = post(LlmStubServer.failing(new IllegalStateException("boom")), profile = quick)
    val first = intercept[LlmError](await(send(uri, Nil, body)))
    assert(first.getMessage == "the model endpoint did not answer within 200 milliseconds")
    val second = intercept[LlmError](await(send(uri, Nil, body)))
    assert(second.getMessage == """profile "test-profile" no longer accepts requests, its pool has stopped""")
    assert(!second.retryable)
    assert(second.cannotServe, "a stopped pool means the profile cannot serve the call")
    assert(
      second.fault == LlmError.Fault.BadResponse,
      "the pool is never rebuilt, so only an operator restart clears this",
    )
  }
}
