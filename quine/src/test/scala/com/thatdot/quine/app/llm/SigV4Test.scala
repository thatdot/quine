package com.thatdot.quine.app.llm

import java.time.{Clock, Instant, ZoneOffset}

import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpMethods, HttpRequest}

import org.scalatest.funsuite.AnyFunSuite

import com.thatdot.aws.model.{AwsCredentials, AwsRegion}
import com.thatdot.common.security.Secret
import com.thatdot.quine.app.config.AwsSigning

/** [[SigV4]]: the signature rides as headers on an otherwise untouched request, and varies with what it covers. */
class SigV4Test extends AnyFunSuite {

  private val clock = Clock.fixed(Instant.parse("2026-10-28T12:00:00Z"), ZoneOffset.UTC)
  private val aws = AwsSigning(AwsRegion("us-west-2"), Some(AwsCredentials(Secret("AKIDEXAMPLE"), Secret("sk"))))
  private val sign = SigV4.signRequest(aws, clock)

  private def request(
    body: String = """{"model":"m"}""",
    headers: List[RawHeader] = List(RawHeader("anthropic-version", "2023-06-01")),
  ): HttpRequest =
    HttpRequest(
      HttpMethods.POST,
      "https://bedrock-runtime.us-west-2.amazonaws.com/anthropic/v1/messages",
      headers,
      HttpEntity(ContentTypes.`application/json`, body),
    )

  private def authorization(signed: HttpRequest): String =
    signed.headers
      .collectFirst { case h if h.name == "Authorization" => h.value }
      .getOrElse(fail("no Authorization header on the signed request"))

  private def signature(signed: HttpRequest): String = authorization(signed).split("Signature=").last

  test("signing adds the auth headers over the request's own, and touches nothing else") {
    val original = request()
    val signed = sign(original)
    val auth = authorization(signed)
    assert(
      auth.startsWith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261028/us-west-2/bedrock/aws4_request"),
      "the credential scope names the signing date, region, and the bedrock service",
    )
    assert(
      auth.contains("anthropic-version") && auth.contains("host"),
      "the request's own headers are under the signature, so the endpoint verifies them too",
    )
    assert(signature(signed).matches("[0-9a-f]{64}"))
    assert(signed.headers.exists(h => h.name == "X-Amz-Date" && h.value == "20261028T120000Z"))
    assert(signed.entity == original.entity, "the signature covers the body, it never changes it")
    assert(
      original.headers.forall(_.name != "Authorization"),
      "the input request is untouched, so every retry signs the original, not a signed signed request",
    )
  }

  test("the signature is a function of its inputs: body, headers, and clock each change it") {
    assert(signature(sign(request())) == signature(sign(request())))
    assert(signature(sign(request())) != signature(sign(request(body = """{"model":"other"}"""))))
    assert(signature(sign(request())) != signature(sign(request(headers = Nil))))
    val later = SigV4.signRequest(aws, Clock.fixed(Instant.parse("2026-10-28T12:00:01Z"), ZoneOffset.UTC))
    assert(signature(sign(request())) != signature(later(request())), "a re-signed retry carries a fresh signature")
  }
}
