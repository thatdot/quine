package com.thatdot.quine.app.llm

import java.net.URI
import java.time.Clock

import scala.jdk.OptionConverters._

import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import org.apache.pekko.http.scaladsl.model.{HttpEntity, HttpRequest}

import software.amazon.awssdk.http.auth.aws.signer.{AwsV4FamilyHttpSigner, AwsV4HttpSigner}
import software.amazon.awssdk.http.auth.spi.signer.{HttpSigner, SignRequest}
import software.amazon.awssdk.http.{ContentStreamProvider, SdkHttpMethod, SdkHttpRequest}

import com.thatdot.aws.util.AwsOps
import com.thatdot.quine.app.config.AwsSigning

/** AWS SigV4 request signing for profiles with an `aws` block. Signing is orthogonal to the dialects, which
  * never see auth: the dialect renders the request, this signs it, and the pool sends whatever headers it
  * carries.
  */
object SigV4 {

  /** Bedrock's SigV4 service name, the one signed service the completion apis reach. */
  private val serviceName: String = "bedrock"

  /** The headers signing produces; everything else on the signed request came in with it. */
  private val producedHeaders: List[String] =
    List("Authorization", "X-Amz-Date", "X-Amz-Security-Token", "X-Amz-Content-Sha256")

  /** The signing function for one profile. The credentials provider is built once per profile and caches and
    * refreshes internally; the returned function resolves and signs per call, so every attempt carries a
    * fresh `X-Amz-Date` and currently valid credentials. Resolution may block on first use per refresh
    * window (an SSO cache read, an STS call, instance metadata), so callers run it on a dispatcher, not an
    * event loop.
    *
    * @param clock the signing clock, fixed by tests
    */
  def signRequest(aws: AwsSigning, clock: Clock = Clock.systemUTC()): HttpRequest => HttpRequest = {
    val credentials = AwsOps.staticCredentialsProviderV2(aws.credentials)
    val signer = AwsV4HttpSigner.create()
    request => {
      // The signature must cover the exact bytes the pool sends. The entity is strict by construction,
      // [[PostToLlmProfile]] builds it from the rendered body, so those bytes already exist
      val payload: Array[Byte] = request.entity match {
        case HttpEntity.Strict(_, data) => data.toArrayUnsafe()
        case other =>
          throw new IllegalStateException(s"cannot sign a streamed request entity (${other.getClass.getSimpleName})")
      }
      // The request's own headers go under the signature, so the endpoint verifies them too. The profile's
      // User-Agent lives at the connection layer, never on this request, so it is structurally excluded;
      // moving it onto the request would change what gets signed
      val toSign: SdkHttpRequest = {
        val builder = SdkHttpRequest.builder().uri(URI.create(request.uri.toString)).method(SdkHttpMethod.POST)
        request.headers.foreach(header => builder.appendHeader(header.name, header.value))
        builder.build()
      }
      val signed = signer.sign(
        SignRequest
          .builder(credentials.resolveCredentials())
          .request(toSign)
          .payload(ContentStreamProvider.fromByteArray(payload))
          // The properties live on three interfaces; Java statics are not inherited in Scala's view
          .putProperty(AwsV4FamilyHttpSigner.SERVICE_SIGNING_NAME, serviceName)
          .putProperty(AwsV4HttpSigner.REGION_NAME, aws.region.region)
          .putProperty(HttpSigner.SIGNING_CLOCK, clock)
          .build(),
      )
      val auth: List[RawHeader] = producedHeaders.flatMap { name =>
        signed.request().firstMatchingHeader(name).toScala.map(RawHeader(name, _))
      }
      request.withHeaders(request.headers ++ auth)
    }
  }
}
