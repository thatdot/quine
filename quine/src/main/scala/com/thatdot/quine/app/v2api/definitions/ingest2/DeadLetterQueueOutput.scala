package com.thatdot.quine.app.v2api.definitions.ingest2

import io.circe.generic.extras.semiauto.{deriveConfiguredDecoder, deriveConfiguredEncoder}
import io.circe.{Decoder, Encoder}
import sttp.tapir.Schema
import sttp.tapir.Schema.annotations.{default, description, title}

import com.thatdot.api.codec.SecretCodecs._
import com.thatdot.api.schema.SecretSchemas._
import com.thatdot.api.v2.TypeDiscriminatorConfig.instances.{circeConfig, tapirConfig}
import com.thatdot.api.v2.outputs.{DestinationSteps, DestinationSteps => Outputs, OutputFormat => OutputFormats}
import com.thatdot.api.v2.{AwsCredentials, AwsRegion, SaslJaasConfig}
import com.thatdot.common.security.Secret
import com.thatdot.quine.app.v2api.definitions.ingest2.OutputFormat.JSON

sealed trait DeadLetterQueueOutput

object DeadLetterQueueOutput {
  import com.thatdot.quine.app.util.StringOps.syntax._

  @title("POST to HTTP[S] Webhook")
  @description("Makes an HTTP[S] POST for each message.")
  final case class HttpEndpoint(
    url: String,
    @default(8)
    parallelism: Int = 8,
    @description(DestinationSteps.HttpEndpoint.propertyDescriptionForHeaders)
    @default(DestinationSteps.HttpEndpoint.propertyDefaultValueForHeaders)
    headers: Map[String, Secret] = DestinationSteps.HttpEndpoint.propertyDefaultValueForHeaders,
    @default(JSON())
    outputFormat: JSON = JSON(),
  ) extends DeadLetterQueueOutput

  @title("Write JSON to File")
  @description("Writes objects as JSON to the specified file. Does not include additional information.")
  final case class File(
    path: String,
  ) extends DeadLetterQueueOutput

  final case class Kafka(
    topic: String,
    bootstrapServers: String,
    @description("Password for the SSL keystore. Redacted in API responses.")
    sslKeystorePassword: Option[Secret] = None,
    @description("Password for the SSL truststore. Redacted in API responses.")
    sslTruststorePassword: Option[Secret] = None,
    @description("Password for the SSL key. Redacted in API responses.")
    sslKeyPassword: Option[Secret] = None,
    @description("SASL/JAAS configuration for Kafka authentication. Secrets are redacted in API responses.")
    saslJaasConfig: Option[SaslJaasConfig] = None,
    @description(
      """Map of Kafka producer properties.
        |See <https://docs.confluent.io/platform/current/installation/configuration/producer-configs.html>""".asOneLine,
    )
    @default(Map.empty[String, String])
    kafkaProperties: Map[String, String] = Map.empty[String, String],
    outputFormat: OutputFormat,
  ) extends DeadLetterQueueOutput

  @title("Publish to Kinesis Data Stream")
  @description("Publishes each message to the provided Kinesis stream.")
  final case class Kinesis(
    credentials: Option[AwsCredentials],
    region: Option[AwsRegion],
    streamName: String,
    kinesisParallelism: Option[Int],
    kinesisMaxBatchSize: Option[Int],
    kinesisMaxRecordsPerSecond: Option[Int],
    kinesisMaxBytesPerSecond: Option[Int],
    outputFormat: OutputFormat,
  ) extends DeadLetterQueueOutput

  @title("Push to Reactive Stream")
  @description(
    """Pushes each message to a reactive-stream ingest running on another thatDot product.
      |The output connects out to the ingest's endpoint, so any number of reactive-stream outputs
      |may run on the same host and across a cluster. The output sends no credentials, so the
      |ingest's endpoint must accept unauthenticated connections.""".asOneLine,
  )
  final case class ReactiveStream(
    @description(
      "WebSocket URL of the reactive-stream ingest endpoint to push results to.",
    )
    url: String,
    outputFormat: OutputFormat,
  ) extends DeadLetterQueueOutput

  @title("Publish to SNS Topic")
  @description(
    """Publishes an AWS SNS record to the provided topic for each message. To guarantee delivery,
      |writes that fail are retried indefinitely, so confirm the credentials and topic ARN before starting
      |this output. An unfixable error (e.g., an invalid topic ARN or missing credentials) will retry
      |forever without emitting results, which may stop the Standing Query this output is attached to.""".asOneLine,
  )
  final case class SNS(
    credentials: Option[AwsCredentials],
    region: Option[AwsRegion],
    @description("ARN of the topic to publish to.")
    topic: String,
    outputFormat: OutputFormat,
  ) extends DeadLetterQueueOutput

  @title("Log JSON to Console")
  @description("Prints each message as a single-line JSON object to stdout on the Quine server.")
  final case object StandardOut extends DeadLetterQueueOutput

  private def formatMatchesOutput(outputFormat: OutputFormats): OutputFormat = outputFormat match {
    case OutputFormats.JSON => OutputFormat.JSON()
    case OutputFormats.Protobuf(schemaUrl, typeName) =>
      OutputFormat.Protobuf(schemaUrl, typeName)
  }

  /** The intention for this function is to throw warnings for any output format that is not supported
    * as a dead letter queue output.  Please consider whether that really should be the case and update the outputs
    * supported by dead letter queues to match if they start to diverge.
    */
  def dlqMatchesOutputs(outputs: Outputs): DeadLetterQueueOutput = outputs match {

    case DestinationSteps.Drop() =>
      throw new IllegalArgumentException(
        "Drop cannot be used as a Dead-Letter-Queue destination",
      )

    case DestinationSteps.File(path) =>
      DeadLetterQueueOutput.File(path)

    case DestinationSteps.HttpEndpoint(url, parallelism, headers) =>
      DeadLetterQueueOutput.HttpEndpoint(url, parallelism, headers)

    case DestinationSteps.ReactiveStream(url, format) =>
      DeadLetterQueueOutput.ReactiveStream(url, formatMatchesOutput(format))

    case DestinationSteps.StandardOut() =>
      DeadLetterQueueOutput.StandardOut

    case DestinationSteps.Kafka(
          topic,
          bootstrapServers,
          format,
          sslKeystorePassword,
          sslTruststorePassword,
          sslKeyPassword,
          saslJaasConfig,
          kafkaProperties,
        ) =>
      DeadLetterQueueOutput.Kafka(
        topic,
        bootstrapServers,
        sslKeystorePassword,
        sslTruststorePassword,
        sslKeyPassword,
        saslJaasConfig,
        kafkaProperties.view.mapValues(_.s).toMap,
        formatMatchesOutput(format),
      )

    case DestinationSteps.Kinesis(
          credentials,
          region,
          streamName,
          format,
          kinesisParallelism,
          kinesisMaxBatchSize,
          kinesisMaxRecordsPerSecond,
          kinesisMaxBytesPerSecond,
        ) =>
      DeadLetterQueueOutput.Kinesis(
        credentials,
        region,
        streamName,
        kinesisParallelism,
        kinesisMaxBatchSize,
        kinesisMaxRecordsPerSecond,
        kinesisMaxBytesPerSecond,
        formatMatchesOutput(format),
      )

    case DestinationSteps.SNS(credentials, region, topic, format) =>
      DeadLetterQueueOutput.SNS(credentials, region, topic, formatMatchesOutput(format))
  }

  implicit val encoder: Encoder[DeadLetterQueueOutput] = deriveConfiguredEncoder
  implicit val decoder: Decoder[DeadLetterQueueOutput] = deriveConfiguredDecoder
  implicit lazy val schema: Schema[DeadLetterQueueOutput] = Schema.derived

  /** Encoder that preserves credential values for persistence.
    * Requires witness (`import Secret.Unsafe._`) to call.
    */
  def preservingEncoder(implicit ev: Secret.UnsafeAccess): Encoder[DeadLetterQueueOutput] = {
    import com.thatdot.api.codec.SecretCodecs
    // Shadow the redacting encoders (names must match to shadow)
    implicit val secretEncoder: Encoder[Secret] = SecretCodecs.preservingEncoder
    implicit val awsCredentialsEncoder: Encoder[AwsCredentials] = AwsCredentials.preservingEncoder
    implicit val saslJaasConfigEncoder: Encoder[SaslJaasConfig] = SaslJaasConfig.preservingEncoder
    // Derive encoders for subtypes that contain secrets
    implicit val httpEndpointEncoder: Encoder[HttpEndpoint] = deriveConfiguredEncoder
    implicit val kafkaEncoder: Encoder[Kafka] = deriveConfiguredEncoder
    implicit val kinesisEncoder: Encoder[Kinesis] = deriveConfiguredEncoder
    implicit val snsEncoder: Encoder[SNS] = deriveConfiguredEncoder
    deriveConfiguredEncoder
  }
}

@title("Error Output Format")
sealed trait OutputFormat

object OutputFormat {

  case object Bytes extends OutputFormat

  @title("JSON")
  case class JSON(
    @default(false)
    @description("Should extra information be included about the cause of a record ending up in the dead letter queue.")
    withInfoEnvelope: Boolean = false,
  ) extends OutputFormat

  object JSON {
    implicit val encoder: Encoder[JSON] = deriveConfiguredEncoder
    implicit val decoder: Decoder[JSON] = deriveConfiguredDecoder
    implicit lazy val schema: Schema[JSON] = Schema.derived
  }

  @title("Protobuf")
  final case class Protobuf(
    @description(
      "URL (or local filename) of the Protobuf .desc file to load that contains the desired typeName to serialize to",
    )
    schemaUrl: String,
    @description("Message type name to use (from the given .desc file) as the message type.")
    typeName: String,
    @default(false)
    @description("Should extra information be included about the cause of a record ending up in the dead letter queue.")
    withInfoEnvelope: Boolean = false,
  ) extends OutputFormat

  implicit val encoder: Encoder[OutputFormat] = deriveConfiguredEncoder
  implicit val decoder: Decoder[OutputFormat] = deriveConfiguredDecoder
  implicit lazy val schema: Schema[OutputFormat] = Schema.derived
}

case class DeadLetterQueueSettings(
  @description("The list of dead letter queue destinations to send failing records to.")
  destinations: List[DeadLetterQueueOutput] = Nil,
)

object DeadLetterQueueSettings {
  implicit val encoder: Encoder[DeadLetterQueueSettings] = deriveConfiguredEncoder
  implicit val decoder: Decoder[DeadLetterQueueSettings] = deriveConfiguredDecoder
  implicit lazy val schema: Schema[DeadLetterQueueSettings] = Schema.derived

  /** Encoder that preserves credential values for persistence.
    * Requires witness (`import Secret.Unsafe._`) to call.
    */
  def preservingEncoder(implicit ev: Secret.UnsafeAccess): Encoder[DeadLetterQueueSettings] = {
    // Use preserving encoder for destinations that may contain secrets
    implicit val deadLetterQueueOutputEncoder: Encoder[DeadLetterQueueOutput] =
      DeadLetterQueueOutput.preservingEncoder
    deriveConfiguredEncoder
  }
}
