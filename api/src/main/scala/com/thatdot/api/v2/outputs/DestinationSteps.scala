package com.thatdot.api.v2.outputs

import io.circe.{Decoder, Encoder}

import com.thatdot.api.v2.{AwsCredentials, AwsRegion, SaslJaasConfig}
import com.thatdot.common.security.Secret

/** The ADT for shared result destinations. These correspond to the API types in each product, but only exist
  * for more convenient lowering to an interpreter. It's easier to automatically derive a conversion between
  * structurally identical case classes than to separately write the lowering function that allocates resources
  * for the interpreter.
  *
  * They also provide a place to define metadata for use in Tapir Schema annotations.
  */
sealed trait DestinationSteps

object DestinationSteps {
  val title = "Destination Steps"
  val description = "Steps that transform results on their way to a destination."

  final case class Drop() extends DestinationSteps

  object Drop {
    val title = "Drop"
    val description = "Effectively no destination at all, this does nothing but forget the data sent to it."
  }

  final case class File(
    path: String,
  ) extends DestinationSteps
//      with Format // Return this when prepared to support Protobuf (or more) in File writes

  object File {
    val propertyEncodedExampleForPath = "/temp/results.out"
    val description: String = """Writes each result as a single-line JSON record.
      |For the format of the result, see "Standing Query Result Output".""".stripMargin
    val title = "Write JSON to File"
  }

  final case class HttpEndpoint(
    url: String,
    parallelism: Int = HttpEndpoint.propertyDefaultValueForParallelism,
    headers: Map[String, Secret] = Map.empty,
  ) extends DestinationSteps

  object HttpEndpoint {
    val propertyEncodedExampleForUrl = "https://results.example.com/result-type"
    val propertyDefaultValueForParallelism = 8
    val propertyDefaultValueForHeaders: Map[String, Secret] = Map.empty
    val propertyDescriptionForHeaders =
      "Additional HTTP headers to include in the request. Header values are redacted in API responses."
    val description =
      "Makes an HTTP[S] POST for each result. For the format of the result, see \"Standing Query Result Output\"."
    val title = "POST to HTTP[S] Webhook"
  }

  case class KafkaPropertyValue(s: String) extends AnyVal

  object KafkaPropertyValue {
    import io.circe.syntax.EncoderOps
    import sttp.tapir.Schema

    implicit val encoder: Encoder[KafkaPropertyValue] = Encoder.encodeString.contramap(_.s)
    implicit val decoder: Decoder[KafkaPropertyValue] = Decoder.decodeString.map(KafkaPropertyValue.apply)
    implicit val schema: Schema[KafkaPropertyValue] = Schema.string[KafkaPropertyValue]

    private val exampleKafkaProperties: Map[String, KafkaPropertyValue] = Map(
      "security.protocol" -> KafkaPropertyValue("SSL"),
      "ssl.keystore.type" -> KafkaPropertyValue("PEM"),
      "ssl.keystore.certificate.chain" -> KafkaPropertyValue("/path/to/file/containing/certificate/chain"),
      "ssl.key.password" -> KafkaPropertyValue("private_key_password"),
      "ssl.truststore.type" -> KafkaPropertyValue("PEM"),
      "ssl.truststore.certificates" -> KafkaPropertyValue("/path/to/truststore/certificate"),
    )

    implicit lazy val mapSchema: Schema[Map[String, KafkaPropertyValue]] =
      Schema
        .schemaForMap[KafkaPropertyValue](schema)
        .encodedExample(exampleKafkaProperties.asJson)
  }

  final case class Kafka(
    topic: String,
    bootstrapServers: String,
    format: OutputFormat = Kafka.propertyDefaultValueForFormat,
    sslKeystorePassword: Option[Secret] = None,
    sslTruststorePassword: Option[Secret] = None,
    sslKeyPassword: Option[Secret] = None,
    saslJaasConfig: Option[SaslJaasConfig] = None,
    kafkaProperties: Map[String, KafkaPropertyValue] = Kafka.propertyDefaultValueForKafkaProperties,
  ) extends DestinationSteps
      with Format

  object Kafka {
    val propertyEncodedExampleForBootstrapServers = "kafka.svc.cluster.local:9092"
    val propertyEncodedExampleForTopic = "example-topic"
    val propertyDefaultValueForFormat: OutputFormat = OutputFormat.JSON
    val propertyDefaultValueForKafkaProperties: Map[String, KafkaPropertyValue] = Map.empty
    val propertyDefaultValueEncodedForKafkaProperties: Some[String] = Some("{}")
    val propertyDescriptionForKafkaProperties: String = """Map of Kafka producer properties.
        |See <https://kafka.apache.org/documentation.html#producerconfigs>""".stripMargin
    val description = "Publishes provided data to the specified Apache Kafka topic."

    val title = "Publish to Kafka Topic"
  }

  final case class Kinesis(
    credentials: Option[AwsCredentials],
    region: Option[AwsRegion],
    streamName: String,
    format: OutputFormat = Kinesis.propertyDefaultValueForFormat,
    kinesisParallelism: Option[Int],
    kinesisMaxBatchSize: Option[Int],
    kinesisMaxRecordsPerSecond: Option[Int],
    kinesisMaxBytesPerSecond: Option[Int],
  ) extends DestinationSteps
      with Format

  object Kinesis {
    val propertyEncodedExampleForStreamName = "example-stream"
    val propertyDefaultValueForFormat: OutputFormat = OutputFormat.JSON
    val description = "Publishes provided data to the specified Amazon Kinesis stream."
    val title = "Publish to Kinesis Data Stream"
  }

  final case class ReactiveStream(
    url: String,
    format: OutputFormat,
  ) extends DestinationSteps
      with Format

  object ReactiveStream {
    val propertyDescriptionForUrl: String =
      "WebSocket URL of the reactive-stream ingest endpoint to push results to " +
      "(e.g. \"ws://other-host:8080/api/v2/namespaces/default/ingests/my-ingest/reactive-stream\")."
    val propertyEncodedExampleForUrl: String =
      "ws://other-host:8080/api/v2/namespaces/default/ingests/my-ingest/reactive-stream"
    val description: String =
      """Pushes each result to a reactive-stream ingest running on another thatDot product.
      |The output connects out to the ingest's endpoint, so any number of reactive-stream outputs
      |may run on the same host and across a cluster.
      |The output sends no credentials, so the ingest's endpoint must accept unauthenticated
      |connections.""".stripMargin
    val title = "Push to Reactive Stream"
  }

  final case class SNS(
    credentials: Option[AwsCredentials],
    region: Option[AwsRegion],
    topic: String,
    format: OutputFormat,
  ) extends DestinationSteps
      with Format

  object SNS {
    val propertyEncodedExampleForTopic = "example-topic"
    val propertyDescriptionForTopic = "ARN of the topic to publish to."
    val description: String = """Publishes an AWS SNS record to the provided topic. To guarantee delivery,
      |writes that fail are retried indefinitely, so confirm the credentials and topic ARN before starting
      |this output. An unfixable error (e.g., an invalid topic ARN or missing credentials) will retry
      |forever without emitting results, which may stop the Standing Query this output is attached to.""".stripMargin // Use StringOps#asOneLine when that is accessible
    val title = "Publish to SNS Topic"
  }

  final case class StandardOut() extends DestinationSteps

  object StandardOut {
    val description = "Prints each result as a single-line JSON object to stdout on the application server."
    val title = "Log JSON to Console"
  }

}
