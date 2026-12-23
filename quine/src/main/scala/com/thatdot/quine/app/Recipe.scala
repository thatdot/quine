package com.thatdot.quine.app

import java.io.{File, FileNotFoundException, InputStream}
import java.net.HttpURLConnection.{HTTP_MOVED_PERM, HTTP_MOVED_TEMP, HTTP_NOT_FOUND, HTTP_OK}
import java.net.{
  ConnectException,
  HttpURLConnection,
  MalformedURLException,
  SocketTimeoutException,
  URL,
  URLEncoder,
  UnknownHostException,
}

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Using
import scala.util.control.Exception.catching

import cats.data.{EitherNel, Validated, ValidatedNel}
import cats.implicits._
import endpoints4s.generic.docs
import io.circe
import io.circe.DecodingFailure.Reason.WrongTypeExpectation
import io.circe.Error.showError
import io.circe.generic.extras.Configuration
import io.circe.generic.extras.semiauto._
import io.circe.{Decoder, DecodingFailure, Json}
import org.snakeyaml.engine.v2.api.YamlUnicodeReader

import com.thatdot.api.v2.{ProductSpecific, ProductVersion}
import com.thatdot.common.security.Secret
import com.thatdot.quine.routes.StandingQueryResultOutputUserDef._
import com.thatdot.quine.routes._
import com.thatdot.quine.routes.exts.CirceJsonAnySchema

// ─────────────────────────────────────────────────────────────────────────────
// Recipe: Unified type for V1 and V2 recipes
// ─────────────────────────────────────────────────────────────────────────────

/** Represents either a V1 or V2 recipe */
sealed trait Recipe {
  def version: Int
  def title: String
  def contributor: Option[String]
  def summary: Option[String]
  def description: Option[String]
  def iconImage: Option[String]
}

object Recipe {

  /** V1 recipe wrapper */
  final case class V1(recipe: RecipeV1) extends Recipe {
    def version: Int = recipe.version
    def title: String = recipe.title
    def contributor: Option[String] = recipe.contributor
    def summary: Option[String] = recipe.summary
    def description: Option[String] = recipe.description
    def iconImage: Option[String] = recipe.iconImage
  }

  /** V2 recipe wrapper */
  final case class V2(recipe: RecipeV2.Recipe) extends Recipe {
    def version: Int = recipe.version
    def title: String = recipe.title
    def contributor: Option[String] = recipe.contributor
    def summary: Option[String] = recipe.summary
    def description: Option[String] = recipe.description
    def iconImage: Option[String] = recipe.iconImage
  }

  /** Get a recipe (V1 or V2) by URL, file path, or canonical name, for a product to run */
  def get(recipeIdentifyingString: String, product: ProductVersion): Either[Seq[String], Recipe] =
    RecipeLoader.getAny(recipeIdentifyingString, product)

  /** Get a recipe and apply variable substitutions, for a product to run */
  def getAndSubstitute(
    recipeIdentifyingString: String,
    values: Map[String, String],
    product: ProductVersion,
  ): Either[Seq[String], Recipe] =
    RecipeLoader.getAndSubstituteAny(recipeIdentifyingString, values, product)
}

// ─────────────────────────────────────────────────────────────────────────────
// RecipeLoader: Handles version detection and loading
// ─────────────────────────────────────────────────────────────────────────────

/** Handles loading recipes with version detection */
object RecipeLoader {
  import io.circe.Error.showError

  val recipeFileExtensions: List[String] = List(".json", ".yaml", ".yml")
  private val recipeRedirectServiceUrlPrefix = "https://recipes.quine.io/"
  private val requiredRecipeContentUrlPrefix = "https://raw.githubusercontent.com/thatdot/quine/main/"
  private val recipePagesUrl = "https://quine.io/recipes"

  // A recipe is one small file, so both limits are generous. They are there so that a server which stops
  // answering ends startup with an error instead of holding it forever.
  private val recipeConnectTimeout: FiniteDuration = 10.seconds
  private val recipeReadTimeout: FiniteDuration = 30.seconds

  /** Detect the version from a parsed JSON document */
  def detectVersion(json: Json): Either[String, Int] =
    json.hcursor.downField("version").as[Int].leftMap(_ => "Missing or invalid 'version' field in recipe")

  /** Parse JSON as V1 recipe */
  def parseV1(json: Json): Either[Seq[String], RecipeV1] =
    RecipeV1.fromJson(json).leftMap(_.toList.map(showError.show))

  /** Parse JSON as V2 recipe, refusing anything in it that `product` does not support (see [[ProductSpecific]]) */
  def parseV2(json: Json, product: ProductVersion): Either[Seq[String], RecipeV2.Recipe] =
    RecipeV2.Recipe.decoder
      .decodeAccumulating(json.hcursor)
      .toEither
      .leftMap(_.toList.map(showError.show))
      .flatMap { recipe =>
        ProductSpecific
          .validate(recipe, product)
          .toLeft(recipe)
          .leftMap(refusal => refusal.summary +: refusal.violations.map(v => s"${v.field}: ${v.description}"))
      }

  /** The URL a recipe identifying string names, or None when it is a recipe canonical name:
    * 1. A string that is a valid URL is a URL
    * 2. A string that is not a valid URL and ends with .json, .yaml, or .yml is a local file
    * 3. Any other string is a recipe canonical name
    */
  private[app] def locate(recipeIdentifyingString: String): Option[URL] =
    catching(classOf[MalformedURLException]).opt(new URL(recipeIdentifyingString)).orElse {
      if (recipeFileExtensions.exists(recipeIdentifyingString.toLowerCase.endsWith(_)))
        Some(new File(recipeIdentifyingString).toURI.toURL)
      else None
    }

  /** Sent with a lookup by name, so the recipe service can tell which releases still use it */
  private def userAgent(product: ProductVersion): String = s"Quine/${QuineBuildInfo.version} (${product.slug})"

  private def parseYaml(inStream: InputStream): Either[Seq[String], Json] =
    circe.yaml.v12.Parser.default.parse(new YamlUnicodeReader(inStream)).leftMap(e => Seq(showError.show(e)))

  /** What to tell the user when `server`, the one at `url`, could not be reached or stopped answering */
  private def describeFailure(server: String, url: URL)(e: Throwable): String = {
    val where = s"$server at ${url.getProtocol}://${url.getAuthority}"
    e match {
      case _: SocketTimeoutException => s"${where.capitalize} did not answer in time"
      case _: ConnectException | _: UnknownHostException => s"Could not connect to $where"
      case other => other.toString
    }
  }

  /** Load JSON from a URL */
  def loadJson(url: URL): Either[Seq[String], Json] = loadJson(url, recipeReadTimeout)

  private def loadJson(url: URL, readTimeout: FiniteDuration): Either[Seq[String], Json] = {
    def open(): InputStream = {
      val connection = url.openConnection
      connection.setConnectTimeout(recipeConnectTimeout.toMillis.toInt)
      connection.setReadTimeout(readTimeout.toMillis.toInt)
      connection.getInputStream
    }
    Either
      .catchNonFatal(Using.resource(open())(parseYaml))
      .leftMap {
        case _: FileNotFoundException => Seq(s"Cannot find recipe file at ${url.getFile}")
        case e => Seq(describeFailure("the server", url)(e))
      }
      .flatten
  }

  /** Look a recipe up by canonical name. The recipe service answers in one of these ways:
    *  - 200: the body is the recipe
    *  - 301: the recipe is at the redirect location, which must be under `contentUrlPrefix`
    *  - 404: there is no recipe with this name
    *  - 302: also no recipe with this name. Only the link service that `recipes.quine.io` first pointed at
    *    answers this way, with a redirect to its broken-links page, so this case can go once the name
    *    no longer points at that service
    *
    * The lookup and the fetch a 301 leads to each give up after `readTimeout` without an answer.
    */
  private[app] def loadJsonByName(
    canonicalName: String,
    product: ProductVersion,
    serviceUrlPrefix: String = recipeRedirectServiceUrlPrefix,
    contentUrlPrefix: String = requiredRecipeContentUrlPrefix,
    readTimeout: FiniteDuration = recipeReadTimeout,
  ): Either[Seq[String], Json] = {
    val serviceUrl = new URL(serviceUrlPrefix + URLEncoder.encode(canonicalName, "UTF-8"))
    implicit val releaseableHttpURLConnection: Using.Releasable[HttpURLConnection] =
      (resource: HttpURLConnection) => resource.disconnect()
    Using(serviceUrl.openConnection.asInstanceOf[HttpURLConnection]) { http: HttpURLConnection =>
      http.setInstanceFollowRedirects(false)
      http.setConnectTimeout(recipeConnectTimeout.toMillis.toInt)
      http.setReadTimeout(readTimeout.toMillis.toInt)
      http.setRequestProperty("User-Agent", userAgent(product))
      val location = Option(http.getHeaderField("Location"))
      http.getResponseCode match {
        case HTTP_OK =>
          Using.resource(http.getInputStream)(parseYaml)
        case HTTP_MOVED_PERM =>
          location.filter(_.startsWith(contentUrlPrefix)) match {
            case Some(recipeUrl) => loadJson(new URL(recipeUrl), readTimeout)
            case None => Left(Seq(s"Unexpected redirect URL ${location.getOrElse("(none)")}"))
          }
        case HTTP_MOVED_TEMP | HTTP_NOT_FOUND =>
          Left(Seq(s"Recipe $canonicalName does not exist; please visit $recipePagesUrl"))
        case c @ _ => Left(Seq(s"Unexpected response code $c from URL $serviceUrl"))
      }
    }.toEither.left.map(e => Seq(describeFailure("the recipe service", serviceUrl)(e))).joinRight
  }

  /** Load the JSON of the recipe that a recipe identifying string names (see [[locate]]) */
  def loadRecipeJson(recipeIdentifyingString: String, product: ProductVersion): Either[Seq[String], Json] =
    if (recipeIdentifyingString.trim.isEmpty)
      Left(Seq(s"No recipe was named: give a recipe name, a file or a URL. Recipes are listed at $recipePagesUrl"))
    else
      locate(recipeIdentifyingString).fold(loadJsonByName(recipeIdentifyingString, product))(loadJson(_))

  /** Get a recipe (V1 or V2) with automatic version detection, for a product to run */
  def getAny(recipeIdentifyingString: String, product: ProductVersion): Either[Seq[String], Recipe] =
    for {
      json <- loadRecipeJson(recipeIdentifyingString, product)
      version <- detectVersion(json).leftMap(Seq(_))
      recipe <- version match {
        case 1 =>
          for {
            r <- parseV1(json)
            _ <- RecipeV1.validateRecipeCurrentVersion(r)
          } yield Recipe.V1(r)
        case 2 =>
          parseV2(json, product).map(Recipe.V2(_))
        case other =>
          Left(Seq(s"Unsupported recipe version: $other. Supported versions are 1 and 2."))
      }
    } yield recipe

  /** Get a recipe and apply variable substitutions, for a product to run */
  def getAndSubstituteAny(
    recipeIdentifyingString: String,
    values: Map[String, String],
    product: ProductVersion,
  ): Either[Seq[String], Recipe] =
    for {
      recipe <- getAny(recipeIdentifyingString, product)
      substituted <- recipe match {
        case Recipe.V1(r) =>
          RecipeV1
            .validatedNelToEitherStrings[RecipeV1, RecipeV1.UnboundVariableError](
              RecipeV1.applySubstitutions(r, values),
              e => s"Missing required parameter ${e.name}; use --recipe-value ${e.name}=",
            )
            .map(Recipe.V1(_))
        case Recipe.V2(r) =>
          RecipeV1
            .validatedNelToEitherStrings[RecipeV2.Recipe, RecipeV2.UnboundVariableError](
              RecipeV2.applySubstitutions(r, values),
              e => s"Missing required parameter ${e.name}; use --recipe-value ${e.name}=",
            )
            .map(Recipe.V2(_))
      }
    } yield substituted
}

// ─────────────────────────────────────────────────────────────────────────────
// RecipeV1 (original V1 implementation)
// ─────────────────────────────────────────────────────────────────────────────

@docs("A specification of a Quine Recipe")
final case class RecipeV1(
  @docs("Schema version (only supported value is 1)") version: Int = RecipeV1.currentVersion,
  @docs("Identifies the Recipe but is not necessarily unique") title: String = "RECIPE",
  @docs(
    "URL to social profile of the person or organization responsible for this Recipe",
  ) contributor: Option[String],
  @docs("Brief copy about this Recipe") summary: Option[String],
  @docs("Longer form copy about this Recipe") description: Option[String],
  @docs("URL to image asset for this Recipe") iconImage: Option[String],
  @docs("Ingest Streams that load data into the graph") ingestStreams: List[IngestStreamConfiguration] = List(),
  @docs(
    "Standing Queries that respond to graph updates by computing aggregates and trigger actions",
  ) standingQueries: List[StandingQueryDefinition] = List(),
  @docs("For web UI customization") nodeAppearances: List[UiNodeAppearance] = List(),
  @docs("For web UI customization") quickQueries: List[UiNodeQuickQuery] = List(),
  @docs("For web UI customization") sampleQueries: List[SampleQuery] = List(),
  @docs("Cypher query to be run periodically while Recipe is running") statusQuery: Option[StatusQuery],
) {
  def isVersion(testVersion: Int): Boolean = version == testVersion

  /** Extract all file paths from FileIngest configurations in this recipe */
  def extractFileIngestPaths: List[String] = ingestStreams.collect { case ingest: FileIngest =>
    ingest.path
  }
}

@docs("A Cypher query to be run periodically while Recipe is running")
final case class StatusQuery(cypherQuery: String)

private object RecipeSchema
    extends endpoints4s.circe.JsonSchemas
    with endpoints4s.generic.JsonSchemas
    with IngestSchemas
    with StandingQuerySchemas
    with QueryUiConfigurationSchemas
    with CirceJsonAnySchema {

  implicit lazy val printQuerySchema: Record[StatusQuery] =
    genericRecord[StatusQuery]

}

object RecipeV1 {

  import RecipeSchema._
  implicit def endpointRecordToDecoder[A](implicit record: Record[A]): Decoder[A] = record.decoder

  // This isn't actually used anywhere else, but if we mark it `private` scalac thinks it unused and
  // emits a warning.
  implicit protected val errorOnExtraFieldsJsonConfig: Configuration =
    Configuration.default.withDefaults // To make case class params with default values optional in the JSON
      .withStrictDecoding // To error on unrecognized fields present in the JSON
  implicit val recipeDecoder: Decoder[RecipeV1] = deriveConfiguredDecoder
  //implicit val recipeEncoder: Encoder[RecipeV1] = deriveConfiguredEncoder

  import cats.syntax.option._
  def fromJson(json: Json): EitherNel[circe.Error, RecipeV1] = for {
    _ <- json.asObject toRightNel DecodingFailure(WrongTypeExpectation("object", json), List())
    recipe <- recipeDecoder.decodeAccumulating(json.hcursor).toEither
  } yield recipe

  /** Indicates an error due to a missing recipe variable.
    *
    * TODO: consider adding information here about where the error occurred
    *
    * @param name name of the missing variable
    */
  final case class UnboundVariableError(name: String)

  /** Produces a copy of the Recipe with all tokens substituted with defined values. Only certain
    * predetermined Recipe fields are processed in this way.
    *
    * If a token is undefined, it will be added to the list of failures in the output.
    *
    * @param recipe parsed recipe AST
    * @param values variables that may be substituted
    * @return substituted recipe or all of the substitution errors
    */
  def applySubstitutions(
    recipe: RecipeV1,
    values: Map[String, String],
  ): ValidatedNel[UnboundVariableError, RecipeV1] = {
    // Implicit classes so that .subs can be used below.
    implicit class Subs(s: String) {
      def subs: ValidatedNel[UnboundVariableError, String] = applySubstitution(s, values)
    }
    implicit class SubSecret(s: Secret) {
      import Secret.Unsafe._
      def subs: ValidatedNel[UnboundVariableError, Secret] =
        applySubstitution(s.unsafeValue, values).map(Secret.apply)
    }
    implicit class SubCreds(c: AwsCredentials) {
      def subs: ValidatedNel[UnboundVariableError, AwsCredentials] =
        (
          c.accessKeyId.subs,
          c.secretAccessKey.subs,
        ).mapN(AwsCredentials(_, _))
    }
    implicit class SubRegion(r: AwsRegion) {
      def subs: ValidatedNel[UnboundVariableError, AwsRegion] =
        (r.region.subs).map(AwsRegion(_))
    }

    implicit class SubStandingQueryOutputSubs(soo: StandingQueryResultOutputUserDef) {
      def subs: ValidatedNel[UnboundVariableError, StandingQueryResultOutputUserDef] = soo match {
        case Drop => Validated.valid(Drop)
        case q: InternalQueue => Validated.valid(q)
        case PostToEndpoint(url, parallelism, onlyPositiveMatchData, headers, structure) =>
          (
            url.subs,
            headers.toList.traverse { case (k, v) => v.subs.map(k -> _) }.map(_.toMap),
          ).mapN(PostToEndpoint(_, parallelism, onlyPositiveMatchData, _, structure))
        case WriteToKafka(
              topic,
              bootstrapServers,
              format,
              kafkaProperties,
              sslKeystorePassword,
              sslTruststorePassword,
              sslKeyPassword,
              saslJaasConfig,
              structure,
            ) =>
          (
            topic.subs,
            bootstrapServers.subs,
          ).mapN(
            WriteToKafka(
              _,
              _,
              format,
              kafkaProperties,
              sslKeystorePassword,
              sslTruststorePassword,
              sslKeyPassword,
              saslJaasConfig,
              structure,
            ),
          )
        case WriteToSNS(credentialsOpt, regionOpt, topic, structure) =>
          (
            credentialsOpt.traverse(_.subs),
            regionOpt.traverse(_.subs),
            topic.subs,
          ).mapN(WriteToSNS(_, _, _, structure))
        case PrintToStandardOut(logLevel, logMode, structure) =>
          Validated.valid(PrintToStandardOut(logLevel, logMode, structure))
        case WriteToFile(path, structure) =>
          (
            path.subs
          ).map(WriteToFile(_, structure))
        case PostToSlack(hookUrl, onlyPositiveMatchData, intervalSeconds) =>
          (
            hookUrl.subs
          ).map(PostToSlack(_, onlyPositiveMatchData, intervalSeconds))
        case StandingQueryResultOutputUserDef
              .CypherQuery(query, parameter, parallelism, andThen, allowAllNodeScan, shouldRetry, structure) =>
          (
            query.subs,
            andThen.traverse(_.subs),
          ).mapN(
            StandingQueryResultOutputUserDef.CypherQuery(
              _,
              parameter,
              parallelism,
              _,
              allowAllNodeScan,
              shouldRetry,
              structure,
            ),
          )
        case QuinePatternQuery(query, parameter, parallelism, andThen, structure) =>
          (query.subs, andThen.traverse(_.subs)).mapN(
            StandingQueryResultOutputUserDef.QuinePatternQuery(_, parameter, parallelism, _, structure),
          )
        case WriteToKinesis(
              credentialsOpt,
              regionOpt,
              streamName,
              format,
              kinesisParallelism,
              kinesisMaxBatchSize,
              kinesisMaxRecordsPerSecond,
              kinesisMaxBytesPerSecond,
              structure,
            ) =>
          (
            credentialsOpt.traverse(_.subs),
            regionOpt.traverse(_.subs),
            streamName.subs,
          ).mapN(
            WriteToKinesis(
              _,
              _,
              _,
              format,
              kinesisParallelism,
              kinesisMaxBatchSize,
              kinesisMaxRecordsPerSecond,
              kinesisMaxBytesPerSecond,
              structure,
            ),
          )
      }
    }
    implicit class IngestStreamsConfigurationSubs(soo: IngestStreamConfiguration) {
      def subs: ValidatedNel[UnboundVariableError, IngestStreamConfiguration] = soo match {
        case KafkaIngest(
              format,
              topics,
              parallelism,
              bootstrapServers,
              groupId,
              securityProtocol,
              autoCommitIntervalMs,
              autoOffsetReset,
              kafkaProperties,
              endingOffset,
              maximumPerSecond,
              recordEncodingTypes,
              sslKeystorePassword,
              sslTruststorePassword,
              sslKeyPassword,
              saslJaasConfig,
            ) =>
          (
            bootstrapServers.subs
          ).map(
            KafkaIngest(
              format,
              topics,
              parallelism,
              _,
              groupId,
              securityProtocol,
              autoCommitIntervalMs,
              autoOffsetReset,
              kafkaProperties,
              endingOffset,
              maximumPerSecond,
              recordEncodingTypes,
              sslKeystorePassword,
              sslTruststorePassword,
              sslKeyPassword,
              saslJaasConfig,
            ),
          )
        case KinesisIngest(
              format,
              streamName,
              shardIds,
              parallelism,
              credentials,
              region,
              iteratorType,
              numRetries,
              maximumPerSecond,
              recordEncodingTypes,
            ) =>
          (
            streamName.subs,
            credentials.traverse(_.subs),
            region.traverse(_.subs),
          ).mapN(
            KinesisIngest(
              format,
              _,
              shardIds,
              parallelism,
              _,
              _,
              iteratorType,
              numRetries,
              maximumPerSecond,
              recordEncodingTypes,
            ),
          )
        case KinesisKCLIngest(
              format,
              applicationName,
              kinesisStreamName,
              parallelism,
              credentials,
              region,
              initialPosition,
              numRetries,
              maximumPerSecond,
              recordEncodingTypes,
              schedulerSourceSettings,
              checkpointSettings,
              advancedSettings,
            ) =>
          (
            kinesisStreamName.subs,
            credentials.traverse(_.subs),
            region.traverse(_.subs),
          ).mapN(
            KinesisKCLIngest(
              format,
              applicationName,
              _,
              parallelism,
              _,
              _,
              initialPosition,
              numRetries,
              maximumPerSecond,
              recordEncodingTypes,
              schedulerSourceSettings,
              checkpointSettings,
              advancedSettings,
            ),
          )
        case ServerSentEventsIngest(format, url, parallelism, maximumPerSecond, recordEncodingTypes) =>
          (
            url.subs
          ).map(ServerSentEventsIngest(format, _, parallelism, maximumPerSecond, recordEncodingTypes))
        case SQSIngest(
              format,
              queueUrl,
              readParallelism,
              writeParallelism,
              credentialsOpt,
              regionOpt,
              deleteReadMessages,
              maximumPerSecond,
              recordEncodingTypes,
            ) =>
          (
            queueUrl.subs,
            credentialsOpt.traverse(_.subs),
            regionOpt.traverse(_.subs),
          ).mapN(
            SQSIngest(
              format,
              _,
              readParallelism,
              writeParallelism,
              _,
              _,
              deleteReadMessages,
              maximumPerSecond,
              recordEncodingTypes,
            ),
          )
        case WebsocketSimpleStartupIngest(
              format,
              wsUrl,
              initMessages,
              keepAliveProtocol,
              parallelism,
              encoding,
            ) =>
          (
            wsUrl.subs,
            initMessages.toList.traverse(_.subs),
          ).mapN(
            WebsocketSimpleStartupIngest(
              format,
              _,
              _,
              keepAliveProtocol,
              parallelism,
              encoding,
            ),
          )
        case FileIngest(
              format,
              path,
              encoding,
              parallelism,
              maximumLineSize,
              startAtOffset,
              ingestLimit,
              maximumPerSecond,
              fileIngestMode,
            ) =>
          (
            path.subs
          ).map(
            FileIngest(
              format,
              _,
              encoding,
              parallelism,
              maximumLineSize,
              startAtOffset,
              ingestLimit,
              maximumPerSecond,
              fileIngestMode,
            ),
          )
        case i: S3Ingest => Validated.valid(i)
        case i: StandardInputIngest => Validated.valid(i)
        case i: NumberIteratorIngest => Validated.valid(i)
      }
    }

    // Return a copy of the recipe.
    // Selected fields are token substituted by invoking subs.
    (
      recipe.ingestStreams.traverse(_.subs),
      recipe.standingQueries.traverse(sq =>
        for {
          outputsS <- sq.outputs.toList
            .traverse { case (k, v) => v.subs.map(k -> _) }
            .map(_.toMap)
        } yield sq.copy(outputs = outputsS),
      ),
    ).mapN((iss, sqs) => recipe.copy(ingestStreams = iss, standingQueries = sqs))
  }

  /** Extremely simple token substitution language.
    *
    * If the first character in the input string equals '$', then the string
    * represents a token that is to be substituted.
    *
    * The token's value is read from the values map. If the value is not defined,
    * an error occurs.
    *
    * Internal substitutions are not supported.
    *
    * Double leading '$' characters ("$$") escapes token substitution and is
    * interpreted as a single leading '$'.
    */
  def applySubstitution(input: String, values: Map[String, String]): ValidatedNel[UnboundVariableError, String] =
    if (input.startsWith("$")) {
      val key = input.slice(1, input.length)
      if (input.startsWith("$$"))
        Validated.valid(key)
      else
        values.get(key) toValidNel UnboundVariableError(key)
    } else {
      Validated.valid(input)
    }

  /** Synchronously maps a string that identifies a Recipe to the actual Recipe
    * content as a parsed and validated document.
    *
    * The string is a URL, a local file or a Recipe canonical name: see [[RecipeLoader.locate]].
    * A canonical name is looked up at the recipe service: see [[RecipeLoader.loadJsonByName]].
    *
    * Any errors are converted to a sequence of user-facing messages.
    */
  def get(recipeIdentifyingString: String): Either[Seq[String], RecipeV1] =
    for {
      json <- RecipeLoader.loadRecipeJson(recipeIdentifyingString, ProductVersion.Oss)
      recipe <- fromJson(json).leftMap(_.toList.map(showError.show))
      _ <- validateRecipeCurrentVersion(recipe)
    } yield recipe

  /** Get the Recipe's canonical name if one was used.
    * @return The string value of the canonical recipe name if one was used, or None if a URL or file was
    *         specified directly.
    */
  def getCanonicalName(recipeIdentifyingString: String): Option[String] =
    Some(recipeIdentifyingString).filter(RecipeLoader.locate(_).isEmpty)

  def validateRecipeCurrentVersion(recipe: RecipeV1): Either[Seq[String], RecipeV1] = Either.cond(
    recipe.isVersion(currentVersion),
    recipe,
    Seq(s"Recipe version ${recipe.version} is not supported by this method. Use Recipe.get() for V2 recipes."),
  )

  def validatedNelToEitherStrings[A, E](
    validatedNel: ValidatedNel[E, A],
    showErrors: E => String,
  ): Either[List[String], A] = validatedNel.leftMap(_.toList.map(showErrors)).toEither

  /** Fetch the recipe using the identifying string and then apply substitutions
    *
    * @param recipeIdentifyingString URL, file path, or canonical name of recipe
    * @param values variables for substitution
    * @return either all of the errors, or the parsed and substituted recipe
    */
  def getAndSubstitute(recipeIdentifyingString: String, values: Map[String, String]): Either[Seq[String], RecipeV1] =
    for {
      recipe <- get(recipeIdentifyingString)
      substitutedRecipe <- validatedNelToEitherStrings[RecipeV1, UnboundVariableError](
        applySubstitutions(recipe, values),
        e => s"Missing required parameter ${e.name}; use --recipe-value ${e.name}=",
      )
    } yield substitutedRecipe

  final val currentVersion = 1

}
