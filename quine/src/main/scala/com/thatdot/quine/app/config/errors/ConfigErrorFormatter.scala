package com.thatdot.quine.app.config.errors

import cats.data.NonEmptyList
import pureconfig.error.{
  ConfigReaderFailure,
  ConfigReaderFailures,
  ConvertFailure,
  FailureReason,
  KeyNotFound,
  UnknownKey,
}

/** Configuration for error message formatting */
final case class ErrorFormatterConfig(
  expectedRootKey: String,
  productName: String,
  requiredFields: Set[String],
  docsUrl: String,
)

object ErrorFormatterConfig {

  /** Format configuration errors with automatically detected startup context */
  def formatErrors(config: ErrorFormatterConfig, failures: ConfigReaderFailures): String = {
    val cpEntries = sys.props.get("java.class.path").getOrElse("").split(java.io.File.pathSeparator)
    val jarPathHint = cpEntries match {
      case Array(single) if single.endsWith(".jar") && !single.contains("sbt-launch") => Some(single)
      case _ => None
    }
    val context = StartupContext(
      configFile = sys.props.get("config.file"),
      jarPathHint = jarPathHint,
    )
    new ConfigErrorFormatter(config, context).messageFor(failures)
  }
}

sealed trait ConfigError {
  def format(config: ErrorFormatterConfig, context: StartupContext): String
}

object ConfigError {
  case object MissingRootBlock extends ConfigError {
    override def format(config: ErrorFormatterConfig, context: StartupContext): String = {
      val basicMessage =
        s"""Configuration error: Missing '${config.expectedRootKey}' configuration block.
           |
           |${config.productName} requires all configuration to be nested under a '${config.expectedRootKey}' block.""".stripMargin

      val guidance = context match {
        case StartupContext(Some(file), _) =>
          s"""
             |Configuration file: $file
             |
             |Ensure it has the correct structure:
             |  ${config.expectedRootKey} {
             |    # your configuration here
             |  }""".stripMargin

        case StartupContext(None, Some(_)) =>
          s"""
             |Running from JAR without a config file.
             |
             |You must either:
             |  1. Provide a config file: -Dconfig.file=<path-to-config.conf>
             |  2. Set required properties: -D${config.expectedRootKey}.license-key=<your-key>""".stripMargin

        case StartupContext(None, None) =>
          s"""
             |Provide configuration via:
             |  1. application.conf in your classpath
             |  2. System properties: -D${config.expectedRootKey}.license-key=<your-key>
             |  3. Config file: -Dconfig.file=<path-to-config.conf>""".stripMargin
      }

      basicMessage + guidance + s"\n\nFor more details, see: ${config.docsUrl}"
    }
  }

  final case class MissingRequiredField(fieldName: String) extends ConfigError {
    override def format(config: ErrorFormatterConfig, context: StartupContext): String = {
      val kebabFieldName = toKebabCase(fieldName)
      val jar = context.jarPathHint.getOrElse(
        "<" + config.productName.toLowerCase.replace(' ', '-') + ".jar>",
      )
      val configFileGuidance = context.configFile match {
        case Some(file) =>
          s"""Add it to your configuration file ($file):
             |  ${config.expectedRootKey} {
             |    $kebabFieldName = "<your-value>"
             |  }""".stripMargin
        case None =>
          s"""Create a configuration file (e.g., ${config.expectedRootKey}.conf) with the following:
             |  ${config.expectedRootKey} {
             |    $kebabFieldName = "<your-value>"
             |  }
             |
             |Then start ${config.productName} with:
             |  java -Dconfig.file=${config.expectedRootKey}.conf -jar $jar""".stripMargin
      }

      s"""Configuration error: Missing required '$kebabFieldName'.
         |
         |${config.productName} requires a valid $kebabFieldName to start.
         |
         |$configFileGuidance
         |
         |Or pass it to Java as a system property. For example:
         |  java -D${config.expectedRootKey}.$kebabFieldName=<your-value> -jar $jar
         |
         |For more details, see: ${config.docsUrl}""".stripMargin
    }
  }

  final case class Invalid(path: String, found: String, expected: Set[String]) extends ConfigError {
    override def format(config: ErrorFormatterConfig, context: StartupContext): String = {
      val pathDisplay = if (path.isEmpty) "root" else s"'$path'"
      val expectedDisplay = if (expected.size == 1) expected.head else expected.mkString(" or ")

      s"""Configuration error: Invalid type at $pathDisplay.
         |
         |Expected: $expectedDisplay
         |Found: $found
         |${contextGuidance(context, config)}""".stripMargin
    }
  }

  final case class UnknownConfigKey(path: String, key: String) extends ConfigError {
    override def format(config: ErrorFormatterConfig, context: StartupContext): String = {
      val fullPath = if (path.isEmpty) key else s"$path.$key"
      val location = if (path.isEmpty) "at the configuration root" else s"inside the '$path' block"

      s"""Configuration error: Unknown configuration key '$fullPath'.
         |
         |'$key' is not recognized by ${config.productName} $location.
         |This may be a typo, or a key intended for a different product or edition.
         |Check the documentation for valid configuration keys.
         |${contextGuidance(context, config)}""".stripMargin
    }
  }

  /** A key missing below the root, other than a required field: the path names the block, and the
    * candidates are keys present there that look like misspellings of it.
    */
  final case class MissingKey(path: String, candidates: Set[String]) extends ConfigError {
    override def format(config: ErrorFormatterConfig, context: StartupContext): String = {
      val misspelled =
        if (candidates.isEmpty) ""
        else
          "\nThe block has a similar key, possibly misspelled: " + candidates.toList.sorted.mkString("'", "', '", "'")
      s"""Configuration error: Missing key '$path'.$misspelled
         |${contextGuidance(context, config)}""".stripMargin
    }
  }

  /** Unclassified error - we couldn't parse/classify this failure.
    * Retains original failure for debugging.
    */
  final case class UnclassifiedError(
    description: String,
    originalFailure: Option[ConfigReaderFailure] = None,
  ) extends ConfigError {
    override def format(config: ErrorFormatterConfig, context: StartupContext): String =
      description + "\n" + contextGuidance(context, config)
  }

  private def contextGuidance(
    context: StartupContext,
    config: ErrorFormatterConfig,
  ): String = context.configFile match {
    case Some(file) => s"\nConfiguration file: $file\nSee: ${config.docsUrl}"
    case None => s"\nSee: ${config.docsUrl}"
  }

  private[errors] def toKebabCase(camelCase: String): String =
    camelCase.replaceAll("([a-z])([A-Z])", "$1-$2").toLowerCase
}

/** Context about how the app was started
  * @param jarPathHint the file path of the Quine/Novelty JAR as determined from
  *        the classpath, or None if running a different way (e.g., via sbt).
  */
final case class StartupContext(
  configFile: Option[String],
  jarPathHint: Option[String],
)

/** Formats config errors with context. */
class ConfigErrorFormatter(
  config: ErrorFormatterConfig,
  context: StartupContext,
) {

  /** Generate user-friendly error message for all configuration failures.
    * Processes each failure individually and combines them intelligently.
    */
  def messageFor(failures: ConfigReaderFailures): String = {
    // ConfigReaderFailures is guaranteed non-empty by PureConfig
    val errorTypes = NonEmptyList.fromListUnsafe(failures.toList.map(classifyFailure))
    combineMessages(errorTypes)
  }

  private def combineMessages(errorTypes: NonEmptyList[ConfigError]): String =
    errorTypes match {
      case NonEmptyList(single, Nil) =>
        single.format(config, context)

      case multiple =>
        val header = s"Found ${multiple.size} configuration errors:\n"
        val formattedErrors = multiple.toList.zipWithIndex.map { case (error, idx) =>
          s"${idx + 1}. ${error.format(config, context)}"
        }
        header + formattedErrors.mkString("\n\n")
    }

  private def classifyFailure(failure: ConfigReaderFailure): ConfigError =
    failure match {
      case ConvertFailure(UnknownKey(key), _, path) =>
        // pureconfig's path is the full dotted path to the unknown key
        // (e.g. "quine.dumpConfig"); the leaf already matches `key`, so
        // strip it off to produce the parent block path.
        val parentPath = path.lastIndexOf('.') match {
          case -1 => ""
          case i => path.substring(0, i)
        }
        ConfigError.UnknownConfigKey(parentPath, key)

      case ConvertFailure(reason, _, path) if path.isEmpty && isKeyNotFound(reason, config.expectedRootKey) =>
        ConfigError.MissingRootBlock

      case ConvertFailure(reason, _, path) =>
        config.requiredFields
          .collectFirst {
            case fieldName if isKeyNotFound(reason, ConfigError.toKebabCase(fieldName)) =>
              ConfigError.MissingRequiredField(fieldName)
          }
          .getOrElse(ConfigErrorFormatter.classifyUnknownFailure(reason, path))

      case other =>
        ConfigError.UnclassifiedError(other.description, Some(other))
    }

  private def isKeyNotFound(reason: FailureReason, expectedKey: String): Boolean = {
    val desc = reason.description
    // Match exact key or parent keys (e.g., "thatdot" when expecting "thatdot.novelty")
    desc.contains(s"Key not found: '$expectedKey'") ||
    expectedKey.split('.').exists(part => desc.contains(s"Key not found: '$part'"))
  }
}

object ConfigErrorFormatter {

  /** Classify failures that don't match known patterns.
    * Parses the failure reason description and maps to appropriate ConfigError types. A failure the
    * description cannot classify keeps its path, since a reason such as a validation message names only
    * the key, not which block it is in: with several LLM profiles, `proxy.port must be a port number`
    * alone does not say which profile to fix.
    */
  private def classifyUnknownFailure(reason: FailureReason, path: String): ConfigError = {
    val desc = reason.description
    lazy val unclassified = ConfigError.UnclassifiedError(located(path, desc), None)

    reason match {
      // pureconfig reports a missing key at the path of the block that lacks it
      case KeyNotFound(key, candidates) =>
        ConfigError.MissingKey(if (path.isEmpty) key else s"$path.$key", candidates)
      case _ if desc.contains("Expected type") || desc.contains("Wrong type") =>
        val result = for {
          found <- extractBetween(desc, "Found ", " ").orElse(extractBetween(desc, "found ", " "))
          expected <- extractBetween(desc, "Expected type ", ".")
        } yield ConfigError.Invalid(path, found, Set(expected))

        result.getOrElse(unclassified)
      case _ => unclassified
    }
  }

  /** The description, prefixed with where in the configuration it applies when that is known. */
  private def located(path: String, description: String): String =
    if (path.isEmpty) description else s"Configuration error at '$path': $description"

  /** Extract text between two markers (helper for parsing descriptions)
    * Returns None if start marker not found, Some(text) otherwise.
    */
  private def extractBetween(text: String, start: String, end: String): Option[String] =
    for {
      startIdx <- Option.when(text.contains(start))(text.indexOf(start))
      afterStart = text.substring(startIdx + start.length)
      endIdx = afterStart.indexOf(end)
      result = if (endIdx >= 0) afterStart.substring(0, endIdx) else afterStart
    } yield result
}
