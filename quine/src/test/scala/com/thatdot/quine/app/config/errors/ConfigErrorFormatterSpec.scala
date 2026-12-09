package com.thatdot.quine.app.config.errors

import org.scalacheck.Gen
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks
import pureconfig.ConfigSource
import pureconfig.error._
import software.amazon.awssdk.regions.Region

import com.thatdot.quine.ScalaPrimitiveGenerators
import com.thatdot.quine.app.config.{PureconfigInstances, QuineConfig}

class ConfigErrorFormatterSpec
    extends AnyWordSpec
    with Matchers
    with ScalaCheckPropertyChecks
    with ConfigErrorFormatterGen
    with ConfigErrorFormatterHelpers {

  "ConfigErrorFormatter.messageFor" should {

    "handle missing root block correctly across all contexts and configs" in {
      forAll(errorFormatterConfigGen, startupContextGen) { (config, context) =>
        val formatter = new ConfigErrorFormatter(config, context)
        val failure = createKeyNotFoundFailure(config.expectedRootKey, path = "")
        val failures = ConfigReaderFailures(failure)

        val message = formatter.messageFor(failures)

        // Verify key elements are present in message
        message should include(config.expectedRootKey)
        message should include(config.productName)
        message should include(config.docsUrl)

        // Verify context-specific guidance
        context match {
          case StartupContext(Some(file), _) =>
            message should include(file)
          case StartupContext(None, Some(_)) =>
            message should include("Running from JAR")
          case StartupContext(None, None) =>
            message should include("application.conf")
        }
      }
    }

    "handle missing required fields with proper kebab-case conversion" in {
      forAll(errorFormatterConfigGen.suchThat(_.requiredFields.nonEmpty), startupContextGen) { (config, context) =>
        val formatter = new ConfigErrorFormatter(config, context)
        val field = config.requiredFields.head // Arbitrary for setup. Position doesn't actually matter.
        val kebabField = field.replaceAll("([a-z])([A-Z])", "$1-$2").toLowerCase
        val failure = createKeyNotFoundFailure(kebabField, path = config.expectedRootKey)
        val failures = ConfigReaderFailures(failure)

        val message = formatter.messageFor(failures)

        val defaultJarName = "<" + config.productName.toLowerCase.replace(' ', '-') + ".jar>"
        val jar = context.jarPathHint.getOrElse(defaultJarName)
        val configGuidance = context.configFile match {
          case Some(file) =>
            s"""Add it to your configuration file ($file):
               |  ${config.expectedRootKey} {
               |    $kebabField = "<your-value>"
               |  }""".stripMargin
          case None =>
            s"""Create a configuration file (e.g., ${config.expectedRootKey}.conf) with the following:
               |  ${config.expectedRootKey} {
               |    $kebabField = "<your-value>"
               |  }
               |
               |Then start ${config.productName} with:
               |  java -Dconfig.file=${config.expectedRootKey}.conf -jar $jar""".stripMargin
        }

        message shouldBe
        s"""Configuration error: Missing required '$kebabField'.
           |
           |${config.productName} requires a valid $kebabField to start.
           |
           |$configGuidance
           |
           |Or pass it to Java as a system property. For example:
           |  java -D${config.expectedRootKey}.$kebabField=<your-value> -jar $jar
           |
           |For more details, see: ${config.docsUrl}""".stripMargin
      }
    }

    "handle type mismatches with path and type information" in {
      import ScalaPrimitiveGenerators.Gens.nonEmptyAlphaStr
      forAll(
        errorFormatterConfigGen,
        startupContextGen,
        nonEmptyAlphaStr,
        nonEmptyAlphaStr,
        nonEmptyAlphaStr,
      ) { (config, context, path, foundType, expectedType) =>

        val formatter = new ConfigErrorFormatter(config, context)
        val failure = createTypeMismatchFailure(path, foundType, expectedType)
        val failures = ConfigReaderFailures(failure)

        val message = formatter.messageFor(failures)

        val pathDisplay = if (path.isEmpty) "root" else s"'$path'"
        val contextGuidance = context.configFile match {
          case Some(file) => s"\nConfiguration file: $file\nSee: ${config.docsUrl}"
          case None => s"\nSee: ${config.docsUrl}"
        }

        message shouldBe
        s"""Configuration error: Invalid type at $pathDisplay.
             |
             |Expected: $expectedType
             |Found: $foundType
             |$contextGuidance""".stripMargin
      }
    }

    "handle unknown configuration keys" in {
      import ScalaPrimitiveGenerators.Gens.nonEmptyAlphaStr
      forAll(errorFormatterConfigGen, startupContextGen, nonEmptyAlphaStr, nonEmptyAlphaStr) {
        (config, context, path, unknownKey) =>

          val formatter = new ConfigErrorFormatter(config, context)
          val failure = createUnknownKeyFailure(unknownKey, path)
          val failures = ConfigReaderFailures(failure)

          val message = formatter.messageFor(failures)

          val fullPath = if (path.isEmpty) unknownKey else s"$path.$unknownKey"
          val location = if (path.isEmpty) "at the configuration root" else s"inside the '$path' block"
          val contextGuidance = context.configFile match {
            case Some(file) => s"\nConfiguration file: $file\nSee: ${config.docsUrl}"
            case None => s"\nSee: ${config.docsUrl}"
          }

          message shouldBe
          s"""Configuration error: Unknown configuration key '$fullPath'.
             |
             |'$unknownKey' is not recognized by ${config.productName} $location.
             |This may be a typo, or a key intended for a different product or edition.
             |Check the documentation for valid configuration keys.
             |$contextGuidance""".stripMargin
      }
    }

    "name the unknown key when formatting a real pureconfig failure" in {
      // pureconfig's UnknownKey.description is just "Unknown key.", not
      // "Unknown key '<name>'", so the key has to come from the failure itself.
      // Parsing it back out of the description falls through to
      // UnclassifiedError("Unknown key.", None), printing a bare "Unknown key."
      // with no key, no path, no useful information.
      val failures = ConfigSource
        .string("quine { dumpConfig = yes }")
        .load[QuineConfig]
        .swap
        .getOrElse(fail("Expected pureconfig to reject the unknown key"))

      val config = ErrorFormatterConfig(
        expectedRootKey = "quine",
        productName = "Quine",
        requiredFields = Set.empty,
        docsUrl = "https://quine.io/docs/",
      )
      val formatter = new ConfigErrorFormatter(config, StartupContext(None, None))
      val message = formatter.messageFor(failures)

      message should include("Unknown configuration key 'quine.dumpConfig'")
      message should include("'dumpConfig' is not recognized")
      message should include("inside the 'quine' block")
      // Guard the regression: the bare description must never be the whole message body.
      message should not startWith "Unknown key."
    }

    "name the full path of a validation failure inside a nested block" in {
      // A validation message names only its own key, so with several profiles the path is the one
      // thing that says which profile to fix
      val message = quineFormatter.messageFor(
        loadFailures(
          """quine.llm.profiles {
            |  good { api { type = openai-chat }, base-url = "http://localhost:11434/v1", model = "m" }
            |  bad { api { type = openai-chat }, base-url = "localhost:11434/v1", model = "m" }
            |}""".stripMargin,
        ),
      )
      message should startWith("Configuration error at 'quine.llm.profiles.bad.base-url': base-url must start with")
      message should include("See: https://quine.io/docs/")
    }

    "name the full path of a missing key below the root" in {
      val message = quineFormatter.messageFor(
        loadFailures("""quine.llm.profiles.p { api { type = openai-chat }, base-url = "http://localhost/v1" }"""),
      )
      message should startWith("Configuration error: Missing key 'quine.llm.profiles.p.model'.")
      message should not include "Key not found"
    }

    "suggest a present key that looks like a misspelling of a missing one" in {
      val formatter = new ConfigErrorFormatter(quineFormatterConfig, StartupContext(None, None))
      val failure = ConvertFailure(KeyNotFound("model", Set("modl")), None, "quine.llm.profiles.p")
      formatter.messageFor(ConfigReaderFailures(failure)) shouldBe
      """Configuration error: Missing key 'quine.llm.profiles.p.model'.
        |The block has a similar key, possibly misspelled: 'modl'
        |
        |See: https://quine.io/docs/""".stripMargin
    }

    "name the path of a region typo and suggest the nearest region" in {
      val failures = ConfigSource
        .string("""ingest { region = "us-west-02" }""")
        .at("ingest.region")
        .load[Region](new PureconfigInstances {}.regionReader)
        .swap
        .getOrElse(fail("Expected pureconfig to reject the region"))
      val message = quineFormatter.messageFor(failures)
      message should startWith(
        "Configuration error at 'ingest.region': Cannot convert 'us-west-02' to Region: did you mean us-west-2? " +
        "The regions are af-south-1, ",
      )
    }

    "handle unclassified errors by preserving description" in {
      import ScalaPrimitiveGenerators.Gens.nonEmptyAlphaStr
      forAll(errorFormatterConfigGen, startupContextGen, nonEmptyAlphaStr) { (config, context, errorDesc) =>
        val formatter = new ConfigErrorFormatter(config, context)
        val failure = createGenericFailure(errorDesc)
        val failures = ConfigReaderFailures(failure)

        val message = formatter.messageFor(failures)

        val contextGuidance = context.configFile match {
          case Some(file) => s"\nConfiguration file: $file\nSee: ${config.docsUrl}"
          case None => s"\nSee: ${config.docsUrl}"
        }

        val expectedMessage = errorDesc + "\n" + contextGuidance
        message shouldBe expectedMessage
      }
    }

    "format multiple failures as a numbered list" in {
      forAll(errorFormatterConfigGen, startupContextGen, Gen.choose(2, 5)) { (config, context, failureCount) =>
        val formatter = new ConfigErrorFormatter(config, context)

        // Create diverse failure types
        val failures = (1 to failureCount).map { i =>
          i % 3 match {
            case 0 => createKeyNotFoundFailure(s"field-$i", config.expectedRootKey)
            case 1 => createTypeMismatchFailure(s"path$i", "String", "Int")
            case 2 => createUnknownKeyFailure(s"unknown$i", s"path$i")
          }
        }

        val message = formatter.messageFor(ConfigReaderFailures(failures.head, failures.tail: _*))

        // Verify numbered list format
        message should include(s"Found $failureCount configuration errors:")
        (1 to failureCount).foreach { i =>
          message should include(s"$i.")
        }

        // Verify each error type appears
        failures.foreach {
          case ConvertFailure(reason, _, _) =>
            if (reason.description.contains("Key not found")) {
              val key = reason.description.split("'")(1)
              message should include(key)
            } else if (reason.description.contains("Expected type")) {
              message should include("Invalid type")
            } else if (reason.description.contains("Unknown key")) {
              message should include("Unknown configuration key")
            }
          case _ => // Other failure types
        }
      }
    }

    "handle empty path differently from non-empty path in type mismatches" in {
      forAll(errorFormatterConfigGen, startupContextGen) { (config, context) =>
        val formatter = new ConfigErrorFormatter(config, context)
        val foundType = "String"
        val expectedType = "Int"

        // Test with empty path
        val emptyPathFailure = createTypeMismatchFailure("", foundType, expectedType)
        val emptyPathMessage = formatter.messageFor(ConfigReaderFailures(emptyPathFailure))
        val expectedEmptyPath = context.configFile match {
          case Some(file) =>
            s"""Configuration error: Invalid type at root.
               |
               |Expected: $expectedType
               |Found: $foundType
               |
               |Configuration file: $file
               |See: ${config.docsUrl}""".stripMargin
          case None =>
            s"""Configuration error: Invalid type at root.
               |
               |Expected: $expectedType
               |Found: $foundType
               |
               |See: ${config.docsUrl}""".stripMargin
        }
        emptyPathMessage shouldBe expectedEmptyPath

        // Test with non-empty path
        val testPath = "some.path"
        val nonEmptyPathFailure = createTypeMismatchFailure(testPath, foundType, expectedType)
        val nonEmptyPathMessage = formatter.messageFor(ConfigReaderFailures(nonEmptyPathFailure))
        val expectedNonEmptyPath = context.configFile match {
          case Some(file) =>
            s"""Configuration error: Invalid type at '$testPath'.
               |
               |Expected: $expectedType
               |Found: $foundType
               |
               |Configuration file: $file
               |See: ${config.docsUrl}""".stripMargin
          case None =>
            s"""Configuration error: Invalid type at '$testPath'.
               |
               |Expected: $expectedType
               |Found: $foundType
               |
               |See: ${config.docsUrl}""".stripMargin
        }
        nonEmptyPathMessage shouldBe expectedNonEmptyPath
      }
    }

    "consistently convert camelCase field names to kebab-case" in {
      val camelCaseFields = List("maxRetries", "connectionTimeout", "enableSSL")
      val expectedKebab = List("max-retries", "connection-timeout", "enable-ssl")
      val testRootKey = "test-root"
      val testProductName = "Test Product"
      val testDocsUrl = "https://quine.io/docs/"

      forAll(startupContextGen) { context =>
        camelCaseFields.zip(expectedKebab).foreach { case (camelField, kebabField) =>
          val config = ErrorFormatterConfig(
            expectedRootKey = testRootKey,
            productName = testProductName,
            requiredFields = Set(camelField),
            docsUrl = testDocsUrl,
          )

          val formatter = new ConfigErrorFormatter(config, context)
          val failure = createKeyNotFoundFailure(kebabField, testRootKey)
          val message = formatter.messageFor(ConfigReaderFailures(failure))

          val defaultJarName = "<" + testProductName.toLowerCase.replace(' ', '-') + ".jar>"
          val jar = context.jarPathHint.getOrElse(defaultJarName)
          val configGuidance = context.configFile match {
            case Some(file) =>
              s"""Add it to your configuration file ($file):
                 |  $testRootKey {
                 |    $kebabField = "<your-value>"
                 |  }""".stripMargin
            case None =>
              s"""Create a configuration file (e.g., $testRootKey.conf) with the following:
                 |  $testRootKey {
                 |    $kebabField = "<your-value>"
                 |  }
                 |
                 |Then start $testProductName with:
                 |  java -Dconfig.file=$testRootKey.conf -jar $jar""".stripMargin
          }

          message shouldBe
          s"""Configuration error: Missing required '$kebabField'.
               |
               |$testProductName requires a valid $kebabField to start.
               |
               |$configGuidance
               |
               |Or pass it to Java as a system property. For example:
               |  java -D$testRootKey.$kebabField=<your-value> -jar $jar
               |
               |For more details, see: $testDocsUrl""".stripMargin
        }
      }
    }

    "include all ErrorFormatterConfig fields in appropriate error messages" in {
      forAll(errorFormatterConfigGen, startupContextGen) { (config, context) =>
        val formatter = new ConfigErrorFormatter(config, context)

        // Test missing root block includes all config fields
        val rootFailure = createKeyNotFoundFailure(config.expectedRootKey, "")
        val rootMessage = formatter.messageFor(ConfigReaderFailures(rootFailure))

        rootMessage should include(config.expectedRootKey)
        rootMessage should include(config.productName)
        rootMessage should include(config.docsUrl)

        // Test missing required field includes relevant config fields
        if (config.requiredFields.nonEmpty) {
          val field = config.requiredFields.head
          val kebabField = field.replaceAll("([a-z])([A-Z])", "$1-$2").toLowerCase
          val fieldFailure = createKeyNotFoundFailure(kebabField, config.expectedRootKey)
          val fieldMessage = formatter.messageFor(ConfigReaderFailures(fieldFailure))

          fieldMessage should include(config.productName)
          fieldMessage should include(config.expectedRootKey)
          fieldMessage should include(config.docsUrl)
        }
      }
    }

    "handle all StartupContext variations appropriately" in {
      import ScalaPrimitiveGenerators.Gens.nonEmptyAlphaStr
      forAll(errorFormatterConfigGen, nonEmptyAlphaStr) { (config, confFile) =>
        val formatter1 = new ConfigErrorFormatter(config, StartupContext(None, jarPathHint = None))
        val formatter2 = new ConfigErrorFormatter(config, StartupContext(None, jarPathHint = Some("quine.jar")))
        val formatter3 = new ConfigErrorFormatter(config, StartupContext(Some(confFile), jarPathHint = None))
        val formatter4 =
          new ConfigErrorFormatter(config, StartupContext(Some(confFile), jarPathHint = Some("quine.jar")))

        val failure = createKeyNotFoundFailure(config.expectedRootKey, "")
        val failures = ConfigReaderFailures(failure)

        val message1 = formatter1.messageFor(failures)
        val message2 = formatter2.messageFor(failures)
        val message3 = formatter3.messageFor(failures)
        val message4 = formatter4.messageFor(failures)

        // Verify each context produces different guidance
        message1 should include("application.conf")
        message1 should not include "Running from JAR"

        message2 should include("Running from JAR")
        message2 should include("without a config file")

        message3 should include(confFile)

        message4 should include(confFile)

        // All should include docs URL
        List(message1, message2, message3, message4).foreach(_ should include(config.docsUrl))
      }
    }
  }
}

protected trait ConfigErrorFormatterHelpers {
  val quineFormatterConfig: ErrorFormatterConfig = ErrorFormatterConfig(
    expectedRootKey = "quine",
    productName = "Quine",
    requiredFields = Set.empty,
    docsUrl = "https://quine.io/docs/",
  )

  val quineFormatter: ConfigErrorFormatter = new ConfigErrorFormatter(quineFormatterConfig, StartupContext(None, None))

  /** The failures pureconfig reports loading `hocon` as a [[QuineConfig]], which the test expects to fail. */
  def loadFailures(hocon: String): ConfigReaderFailures =
    ConfigSource.string(hocon).load[QuineConfig].swap.getOrElse(throw new AssertionError(s"expected a failure: $hocon"))

  private def createConvertFailure(desc: String, path: String): ConvertFailure = {
    val reason = new FailureReason {
      override def description: String = desc
    }
    ConvertFailure(reason, None, path)
  }

  def createKeyNotFoundFailure(key: String, path: String): ConvertFailure =
    createConvertFailure(s"Key not found: '$key'", path)

  def createTypeMismatchFailure(
    path: String,
    found: String,
    expected: String,
  ): ConvertFailure =
    createConvertFailure(s"Expected type $expected. found $found at path", path)

  /** Builds a real pureconfig [[UnknownKey]] failure. `path` is the parent
    * block (e.g. "quine"); the full failure path becomes "$path.$key", matching
    * what pureconfig produces when a `ProductHint(allowUnknownKeys = false)`
    * case class encounters an unknown key.
    */
  def createUnknownKeyFailure(key: String, path: String): ConvertFailure = {
    val fullPath = if (path.isEmpty) key else s"$path.$key"
    ConvertFailure(UnknownKey(key), None, fullPath)
  }

  def createGenericFailure(description: String): ConfigReaderFailure =
    createConvertFailure(description, path = "")
}

protected trait ConfigErrorFormatterGen {
  import ScalaPrimitiveGenerators.Gens.nonEmptyAlphaStr

  val genNonEmptyAlphaStrLower: Gen[String] = nonEmptyAlphaStr.map(_.toLowerCase)
  val genNonEmptyAlphaStrNonEmptyList: Gen[List[String]] = Gen.nonEmptyListOf(nonEmptyAlphaStr)

  val kebabCaseStr: Gen[String] = for {
    parts <- genNonEmptyAlphaStrNonEmptyList
  } yield parts.mkString("-")

  val camelCaseStr: Gen[String] = for {
    first <- genNonEmptyAlphaStrLower
    rest <- Gen.listOf(nonEmptyAlphaStr.map(_.capitalize))
  } yield first + rest.mkString

  val urlGen: Gen[String] = for {
    domain <- genNonEmptyAlphaStrLower
    tld <- Gen.oneOf("com", "io", "org", "net")
  } yield s"https://$domain.$tld/"

  val filePathGen: Gen[String] = for {
    segments <- genNonEmptyAlphaStrNonEmptyList
    filename <- nonEmptyAlphaStr
  } yield "/" + segments.mkString("/") + "/" + filename + ".conf"

  val startupContextGen: Gen[StartupContext] = for {
    configFile <- Gen.option(filePathGen)
    jarPathHint <- Gen.option(nonEmptyAlphaStr.map(_ + ".jar"))
  } yield StartupContext(configFile, jarPathHint)

  val errorFormatterConfigGen: Gen[ErrorFormatterConfig] = for {
    expectedRootKey <- kebabCaseStr
    productName <- nonEmptyAlphaStr.map(_.capitalize + " Product")
    requiredFieldCount <- Gen.choose(0, 5)
    requiredFields <- Gen.listOfN(requiredFieldCount, camelCaseStr).map(_.toSet)
    docsUrl <- urlGen
  } yield ErrorFormatterConfig(expectedRootKey, productName, requiredFields, docsUrl)
}
