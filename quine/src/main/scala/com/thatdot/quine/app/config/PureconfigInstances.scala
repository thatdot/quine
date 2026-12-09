package com.thatdot.quine.app.config

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._

import org.apache.pekko.util.Timeout

import org.apache.commons.text.similarity.LevenshteinDistance
import pureconfig.BasicReaders.stringConfigReader
import pureconfig.error.{CannotConvert, UserValidationFailed}
import pureconfig.generic.ProductHint
import pureconfig.generic.semiauto.{deriveConvert, deriveEnumerationConvert}
import pureconfig.{ConfigConvert, ConfigReader, ConfigWriter}
import software.amazon.awssdk.regions.Region

import com.thatdot.common.logging.Log.{LogConfig, RedactHide, RedactMethod}
import com.thatdot.common.security.Secret
import com.thatdot.quine.persistor.{EventEffectOrder, PersistenceConfig, PersistenceSchedule}
import com.thatdot.quine.util.Config._
import com.thatdot.quine.util.{Host, Port}

/** Collection of implicits for helping implicit resolution of pureconfig schemas
  */
trait PureconfigInstances {

  // Unknown keys should be errors
  implicit def sealedProductHint[T]: ProductHint[T] = ProductHint[T](allowUnknownKeys = false)

  implicit val timeoutConvert: ConfigConvert[Timeout] = ConfigConvert[FiniteDuration].xmap(Timeout(_), _.duration)

  implicit val persistenceScheduleConvert: ConfigConvert[PersistenceSchedule] =
    deriveEnumerationConvert[PersistenceSchedule]

  implicit val effectOrderConvert: ConfigConvert[EventEffectOrder] =
    deriveEnumerationConvert[EventEffectOrder]

  implicit val persistenceConfigConvert: ConfigConvert[PersistenceConfig] = {
    val derived = deriveConvert[PersistenceConfig]
    ConfigConvert.fromReaderAndWriter(
      derived.emap(config => config.invalidReason.toLeft(config).left.map(UserValidationFailed(_))),
      derived,
    )
  }

  // RedactMethod is a sealed trait with only RedactHide case object
  // Uses type discriminator (e.g., redactor { type = redact-hide })
  implicit val redactHideConvert: ConfigConvert[RedactHide.type] = deriveConvert[RedactHide.type]
  implicit val redactMethodConvert: ConfigConvert[RedactMethod] = deriveConvert[RedactMethod]

  implicit val logConfigConvert: ConfigConvert[LogConfig] =
    deriveConvert[LogConfig]

  // Secrets read as plain strings and write as their redacted `toString`, so a dumped config never
  // shows the value. HOCON `${?SOME_ENV_VAR}` substitution is how a key stays out of the file.
  implicit val secretConvert: ConfigConvert[Secret] =
    ConfigConvert[String].xmap(Secret(_), _.toString)

  implicit val symbolConvert: ConfigConvert[Symbol] =
    ConfigConvert[String].xmap(Symbol(_), _.name)

  implicit val hostConvert: ConfigConvert[Host] =
    ConfigConvert[String].xmap(s => Host(replaceHostSpecialValues(s)), _.asString)
  implicit val portConvert: ConfigConvert[Port] =
    ConfigConvert[Int].xmap(i => Port(replacePortSpecialValue(i)), _.asInt)

  private val regions = Region.regions.asScala.map(r => r.id -> r).toMap

  /** The regions a typo message lists, sorted. Partition-wide pseudo-regions such as `aws-global` stay
    * accepted but are not listed, since they name no place an endpoint runs.
    */
  private val listedRegionIds: List[String] = Region.regions.asScala.filterNot(_.isGlobalRegion).map(_.id).toList.sorted

  /** Edits beyond this make a suggestion a guess, not a correction: `us-west-02` and `uswest2` are 1 and 2 away
    * from `us-west-2`.
    */
  private val maxRegionSuggestionDistance = 3

  /** The listed region nearest `id` by edit distance, if one is near enough to be a likely typo. */
  private def nearestRegion(id: String): Option[String] =
    listedRegionIds
      .map(candidate => candidate -> LevenshteinDistance.getDefaultInstance.apply(id, candidate).intValue)
      .minByOption { case (_, distance) => distance }
      .collect { case (candidate, distance) if distance <= maxRegionSuggestionDistance => candidate }

  implicit val regionReader: ConfigReader[Region] = ConfigReader.fromNonEmptyString { s =>
    val id = s.toLowerCase
    regions.get(id) toRight {
      val listed = listedRegionIds.mkString(", ")
      CannotConvert(
        s,
        "Region",
        nearestRegion(id).fold(s"expected one of $listed")(near => s"did you mean $near? The regions are $listed"),
      )
    }
  }
  implicit val regionWriter: ConfigWriter[Region] = ConfigWriter.toString(_.id)
}
