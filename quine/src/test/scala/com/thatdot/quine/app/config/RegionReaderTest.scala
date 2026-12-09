package com.thatdot.quine.app.config

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite
import pureconfig.ConfigSource
import pureconfig.error.{CannotConvert, ConfigReaderFailures, ConvertFailure}
import software.amazon.awssdk.regions.Region

/** [[PureconfigInstances.regionReader]]: which names it accepts, and what a typo is told. */
class RegionReaderTest extends AnyFunSuite with PureconfigInstances {

  private def read(value: String): Either[ConfigReaderFailures, Region] =
    ConfigSource.string(s"""region = "$value"""").at("region").load[Region]

  /** The `because` text of the one CannotConvert a rejected name produces. */
  private def reason(value: String): String = read(value) match {
    case Left(ConfigReaderFailures(ConvertFailure(CannotConvert(_, "Region", because), _, _))) => because
    case other => fail(s"expected one CannotConvert for $value, got $other")
  }

  private val listedPrefix = "The regions are "

  /** The region list of a message, as the ids it names. */
  private def listed(because: String): List[String] =
    because.substring(because.indexOf(listedPrefix) + listedPrefix.length).split(", ").toList

  test("a region name is accepted in any case") {
    assert(read("us-west-2") == Right(Region.US_WEST_2))
    assert(read("US-WEST-2") == Right(Region.US_WEST_2))
  }

  test("a partition-wide pseudo-region is accepted though the typo message does not list it") {
    assert(read("aws-global") == Right(Region.AWS_GLOBAL))
    val shown = listed(reason("us-west-02"))
    assert(!shown.contains("aws-global"))
    assert(Region.regions.asScala.filter(_.isGlobalRegion).forall(r => !shown.contains(r.id)))
  }

  test("a near miss is told the nearest region, then every region sorted") {
    val because = reason("us-west-02")
    assert(because.startsWith(s"did you mean us-west-2? $listedPrefix"))
    val shown = listed(because)
    assert(shown == shown.sorted, "the list is sorted")
    assert(shown == Region.regions.asScala.filterNot(_.isGlobalRegion).map(_.id).toList.sorted)
    assert(reason("uswest2").startsWith("did you mean us-west-2?"))
  }

  test("a name near no region gets the list without a guess") {
    val because = reason("mars-north-9")
    assert(because.startsWith("expected one of "))
    assert(!because.contains("did you mean"))
  }
}
