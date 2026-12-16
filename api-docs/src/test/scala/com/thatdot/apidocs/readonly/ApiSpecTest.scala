package com.thatdot.apidocs.readonly

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.apidocs.readonly.ExampleSpec._

class ApiSpecTest extends AnyFunSuite with Matchers {

  test("operations are grouped by tag, and JSON is the preferred request media type") {
    spec.groups.map(_.name) shouldBe List("Ingest Streams")
    spec.operations.map(_.key) shouldBe List(
      "POST /api/v2/graph/main/ingests",
      "GET /api/v2/graph/main/ingests/{ingestName}",
    )
    createIngest.requestBody.get.contents.map(_.contentType) shouldBe List("application/json", "application/yaml")
  }

  test("alternatives are labelled by title and identified by the discriminator mapping") {
    sourceVariants.labels shouldBe List("File Ingest", "Number Iterator Ingest")
    sourceVariants.discriminatorValues shouldBe List(Some("File"), Some("NumberIterator"))
  }

  test("a discriminator without a mapping takes each alternative's value from its const property") {
    formatVariants.discriminatorValues shouldBe List(Some("Line"), Some("CSV"))
  }
}
