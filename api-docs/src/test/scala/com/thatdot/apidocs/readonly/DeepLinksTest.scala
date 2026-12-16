package com.thatdot.apidocs.readonly

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.apidocs.readonly.ExampleSpec.j

class DeepLinksTest extends AnyFunSuite with Matchers {

  private val spec: ApiSpec = ApiSpec.fromJson(j("""
    {
      "paths": {
        "/ingests": {
          "post": {"operationId": "create-ingest"},
          "get": {}
        },
        "/ingests/{name}": {"get": {}},
        "/shards": {
          "get": {"operationId": "Shard Sizes"},
          "post": {"operationId": "Shard Sizes"}
        }
      }
    }
  """))

  private def operation(key: String): Operation = spec.operations.find(_.key == key).get

  test("an operation is linked to by its id") {
    DeepLinks.hashOf(spec, operation("POST /ingests")) shouldBe "#/operations/create-ingest"
    DeepLinks.hashOf(spec, operation("GET /shards")) shouldBe "#/operations/Shard%20Sizes"
  }

  test("an operation without an id of its own is linked to by its method and path") {
    DeepLinks.hashOf(spec, operation("GET /ingests/{name}")) shouldBe "#/paths/GET/ingests/%7Bname%7D"
    DeepLinks.hashOf(spec, operation("POST /shards")) shouldBe "#/paths/POST/shards"
  }

  test("every operation is found by its own link") {
    spec.operations.map(op => DeepLinks.operationAt(spec, DeepLinks.hashOf(spec, op))) shouldBe
    spec.operations.map(Some(_))
  }

  test("a second fragment is ignored") {
    DeepLinks.operationAt(spec, "#/operations/create-ingest#Query-Parameters") shouldBe Some(operation("POST /ingests"))
  }

  test("a path may be left unencoded") {
    DeepLinks.operationAt(spec, "#/paths/GET/ingests/{name}") shouldBe Some(operation("GET /ingests/{name}"))
  }

  test("a hash that links to no operation finds nothing") {
    DeepLinks.operationAt(spec, "") shouldBe None
    DeepLinks.operationAt(spec, "#/") shouldBe None
    DeepLinks.operationAt(spec, "#create-ingest") shouldBe None
    DeepLinks.operationAt(spec, "#/operations/no-such-operation") shouldBe None
    DeepLinks.operationAt(spec, "#/paths/DELETE/ingests") shouldBe None
    DeepLinks.operationAt(spec, "#/operations/%") shouldBe None
  }
}
