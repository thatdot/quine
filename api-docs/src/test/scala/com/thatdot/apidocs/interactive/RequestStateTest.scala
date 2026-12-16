package com.thatdot.apidocs.interactive

import io.circe.Json
import io.circe.parser.parse
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.apidocs.readonly.ApiSpec
import com.thatdot.apidocs.readonly.ExampleSpec._

class RequestStateTest extends AnyFunSuite with Matchers {

  test("the generated sample has required properties only, empty strings, and the first alternative") {
    JsonValues.sample(spec.root, ingestSchema, Nil, (_, _) => 0) shouldBe j("""
      {"name": "", "source": {"type": "File", "format": {"type": "Line"}, "path": ""}, "query": ""}
    """)
  }

  test("matchVariant reads the discriminator from a value") {
    JsonValues.matchVariant(spec.root, sourceVariants, j("""{"type": "NumberIterator"}""")) shouldBe Some(1)
    JsonValues.matchVariant(spec.root, sourceVariants, j("""{"type": "Kafka"}""")) shouldBe None
  }

  test("the Try it body starts from the JSON example") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    parse(state.bodyText.now()) shouldBe Right(
      j("""{"name": "numbers", "source": {"type": "NumberIterator", "startOffset": 0}, "query": "RETURN 1"}"""),
    )
  }

  test("picking a source alternative rewrites only the source in the body") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set("""{"name": "mine", "source": {"type": "NumberIterator"}, "query": "MATCH (n) RETURN n"}""")
    state.body.select(List("source"), sourceVariants, 0)
    parse(state.bodyText.now()) shouldBe Right(j("""
      {"name": "mine", "source": {"type": "File", "format": {"type": "Line"}, "path": ""}, "query": "MATCH (n) RETURN n"}
    """))
  }

  test("picking a nested alternative keeps the enclosing alternative the body already has") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set(
      """{"name": "mine", "source": {"type": "File", "path": "/tmp/x", "format": {"type": "Line"}}, "query": "q"}""",
    )
    val formatPath = List("source", JsonValues.variantStep(0), "format")
    state.body.select(formatPath, formatVariants, 1)
    parse(state.bodyText.now()) shouldBe Right(j("""
      {"name": "mine", "source": {"type": "File", "path": "/tmp/x", "format": {"type": "CSV", "delimiter": ","}}, "query": "q"}
    """))
  }

  test("ticking a missing optional property adds it, creating its parent; unticking removes it") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set("""{"name": "mine", "source": {"type": "NumberIterator"}, "query": "q"}""")
    state.body.toggle(List("onRecordError", "retries"))
    parse(state.bodyText.now()) shouldBe Right(j("""
      {"name": "mine", "source": {"type": "NumberIterator"}, "query": "q", "onRecordError": {"retries": 0}}
    """))
    state.body.toggle(List("onRecordError"))
    parse(state.bodyText.now()) shouldBe Right(
      j("""{"name": "mine", "source": {"type": "NumberIterator"}, "query": "q"}"""),
    )
  }

  test("clicking an allowed value writes it into the body") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set("""{"source": {"type": "File", "format": {"type": "CSV", "delimiter": ","}}}""")
    state.body.setValue(
      List("source", JsonValues.variantStep(0), "format", JsonValues.variantStep(1), "delimiter"),
      Json.fromString(";"),
    )
    parse(state.bodyText.now()) shouldBe Right(
      j("""{"source": {"type": "File", "format": {"type": "CSV", "delimiter": ";"}}}"""),
    )
  }

  test("typing a value under a missing parent creates the parent with its required properties") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set("""{"name": "mine", "query": "q"}""")
    state.body.setValue(List("source", JsonValues.variantStep(0), "path"), Json.fromString("/tmp/data.jsonl"))
    parse(state.bodyText.now()) shouldBe Right(j("""
      {"name": "mine", "query": "q", "source": {"type": "File", "format": {"type": "Line"}, "path": "/tmp/data.jsonl"}}
    """))
    state.body.remove(List("source", JsonValues.variantStep(0), "path"))
    parse(state.bodyText.now()) shouldBe Right(
      j("""{"name": "mine", "query": "q", "source": {"type": "File", "format": {"type": "Line"}}}"""),
    )
  }

  test("array items are appended and removed by index") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set("""{"name": "mine"}""")
    state.body.add(List("tags", JsonValues.indexStep(0)))
    state.body.setValue(List("tags", JsonValues.indexStep(0)), Json.fromString("a"))
    state.body.add(List("tags", JsonValues.indexStep(1)))
    state.body.setValue(List("tags", JsonValues.indexStep(1)), Json.fromString("b"))
    parse(state.bodyText.now()) shouldBe Right(j("""{"name": "mine", "tags": ["a", "b"]}"""))
    state.body.remove(List("tags", JsonValues.indexStep(0)))
    parse(state.bodyText.now()) shouldBe Right(j("""{"name": "mine", "tags": ["b"]}"""))
  }

  test("map entries are added under a new key and removed") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.bodyText.set("""{"name": "mine"}""")
    state.body.add(List("properties", JsonValues.entryStep("group.id")))
    parse(state.bodyText.now()) shouldBe Right(j("""{"name": "mine", "properties": {"group.id": ""}}"""))
    state.body.remove(List("properties", JsonValues.entryStep("group.id")))
    parse(state.bodyText.now()) shouldBe Right(j("""{"name": "mine", "properties": {}}"""))
  }

  test("switching alternatives and back restores the picks made inside them") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    val formatPath = List("source", JsonValues.variantStep(0), "format")
    state.bodyText.set("""{"source": {"type": "File", "path": "", "format": {"type": "Line"}}}""")
    state.body.select(formatPath, formatVariants, 1)
    state.body.select(List("source"), sourceVariants, 1)
    parse(state.bodyText.now()) shouldBe Right(j("""{"source": {"type": "NumberIterator"}}"""))
    state.body.select(List("source"), sourceVariants, 0)
    parse(state.bodyText.now()) shouldBe Right(
      j("""{"source": {"type": "File", "path": "", "format": {"type": "CSV", "delimiter": ","}}}"""),
    )
  }

  test("a pick made inside one alternative does not carry over to another alternative's property of the same name") {
    val state = new RequestState(spec, createIngest, Some("http://localhost:8080"), "API_TOKEN", () => ())
    val picked = List("source", JsonValues.variantStep(0), "format")
    val sameName = List("source", JsonValues.variantStep(1), "format")
    state.bodyText.set("""{"source": {"type": "File", "path": "", "format": {"type": "Line"}}}""")
    state.body.select(picked, formatVariants, 1)
    state.bodyText.set("""{"source": {"type": "NumberIterator"}}""")
    var shown = -1
    state.body.selected(sameName, formatVariants).foreach(shown = _)(new com.raquo.airstream.ownership.ManualOwner)
    shown shouldBe 0
    state.body.selected(picked, formatVariants).foreach(shown = _)(new com.raquo.airstream.ownership.ManualOwner)
    shown shouldBe 1
  }

  test("the request URL substitutes path parameters and leaves unset ones as placeholders") {
    val get = spec.operations.find(_.method == "GET").get
    val state = new RequestState(spec, get, Some("http://localhost:8080"), "API_TOKEN", () => ())
    state.url(Map.empty) shouldBe "http://localhost:8080/api/v2/graph/main/ingests/{ingestName}"
    state.url(Map(("path", "ingestName") -> "a b")) shouldBe "http://localhost:8080/api/v2/graph/main/ingests/a%20b"
  }

  /** Returns the `curl` command for the only operation of the given document. */
  private def curlFor(document: String): String = {
    val documentSpec = ApiSpec.fromJson(j(document))
    val state =
      new RequestState(documentSpec, documentSpec.operations.head, Some("http://localhost:8080"), "API_TOKEN", () => ())
    var command = ""
    state.curl.foreach(command = _)(new com.raquo.airstream.ownership.ManualOwner)
    command
  }

  test("the curl command carries a bearer token for an operation that accepts one") {
    curlFor("""
      {
        "paths": {"/config": {"get": {"security": [{"apiKeyAuth": []}, {"httpAuth": []}]}}},
        "components": {"securitySchemes": {
          "apiKeyAuth": {"type": "apiKey", "name": "_session", "in": "cookie"},
          "httpAuth": {"type": "http", "scheme": "bearer"}
        }}
      }
    """) shouldBe "curl -X GET 'http://localhost:8080/config' \\\n  -H \"Authorization: Bearer $API_TOKEN\""
  }

  test("the curl command carries no token when no bearer scheme applies to the operation") {
    curlFor("""
      {
        "paths": {"/liveness": {"get": {}}},
        "components": {"securitySchemes": {"httpAuth": {"type": "http", "scheme": "bearer"}}}
      }
    """) shouldBe "curl -X GET 'http://localhost:8080/liveness'"
    curlFor("""
      {
        "paths": {"/config": {"get": {"security": [{"apiKeyAuth": []}]}}},
        "components": {"securitySchemes": {"apiKeyAuth": {"type": "apiKey", "name": "_session", "in": "cookie"}}}
      }
    """) shouldBe "curl -X GET 'http://localhost:8080/config'"
    curlFor("""{"paths": {"/config": {"get": {}}}}""") shouldBe "curl -X GET 'http://localhost:8080/config'"
  }

  test("an operation's own security requirements replace the document's") {
    curlFor("""
      {
        "security": [{"httpAuth": []}],
        "paths": {"/config": {"get": {}}},
        "components": {"securitySchemes": {"httpAuth": {"type": "http", "scheme": "bearer"}}}
      }
    """) should include("Authorization: Bearer")
    curlFor("""
      {
        "security": [{"httpAuth": []}],
        "paths": {"/liveness": {"get": {"security": []}}},
        "components": {"securitySchemes": {"httpAuth": {"type": "http", "scheme": "bearer"}}}
      }
    """) should not include "Authorization"
  }
}
