package com.thatdot.quine.webapp.components.streams

import com.raquo.laminar.api.L._
import io.circe.Json
import org.scalajs.dom
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.quine.openapi.{OpenApiParser, ParsedSpec, UiHintsSource}
import com.thatdot.quine.webapp.openapi.FormUiHints

/** The `allowEmpty` hint, through the renderer itself rather than the hint table.
  *
  * A required `minItems: 1` array normally opens with a seeded box and a required `*`. With the
  * hint the background-query forms rely on, it must open empty and unstarred — otherwise their
  * submit-time `Drop` default and "No destination set" note never apply. Each case is paired with
  * the same schema rendered without hints, so a renderer that ignores the hint fails here.
  */
class SchemaFormRendererAllowEmptyTest extends AnyFunSuite with Matchers with OptionValues {

  /** `BackgroundQueryDef`, trimmed to the field under test, so the real `FormUiHints` apply. */
  private val specJson =
    """{
      |  "openapi": "3.1.0",
      |  "info": {"title": "t", "version": "1"},
      |  "paths": {},
      |  "components": {"schemas": {
      |    "BackgroundQueryDef": {
      |      "title": "BackgroundQueryDef",
      |      "type": "object",
      |      "required": ["destinations"],
      |      "properties": {
      |        "destinations": {"type": "array", "minItems": 1,
      |          "items": {"$ref": "#/components/schemas/QuineDestinationSteps"}}
      |      }
      |    },
      |    "QuineDestinationSteps": {
      |      "title": "QuineDestinationSteps",
      |      "oneOf": [
      |        {"$ref": "#/components/schemas/Drop"},
      |        {"$ref": "#/components/schemas/Kafka"}
      |      ],
      |      "discriminator": {"propertyName": "type",
      |        "mapping": {"Drop": "#/components/schemas/Drop", "Kafka": "#/components/schemas/Kafka"}}
      |    },
      |    "Drop": {"title": "Drop", "type": "object", "properties": {"type": {"type": "string"}}},
      |    "Kafka": {"title": "Kafka", "type": "object", "required": ["topic"],
      |      "properties": {"topic": {"type": "string"}, "type": {"type": "string"}}}
      |  }}
      |}""".stripMargin

  private val baseSpec: ParsedSpec = OpenApiParser.parse(specJson).toOption.value

  /** Render the form, mounted so its dynamic children exist, and capture its state and the
    * destinations label.
    */
  private def renderWith(hints: UiHintsSource): SchemaFormRendererAllowEmptyTest.Rendered = {
    val spec = baseSpec.copy(hints = hints)
    val schema = OpenApiParser.resolveNode(spec.schemas("BackgroundQueryDef"), spec.schemas)
    val formState = Var(Json.obj())
    val container = dom.document.createElement("div")
    dom.document.body.appendChild(container)
    val root = render(
      container,
      SchemaFormRenderer
        .render(
          schema,
          spec,
          Nil,
          formState,
          EmbeddedEditorConfig(qpEnabled = false, serverUrl = None),
          isRequired = true,
        ),
    )
    try {
      val labels = container.querySelectorAll("label")
      val label = (0 until labels.length).map(labels(_)).find(_.textContent.startsWith("Destinations")).value
      SchemaFormRendererAllowEmptyTest.Rendered(formState.now(), label)
    } finally {
      root.unmount()
      val _ = dom.document.body.removeChild(container)
    }
  }

  private def destinationsIn(state: Json): Option[Vector[Json]] =
    state.hcursor.downField("destinations").focus.flatMap(_.asArray)

  private def isStarred(label: dom.Element): Boolean = label.querySelector(".text-danger") != null

  test("without the hint, a required minItems array opens with a seeded box and a required star") {
    val rendered = renderWith(UiHintsSource.empty)
    destinationsIn(rendered.state).value should have size 1
    isStarred(rendered.destinationsLabel) shouldBe true
  }

  test("with the hint, the background-query destinations open empty") {
    destinationsIn(renderWith(FormUiHints.source).state).getOrElse(Vector.empty) shouldBe empty
  }

  test("with the hint, the background-query destinations aren't marked required") {
    isStarred(renderWith(FormUiHints.source).destinationsLabel) shouldBe false
  }
}

object SchemaFormRendererAllowEmptyTest {
  final private case class Rendered(state: Json, destinationsLabel: dom.Element)
}
