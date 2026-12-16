package com.thatdot.apidocs.interactive

import com.raquo.laminar.api.L._
import io.circe.Json

import com.thatdot.apidocs.readonly.JsonSchemas
import com.thatdot.apidocs.readonly.SchemaDocs._

/** Displays a JSON value, such as a received response, laid out by the schema that describes it, with
  * each part of the value beside the documentation of that part. Each `oneOf` / `anyOf` shows the
  * alternative that the value matches.
  */
object ValueView {

  /** Given a schema (from the document `root`) and a value that it describes, returns the value's display. */
  def apply(root: Json, schema: Json, value: Json): HtmlElement =
    div(cls := "api-docs-schema", body(root, schema, value, 0, 0, showDescription = true))

  /** Renders what goes beneath a property's row: properties, array items, or map entries. */
  private def body(
    root: Json,
    schema: Json,
    value: Json,
    depth: Int,
    level: Int,
    showDescription: Boolean,
  ): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val description = if (showDescription) descriptionOf(res) else None
    if (depth > MaxDepth) tooDeep
    else
      JsonSchemas.variants(root, res) match {
        case Some(v) =>
          val i = JsonValues.matchVariant(root, v, value).getOrElse(0)
          div(
            cls := "api-docs-variants",
            description,
            variantName(v, i),
            body(root, v.options(i), value, depth + 1, level, showDescription = true),
          )
        case None =>
          val props = JsonSchemas.properties(res)
          val mapValues = JsonSchemas.mapValues(res)
          JsonSchemas.typeOf(res) match {
            case Some("array") =>
              div(description, arrayItems(root, JsonSchemas.items(res), value, depth, level))
            case _ if props.isEmpty && mapValues.isEmpty =>
              // A primitive or free-form value. Only the whole value is shown here, since properties
              // show theirs in their own row.
              div(
                description,
                if (depth == 0) div(cls := "api-docs-root-value", inlineValue(res, value))
                else if (JsonSchemas.typeOf(res).contains("object")) note("Any JSON object")
                else emptyNode,
              )
            case _ =>
              // Show only what the value contains: its documented properties, then its map entries or
              // any fields that the schema does not document.
              val required = JsonSchemas.required(res)
              val documented = props.flatMap { case (name, propSchema) =>
                value.hcursor.downField(name).focus.map { v =>
                  property(root, name, propSchema, v, required.contains(name), depth, level)
                }
              }
              val others = value.asObject.toList.flatMap(_.toList).filterNot { case (k, _) => props.exists(_._1 == k) }
              div(
                description,
                if (documented.nonEmpty) div(cls := "api-docs-props", documented) else emptyNode,
                mapValues match {
                  case Some(valueSchema) =>
                    div(
                      cls := "api-docs-collection",
                      others.map { case (k, v) => collectionEntry(root, k, valueSchema, v, depth, level) },
                    )
                  case None if others.nonEmpty =>
                    div(cls := "api-docs-props", others.map { case (k, v) => undocumentedProperty(k, v, level) })
                  case None => emptyNode
                },
              )
          }
      }
  }

  private def property(
    root: Json,
    name: String,
    schema: Json,
    value: Json,
    isRequired: Boolean,
    depth: Int,
    level: Int,
  ): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val expandable = isComplex(root, schema, listsEntries = true)
    // An array of allowed values is not listed beneath the row, so it is shown whole.
    val isArrayOfAllowedValues =
      JsonSchemas.typeOf(res).contains("array") &&
      JsonSchemas.enumValues(JsonSchemas.resolve(root, JsonSchemas.items(res))).nonEmpty
    propertyBox(
      level = level,
      expandable = expandable,
      expanded = Var(depth < 2),
      head = propertyLabel(root, name, schema, isRequired) :+
        (if (isArrayOfAllowedValues) valueSpan(value) else inlineValue(res, value)),
      detail = List(descriptionOf(res)),
      nested = body(root, schema, value, depth + 1, level + 1, showDescription = false),
    )
  }

  private def undocumentedProperty(name: String, value: Json, level: Int): HtmlElement =
    div(
      cls := s"api-docs-prop ${boxClass(level)}",
      div(
        cls := "api-docs-prop-head",
        span(cls := "api-docs-prop-toggle-spacer"),
        span(cls := "api-docs-prop-name", name),
        span(cls := "api-docs-prop-type", "undocumented"),
        span(cls := "api-docs-prop-value", value.noSpaces),
      ),
    )

  private def arrayItems(root: Json, items: Json, value: Json, depth: Int, level: Int): HtmlElement = {
    val values = value.asArray.getOrElse(Vector.empty).toList
    div(
      cls := "api-docs-collection",
      values.zipWithIndex.map { case (v, i) => collectionEntry(root, s"[$i]", items, v, depth, level) },
      if (values.isEmpty) note("(no items)") else emptyNode,
    )
  }

  private def collectionEntry(
    root: Json,
    label: String,
    schema: Json,
    value: Json,
    depth: Int,
    level: Int,
  ): HtmlElement = {
    val complex = isComplex(root, schema, listsEntries = true)
    div(
      cls := s"api-docs-collection-entry ${boxClass(level)}",
      div(
        cls := "api-docs-collection-head",
        span(cls := "api-docs-collection-key", label),
        if (complex) span(cls := "api-docs-prop-type", typeLabel(root, schema))
        else inlineValue(JsonSchemas.resolve(root, schema), value),
      ),
      if (complex)
        div(cls := "api-docs-prop-nested", body(root, schema, value, depth + 1, level + 1, showDescription = false))
      else emptyNode,
    )
  }

  /** The value itself, unless the schema's values are shown by nested rows. */
  private def inlineValue(res: Json, value: Json): Node = {
    val isStructured =
      res.hcursor.downField("oneOf").succeeded || res.hcursor.downField("anyOf").succeeded ||
      JsonSchemas.properties(res).nonEmpty || JsonSchemas.mapValues(res).isDefined ||
      JsonSchemas.typeOf(res).contains("array")
    if (isStructured) emptyNode else valueSpan(value)
  }

  private def valueSpan(value: Json): HtmlElement =
    span(cls := "api-docs-prop-value", cls("is-string") := value.isString, compact(value))
}
