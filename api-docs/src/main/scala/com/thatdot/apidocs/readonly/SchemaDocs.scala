package com.thatdot.apidocs.readonly

import scala.collection.mutable

import com.raquo.laminar.api.L._
import io.circe.Json
import org.scalajs.dom

import com.thatdot.apidocs.readonly.JsonSchemas.Variants

/** Documents a JSON Schema as a nested list of properties, with a menu for every `oneOf` / `anyOf`.
  * Nested object schemas below the first level start collapsed and are only built when expanded, so
  * recursive schemas render safely.
  *
  * Besides the whole rendering ([[apply]]), this object provides the pieces that it is made of, so
  * that other renderings of a schema can be assembled from them.
  */
object SchemaDocs {

  /** How deeply renderings of a schema may nest. */
  val MaxDepth = 20

  /** Given a schema (from the document `root`), returns its documentation. */
  def apply(root: Json, schema: Json): HtmlElement =
    div(cls := "api-docs-schema", body(root, schema, 0, 0, showDescription = true))

  /** Renders what goes beneath a property's row: alternatives, properties, or the schema of array
    * items or map values.
    */
  private def body(root: Json, schema: Json, depth: Int, level: Int, showDescription: Boolean): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val description = if (showDescription) descriptionOf(res) else None
    if (depth > MaxDepth) tooDeep
    else
      JsonSchemas.variants(root, res) match {
        case Some(v) =>
          val selected = Var(0)
          // Each alternative is kept once built, so that it keeps the choices made inside it.
          val built = mutable.Map.empty[Int, HtmlElement]
          div(
            cls := "api-docs-variants",
            description,
            variantMenu(v, selected.signal, selected.writer),
            child <-- selected.signal.map { i =>
              built.getOrElseUpdate(i, body(root, v.options(i), depth + 1, level, showDescription = true))
            },
          )
        case None =>
          val props = JsonSchemas.properties(res)
          val mapValues = JsonSchemas.mapValues(res)
          JsonSchemas.typeOf(res) match {
            case Some("array") =>
              val items = JsonSchemas.items(res)
              div(description, contentsNote(root, "Each item:", items, depth, level))
            case _ if props.isEmpty && mapValues.isEmpty =>
              div(description, if (JsonSchemas.typeOf(res).contains("object")) note("Any JSON object") else emptyNode)
            case _ =>
              val required = JsonSchemas.required(res)
              div(
                description,
                if (props.nonEmpty)
                  div(
                    cls := "api-docs-props",
                    props.map { case (name, propSchema) =>
                      property(root, name, propSchema, required.contains(name), depth, level)
                    },
                  )
                else emptyNode,
                mapValues.map(contentsNote(root, "Each value:", _, depth, level)),
              )
          }
      }
  }

  /** The documentation of an array's items or a map's values, if there is more to it than their type. */
  private def contentsNote(root: Json, label: String, schema: Json, depth: Int, level: Int): Node =
    if (isComplex(root, schema, listsEntries = false))
      div(note(label), body(root, schema, depth + 1, level, showDescription = true))
    else emptyNode

  private def property(
    root: Json,
    name: String,
    schema: Json,
    isRequired: Boolean,
    depth: Int,
    level: Int,
  ): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val allowed = JsonSchemas.allowedValues(root, res)
    propertyBox(
      level = level,
      expandable = isComplex(root, schema, listsEntries = false),
      expanded = Var(depth == 0),
      head = propertyLabel(root, name, schema, isRequired),
      detail = List(
        descriptionOf(res),
        if (allowed.nonEmpty) allowedValuesRow(allowed.map(v => span(cls := "api-docs-enum-chip", compact(v))))
        else emptyNode,
        facts(res),
      ),
      nested = body(root, schema, depth + 1, level + 1, showDescription = false),
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Pieces of a schema's rendering

  def descriptionOf(res: Json): Option[HtmlElement] =
    res.hcursor.get[String]("description").toOption.map(Markdown(_))

  def note(text: String): HtmlElement = div(cls := "api-docs-schema-note", text)

  /** What is shown in place of a schema nested deeper than [[MaxDepth]]. */
  def tooDeep: HtmlElement = note("…")

  /** The classes of a field's box `level` boxes deep. Boxes alternate between two shades of grey. */
  def boxClass(level: Int): String = s"api-docs-box ${if (level % 2 == 0) "is-shade-a" else "is-shade-b"}"

  /** Returns a property's box: a row holding `head`, then `detail`, and, when the box is expandable,
    * `nested`. Clicking the background or the chevron of an expandable box expands or collapses it.
    *
    * @param expanded whether the box is expanded, updated when the user expands or collapses it
    * @param nested   built when the box is first expanded, and kept from then on, so that it keeps
    *                 its state while the box is collapsed
    */
  def propertyBox(
    level: Int,
    expandable: Boolean,
    expanded: Var[Boolean],
    head: List[Modifier[HtmlElement]],
    detail: List[Modifier[HtmlElement]],
    nested: => HtmlElement,
  ): HtmlElement = {
    lazy val builtNested = nested
    div(
      cls := s"api-docs-prop ${boxClass(level)}",
      if (expandable)
        List(
          cls := "is-expandable",
          cls("is-open") <-- expanded.signal,
          inContext { (el: HtmlElement) =>
            onClick.filter(ev => isBackgroundClick(el.ref, ev)) --> (_ => expanded.update(!_))
          },
        )
      else Nil,
      div(
        cls := "api-docs-prop-head",
        if (expandable)
          button(
            cls := "api-docs-prop-toggle",
            title := "Expand or collapse",
            aria.expanded <-- expanded.signal,
            chevronIcon,
          )
        else span(cls := "api-docs-prop-toggle-spacer"),
        head,
      ),
      div(cls := "api-docs-prop-detail", detail),
      if (expandable)
        div(
          cls := "api-docs-prop-nested",
          child <-- expanded.signal.map(if (_) builtNested else emptyNode),
        )
      else emptyNode,
    )
  }

  /** Whether `ev`, a click inside the box `box`, landed on the box itself rather than on a control,
    * on a box nested inside it, on something the click removed from the box, or at the end of a
    * text selection.
    */
  private def isBackgroundClick(box: dom.HTMLElement, ev: dom.MouseEvent): Boolean = {
    val target = ev.target.asInstanceOf[dom.Element]
    val control = target.closest("input, select, textarea, a, label, button:not(.api-docs-prop-toggle)")
    val nested = target.closest(".api-docs-prop-nested")
    box.contains(target) &&
    (control == null || !box.contains(control)) &&
    (nested == null || !box.contains(nested)) &&
    dom.window.getSelection().toString.isEmpty
  }

  /** A chevron pointing right, which CSS turns downward when its box is open. */
  private def chevronIcon: SvgElement =
    svg.svg(
      svg.viewBox := "0 0 16 16",
      svg.width := "12",
      svg.height := "12",
      svg.path(
        svg.d := "M6 3.5 10.5 8 6 12.5",
        svg.stroke := "currentColor",
        svg.strokeWidth := "1.8",
        svg.strokeLineCap := "round",
        svg.strokeLineJoin := "round",
        svg.fill := "none",
      ),
    )

  /** Returns a property's name and type, and whether it is required or deprecated. */
  def propertyLabel(root: Json, name: String, schema: Json, isRequired: Boolean): List[Modifier[HtmlElement]] = {
    val isDeprecated = JsonSchemas.resolve(root, schema).hcursor.get[Boolean]("deprecated").getOrElse(false)
    List(
      span(cls := "api-docs-prop-name", name),
      span(cls := "api-docs-prop-type", typeLabel(root, schema)),
      if (isRequired) requiredBadge else emptyNode,
      if (isDeprecated) span(cls := "api-docs-badge-deprecated", "deprecated") else emptyNode,
    )
  }

  def requiredBadge: HtmlElement = span(cls := "api-docs-prop-required", "required")

  /** Returns the menu of a `oneOf` / `anyOf`, or just the name of its only alternative.
    *
    * @param selected index of the chosen alternative
    * @param onSelect receives the index of the alternative that the user picks
    */
  def variantMenu(v: Variants, selected: Signal[Int], onSelect: Observer[Int]): HtmlElement =
    if (v.options.size == 1) variantName(v, 0)
    else
      variantRow(
        v,
        select(
          cls := "api-docs-select api-docs-variant-select",
          v.labels.zipWithIndex.map { case (label, i) => option(value := i.toString, label) },
          value <-- selected.map(_.toString),
          onChange.mapToValue.map(_.toIntOption.getOrElse(0)) --> onSelect,
        ),
      )

  /** Returns the name of the alternative at `index` of a `oneOf` / `anyOf`. */
  def variantName(v: Variants, index: Int): HtmlElement =
    variantRow(v, span(cls := "api-docs-variant-single", v.labels(index)))

  private def variantRow(v: Variants, content: HtmlElement): HtmlElement =
    div(
      cls := "api-docs-variant-picker",
      span(cls := "api-docs-variant-label", if (v.options.size > 1) "One of" else "Kind"),
      content,
    )

  /** Returns the line listing a property's allowed values, given an element for each. */
  def allowedValuesRow(values: List[HtmlElement]): HtmlElement =
    div(
      cls := "api-docs-prop-facts",
      span(cls := "api-docs-fact-label", "Allowed values:"),
      div(cls := "api-docs-chips", values),
    )

  /** Returns a line of secondary facts about a schema: default, format, bounds, and example. */
  def facts(res: Json): Node = {
    val c = res.hcursor
    val items: List[(String, String)] = List(
      c.downField("default").focus.map("Default" -> compact(_)),
      c.downField("const").focus.map("Value" -> compact(_)),
      c.get[String]("format").toOption.map("Format" -> _),
      c.downField("minimum").focus.map("Minimum" -> compact(_)),
      c.downField("exclusiveMinimum").focus.filter(_.isNumber).map("Greater than" -> compact(_)),
      c.downField("maximum").focus.map("Maximum" -> compact(_)),
      c.downField("exclusiveMaximum").focus.filter(_.isNumber).map("Less than" -> compact(_)),
      c.downField("minLength").focus.map("Min length" -> compact(_)),
      c.downField("maxLength").focus.map("Max length" -> compact(_)),
      c.get[String]("pattern").toOption.map("Pattern" -> _),
      c.downField("example").focus.orElse(c.downField("examples").downArray.focus).map("Example" -> compact(_)),
    ).flatten
    if (items.isEmpty) emptyNode
    else
      div(
        cls := "api-docs-prop-facts",
        items.map { case (label, v) =>
          span(cls := "api-docs-fact", span(cls := "api-docs-fact-label", label + ":"), code(v))
        },
      )
  }

  /** A JSON value as display text on one line: strings as they are, other JSON unindented. */
  def compact(j: Json): String = j.asString.getOrElse(j.noSpaces)

  /** Whether a property with this schema gets a nested section beneath its row: one for
    * alternatives or properties, and, when `listsEntries` (the rendering shows a value), one for array
    * items or map entries (except arrays of allowed values, which are shown with chips).
    */
  def isComplex(root: Json, schema: Json, listsEntries: Boolean, depth: Int = 0): Boolean = {
    val res = JsonSchemas.resolve(root, schema)
    val items = res.hcursor.downField("items").focus
    lazy val isArray = JsonSchemas.typeOf(res).contains("array")
    JsonSchemas.variants(root, res).isDefined ||
    JsonSchemas.properties(res).nonEmpty ||
    (listsEntries && JsonSchemas.mapValues(res).isDefined) ||
    (listsEntries && isArray && !items.exists(i => JsonSchemas.enumValues(JsonSchemas.resolve(root, i)).nonEmpty)) ||
    (depth < 3 && JsonSchemas.mapValues(res).exists(isComplex(root, _, listsEntries, depth + 1))) ||
    (depth < 3 && isArray && items.exists(isComplex(root, _, listsEntries, depth + 1)))
  }

  /** A short type description, such as `string`, `integer (int32)`, `array of File`, or `IngestSource`. */
  def typeLabel(root: Json, schema: Json, depth: Int = 0): String = {
    val res = JsonSchemas.resolve(root, schema)
    val named = JsonSchemas.refName(schema).orElse(res.hcursor.get[String]("title").toOption)
    val base = JsonSchemas.variants(root, res) match {
      case Some(_) => named.getOrElse("one of")
      case None =>
        JsonSchemas.typeOf(res) match {
          case Some("array") if depth < 3 =>
            "array of " + res.hcursor.downField("items").focus.map(typeLabel(root, _, depth + 1)).getOrElse("any")
          case Some("object") if JsonSchemas.properties(res).isEmpty && depth < 3 =>
            JsonSchemas.mapValues(res) match {
              case Some(values) => "map of " + typeLabel(root, values, depth + 1)
              case None => named.getOrElse("object")
            }
          case Some("object") => named.getOrElse("object")
          case Some(t) => t
          case None => named.getOrElse("any")
        }
    }
    val nullable = res.hcursor.get[Boolean]("nullable").getOrElse(false) ||
      res.hcursor.get[List[String]]("type").toOption.exists(_.contains("null"))
    if (nullable) base + " | null" else base
  }
}
