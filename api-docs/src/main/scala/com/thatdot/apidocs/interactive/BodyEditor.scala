package com.thatdot.apidocs.interactive

import scala.scalajs.js

import com.raquo.laminar.api.L._
import io.circe.Json
import org.scalajs.dom

import com.thatdot.apidocs.interactive.JsonValues.SchemaPath
import com.thatdot.apidocs.readonly.JsonSchemas
import com.thatdot.apidocs.readonly.SchemaDocs._

/** Renders a request body's schema as a form that edits the body. Choices made in the form (picking a
  * `oneOf` alternative, ticking a property, typing a value) edit the body, and edits made to the body
  * elsewhere show in the form.
  */
object BodyEditor {

  /** Given the request body's schema, returns a form that edits the body of `request`. */
  def apply(schema: Json, request: RequestState): HtmlElement =
    div(
      cls := "api-docs-schema",
      new BodyEditor(request.spec.root, request).body(schema, Nil, 0, 0, showDescription = true),
    )
}

/** Contains the code that renders the form for the body of `request`. Holds no state of its own. */
final private class BodyEditor(root: Json, request: RequestState) {

  /** Renders what goes beneath a property's row: alternatives, properties, or the body's actual array
    * items or map entries, each with its own editors.
    */
  def body(schema: Json, path: SchemaPath, depth: Int, level: Int, showDescription: Boolean): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val description = if (showDescription) descriptionOf(res) else None
    if (depth > MaxDepth) tooDeep
    else
      JsonSchemas.variants(root, res) match {
        case Some(v) =>
          val selected = request.body.selected(path, v)
          div(
            cls := "api-docs-variants",
            description,
            variantMenu(v, selected, Observer[Int](request.body.select(path, v, _))),
            child <-- selected.map { i =>
              body(v.options(i), path :+ JsonValues.variantStep(i), depth + 1, level, showDescription = true)
            },
          )
        case None =>
          val props = JsonSchemas.properties(res)
          val mapValues = JsonSchemas.mapValues(res)
          JsonSchemas.typeOf(res) match {
            case Some("array") =>
              div(description, arrayEditor(JsonSchemas.items(res), path, depth, level))
            case _ if props.isEmpty && mapValues.isEmpty =>
              // A primitive or free-form value. Only the whole request body needs an editor here,
              // since properties have one in their own row.
              div(
                description,
                if (path.isEmpty) div(cls := "api-docs-root-value", valueInput(res, path))
                else if (JsonSchemas.typeOf(res).contains("object")) note("Any JSON object")
                else emptyNode,
              )
            case _ =>
              val required = JsonSchemas.required(res)
              div(
                description,
                if (props.nonEmpty)
                  div(
                    cls := "api-docs-props",
                    props.map { case (name, propSchema) =>
                      property(name, propSchema, required.contains(name), path :+ name, depth, level)
                    },
                  )
                else emptyNode,
                mapValues.map(mapEditor(_, props.map(_._1).toSet, path, depth, level)),
              )
          }
      }
  }

  private def property(
    name: String,
    schema: Json,
    isRequired: Boolean,
    path: SchemaPath,
    depth: Int,
    level: Int,
  ): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val expandable = isComplex(root, schema, listsEntries = true)
    // Optional properties start collapsed to keep the form short.
    val expanded = Var(depth == 0 && isRequired)
    val chips = allowedValueChips(res, path)
    propertyBox(
      level = level,
      expandable = expandable,
      expanded = expanded,
      head = propertyLabel(root, name, schema, isRequired) ++ List(
        valueInput(res, path),
        presenceCheckbox(path, isRequired, expanded),
      ),
      detail = List(
        descriptionOf(res),
        if (chips.nonEmpty) allowedValuesRow(chips) else emptyNode,
        facts(res),
      ),
      nested = body(schema, path, depth + 1, level + 1, showDescription = false),
    )
  }

  /** The items of the array at `path`, each editable and removable, and an "Add item" button. */
  private def arrayEditor(items: Json, path: SchemaPath, depth: Int, level: Int): HtmlElement = {
    val length: Signal[Int] = request.body.valueAt(path).map(_.flatMap(_.asArray).fold(0)(_.size)).distinct
    var currentLength = 0
    div(
      cls := "api-docs-collection",
      length --> (currentLength = _),
      children <-- length.map(n => (0 until n).toList).splitSeq(identity) { entry =>
        val i = entry.key
        collectionEntry(s"[$i]", items, path :+ JsonValues.indexStep(i), "Remove this item", depth, level)
      },
      button(
        cls := "api-docs-button api-docs-collection-add",
        "+ Add item",
        onClick --> (_ => request.body.add(path :+ JsonValues.indexStep(currentLength))),
      ),
    )
  }

  /** The entries of the map at `path` (other than the `declared` properties), each editable and
    * removable, and a box for adding an entry under a new key.
    */
  private def mapEditor(
    values: Json,
    declared: Set[String],
    path: SchemaPath,
    depth: Int,
    level: Int,
  ): HtmlElement = {
    val keys: Signal[List[String]] =
      request.body
        .valueAt(path)
        .map(_.flatMap(_.asObject).fold(List.empty[String])(_.keys.toList.filterNot(declared)))
        .distinct
    val newKey = Var("")
    def addEntry(): Unit = {
      val key = newKey.now().trim
      if (key.nonEmpty) {
        request.body.add(path :+ JsonValues.entryStep(key))
        newKey.set("")
      }
    }
    div(
      cls := "api-docs-collection",
      children <-- keys.splitSeq(identity) { entry =>
        val key = entry.key
        collectionEntry(key, values, path :+ JsonValues.entryStep(key), "Remove this entry", depth, level)
      },
      div(
        cls := "api-docs-collection-new",
        input(
          cls := "api-docs-input api-docs-prop-input",
          typ := "text",
          placeholder := "New key",
          controlled(value <-- newKey.signal, onInput.mapToValue --> newKey),
          onKeyDown.filter(_.key == "Enter") --> (_ => addEntry()),
        ),
        button(cls := "api-docs-button", "+ Add entry", onClick --> (_ => addEntry())),
      ),
    )
  }

  /** The array item or map entry at `path`, with its editors and a button that removes it. */
  private def collectionEntry(
    label: String,
    schema: Json,
    path: SchemaPath,
    removeLabel: String,
    depth: Int,
    level: Int,
  ): HtmlElement = {
    val res = JsonSchemas.resolve(root, schema)
    val complex = isComplex(root, schema, listsEntries = true)
    val chips = allowedValueChips(res, path)
    div(
      cls := s"api-docs-collection-entry ${boxClass(level)}",
      div(
        cls := "api-docs-collection-head",
        span(cls := "api-docs-collection-key", label),
        if (complex) span(cls := "api-docs-prop-type", typeLabel(root, schema)) else valueInput(res, path),
        if (chips.nonEmpty) div(cls := "api-docs-chips", chips) else emptyNode,
        button(cls := "api-docs-remove", title := removeLabel, "×", onClick --> (_ => request.body.remove(path))),
      ),
      if (complex)
        div(cls := "api-docs-prop-nested", body(schema, path, depth + 1, level + 1, showDescription = false))
      else emptyNode,
    )
  }

  /** A clickable chip for each of a schema's allowed values. For a single value, clicking a chip
    * writes it at `path`; for an array of values, clicking a chip adds the value to the array or
    * removes it.
    */
  private def allowedValueChips(res: Json, path: SchemaPath): List[HtmlElement] = {
    val current = request.body.valueAt(path)
    val isArray = JsonSchemas.enumValues(res).isEmpty
    JsonSchemas.allowedValues(root, res).map { v =>
      if (isArray)
        button(
          cls := "api-docs-enum-chip",
          cls("active") <-- current.map(_.flatMap(_.asArray).exists(_.contains(v))),
          compact(v),
          inContext { el =>
            onClick(_.sample(current)) --> { cur =>
              val arr = cur.flatMap(_.asArray).getOrElse(Vector.empty)
              val updated = if (arr.contains(v)) arr.filterNot(_ == v) else arr :+ v
              request.body.setValue(path, Json.fromValues(updated))
              el.ref.blur()
            }
          },
        )
      else
        button(
          cls := "api-docs-enum-chip",
          cls("active") <-- current.map(_.contains(v)),
          compact(v),
          onClick --> (_ => request.body.setValue(path, v)),
        )
    }
  }

  /** A checkbox showing whether the property at `path` is in the body. Clicking it adds the property
    * and expands its box, or removes the property, except that a required property cannot be
    * removed: the box shakes instead.
    */
  private def presenceCheckbox(path: SchemaPath, isRequired: Boolean, expanded: Var[Boolean]): HtmlElement = {
    val isPresent = request.body.present(path)
    var present = false
    input(
      typ := "checkbox",
      cls := "api-docs-checkbox api-docs-prop-check",
      title := (if (isRequired) "Required properties stay in the request body"
                else "Include this property in the request body"),
      isPresent --> (present = _),
      checked <-- isPresent,
      inContext { el =>
        onClick --> { ev =>
          if (isRequired && present) {
            ev.preventDefault()
            shake(el.ref)
          } else {
            val adding = !present
            request.body.toggle(path)
            if (adding) expanded.set(true)
            // The click has already flipped the box. Once the click is over, show what the body
            // actually contains, in case the toggle could not take effect.
            js.timers.setTimeout(0)(el.ref.checked = present)
            ()
          }
        }
      },
    )
  }

  private def shake(el: dom.HTMLElement): Unit = {
    val frames = List(0, -3, 3, -3, 3, -2, 0).map(x => js.Dynamic.literal(transform = s"translateX(${x}px)"))
    el.asInstanceOf[js.Dynamic].animate(js.Array(frames: _*), 320)
    ()
  }

  /** A text box (or a true/false menu) for typing the value of a primitive property into the body.
    * Absent for schemas with a fixed set of values, which are picked by clicking instead.
    */
  private def valueInput(res: Json, path: SchemaPath): Modifier[HtmlElement] = {
    // Fixed values are picked with chips, and alternatives with a menu, rather than typed.
    val fixedValues = JsonSchemas.constValue(res).isDefined || JsonSchemas.enumValues(res).nonEmpty ||
      res.hcursor.downField("oneOf").succeeded || res.hcursor.downField("anyOf").succeeded
    if (fixedValues) emptyNode
    else
      JsonSchemas.typeOf(res) match {
        case Some("boolean") =>
          select(
            cls := "api-docs-select api-docs-prop-input",
            option(value := "", "(not set)"),
            option(value := "true", "true"),
            option(value := "false", "false"),
            value <-- request.body.valueAt(path).map(_.fold("")(compact)),
            onChange.mapToValue --> {
              case "" => request.body.remove(path)
              case v => request.body.setValue(path, Json.fromBoolean(v == "true"))
            },
          )
        case primitive @ Some("string" | "integer" | "number") => textInput(path, primitive, placeholderFor(res))
        case None | Some("object") if JsonSchemas.properties(res).isEmpty && JsonSchemas.mapValues(res).isEmpty =>
          textInput(path, None, "JSON value")
        case _ => emptyNode
      }
  }

  /** A text box that writes what the user types at `path`. Clearing the box removes the value, unless
    * it is a string.
    *
    * @param primitiveType the JSON type of the value, or None if the value may be any JSON
    */
  private def textInput(path: SchemaPath, primitiveType: Option[String], placeholderText: String): HtmlElement = {
    val shown = request.body.valueAt(path).map(_.fold("")(json => showAs(primitiveType, json)))
    var latest = ""
    input(
      cls := "api-docs-input api-docs-prop-input",
      typ := "text",
      spellCheck := false,
      placeholder := placeholderText,
      inContext { el =>
        List(
          // While the user is typing, the box is theirs; the body only catches up.
          shown --> { v =>
            latest = v
            if (dom.document.activeElement != el.ref) el.ref.value = v
          },
          onInput.mapToValue --> { text =>
            if (text.trim.isEmpty && !primitiveType.contains("string")) {
              el.ref.classList.remove("is-invalid")
              request.body.remove(path)
            } else
              parseAs(primitiveType, text) match {
                case Some(json) =>
                  el.ref.classList.remove("is-invalid")
                  request.body.setValue(path, json)
                case None => el.ref.classList.add("is-invalid")
              }
          },
          onBlur --> { _ =>
            el.ref.classList.remove("is-invalid")
            el.ref.value = latest
          },
        )
      },
    )
  }

  private def showAs(primitiveType: Option[String], json: Json): String =
    if (primitiveType.isDefined) compact(json) else json.noSpaces

  private def parseAs(primitiveType: Option[String], text: String): Option[Json] = primitiveType match {
    case Some("string") => Some(Json.fromString(text))
    case Some("integer") => text.trim.toLongOption.map(Json.fromLong)
    case Some("number") => text.trim.toDoubleOption.flatMap(Json.fromDouble)
    case _ => io.circe.parser.parse(text).toOption
  }

  private def placeholderFor(res: Json): String = {
    val c = res.hcursor
    c.downField("example")
      .focus
      .orElse(c.downField("examples").downArray.focus)
      .orElse(c.downField("default").focus)
      .map(compact)
      .orElse(JsonSchemas.typeOf(res))
      .getOrElse("")
  }
}
