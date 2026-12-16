package com.thatdot.apidocs.interactive

import io.circe.{Json, JsonObject}

import com.thatdot.apidocs.readonly.JsonSchemas._

/** Reads, writes, and generates JSON values that are described by JSON Schemas.
  *
  * Locations inside a schema are written as a [[SchemaPath]]: a list of steps where
  *  - a property name descends into that property,
  *  - `"[3]"` descends into the array item at index 3,
  *  - `"{key}"` descends into the map value under `key`, and
  *  - `"#2"` descends into the alternative at index 2 of a `oneOf` / `anyOf`.
  *
  * Every step except `"#2"` also moves one level down in the JSON value the schema describes;
  * [[jsonPath]] converts a schema path to that JSON location.
  */
object JsonValues {

  type SchemaPath = List[String]

  /** The step into the array item at `index`. */
  def indexStep(index: Int): String = s"[$index]"

  /** The step into the map value under `key`. */
  def entryStep(key: String): String = s"{$key}"

  /** The step into the alternative at `index` of a `oneOf` / `anyOf`. */
  def variantStep(index: Int): String = s"#$index"

  def isVariantStep(step: String): Boolean = VariantStep.matches(step)

  private val IndexStep = """\[(\d+)\]""".r
  private val EntryStep = """\{(.*)\}""".r
  private val VariantStep = """#(\d+)""".r

  private val MaxDepth = 24

  /** Given a schema path, returns the JSON location it describes: object keys, and `"[n]"` for
    * array indices.
    */
  def jsonPath(path: SchemaPath): List[String] =
    path.filterNot(isVariantStep).map {
      case EntryStep(key) => key
      case step => step
    }

  /** A stable string form of a schema path, for use as a map key. */
  def pathKey(path: SchemaPath): String = path.mkString("/")

  /** Given a JSON value and a location from [[jsonPath]], returns the value at that location. */
  def getAt(json: Json, path: List[String]): Option[Json] =
    path.foldLeft(Option(json)) {
      case (acc, IndexStep(i)) => acc.flatMap(_.asArray).flatMap(_.lift(i.toInt))
      case (acc, key) => acc.flatMap(_.asObject).flatMap(_(key))
    }

  /** Given a JSON value, returns a copy with `value` placed at `path`. Missing objects along the
    * way are created. An index one past the end of an array appends to it (and a larger index pads
    * the array with nulls).
    */
  def setAt(json: Json, path: List[String], value: Json): Json = path match {
    case Nil => value
    case IndexStep(i) :: rest =>
      val index = i.toInt
      val arr = json.asArray.getOrElse(Vector.empty).padTo(index + 1, Json.Null)
      Json.fromValues(arr.updated(index, setAt(arr(index), rest, value)))
    case key :: rest =>
      val obj = json.asObject.getOrElse(JsonObject.empty)
      Json.fromJsonObject(obj.add(key, setAt(obj(key).getOrElse(Json.Null), rest, value)))
  }

  /** Given a JSON value, returns a copy without the object field or array item at `path`. */
  def removeAt(json: Json, path: List[String]): Json = path match {
    case Nil => json
    case IndexStep(i) :: Nil =>
      json.asArray.fold(json)(arr => Json.fromValues(arr.patch(i.toInt, Nil, 1)))
    case key :: Nil => json.asObject.fold(json)(o => Json.fromJsonObject(o.remove(key)))
    case IndexStep(i) :: rest =>
      json.asArray.fold(json) { arr =>
        val index = i.toInt
        if (index < arr.size) Json.fromValues(arr.updated(index, removeAt(arr(index), rest))) else json
      }
    case key :: rest =>
      json.asObject.fold(json)(o => Json.fromJsonObject(o(key).fold(o)(v => o.add(key, removeAt(v, rest)))))
  }

  /** Given alternatives and a JSON value, returns the index of the alternative the value matches.
    *
    * With a discriminator, the discriminator property decides. Without one, an alternative matches
    * when the value has the right JSON type, every required property, and the right value for every
    * single-valued property; the alternative with the most such evidence wins.
    */
  def matchVariant(root: Json, variants: Variants, value: Json): Option[Int] =
    variants.discriminator match {
      case Some(prop) =>
        value.hcursor.get[String](prop).toOption.flatMap { v =>
          Some(variants.discriminatorValues.indexOf(Some(v))).filter(_ >= 0)
        }
      case None =>
        val scored = variants.options.zipWithIndex.flatMap { case (opt, i) =>
          matchScore(root, resolve(root, opt), value).map(_ -> i)
        }
        if (scored.isEmpty) None else Some(scored.maxBy(_._1)._2)
    }

  private def matchScore(root: Json, schema: Json, value: Json): Option[Int] = {
    val typeOk = typeOf(schema).forall {
      case "object" => value.isObject
      case "array" => value.isArray
      case "string" => value.isString
      case "integer" | "number" => value.isNumber
      case "boolean" => value.isBoolean
      case "null" => value.isNull
      case _ => true
    }
    val enumOk = enumValues(schema) match {
      case Nil => constValue(schema).forall(_ == value)
      case values => values.contains(value)
    }
    if (!typeOk || !enumOk) None
    else
      value.asObject match {
        case Some(obj) =>
          val missingRequired = required(schema).exists(!obj.contains(_))
          val constChecks = properties(schema).flatMap { case (name, propSchema) =>
            constValue(resolve(root, propSchema)).map(c => obj(name).map(_ == c))
          }
          if (missingRequired || constChecks.contains(Some(false))) None
          else Some(1 + 10 * constChecks.count(_.contains(true)) + required(schema).size)
        case None => Some(1)
      }
  }

  /** Given a schema and a path inside it, returns the (unresolved) schema at that path. */
  def schemaAt(root: Json, schema: Json, path: SchemaPath): Option[Json] = path match {
    case Nil => Some(schema)
    case step :: rest =>
      val res = resolve(root, schema)
      val next = step match {
        case VariantStep(i) => variants(root, res).flatMap(_.options.lift(i.toInt))
        case IndexStep(_) => res.hcursor.downField("items").focus
        case EntryStep(_) => mapValues(res)
        case prop => res.hcursor.downField("properties").downField(prop).focus
      }
      next.flatMap(schemaAt(root, _, rest))
  }

  /** Returns a plausible value for `schema`, located at `path` within the request body.
    *
    * The value comes from the schema's `example`, `default`, `const`, or first `enum` value when it
    * has one, and otherwise is built from the schema's type. Objects get their required properties,
    * plus any optional property or map entry that `forced` passes through. Arrays are empty unless
    * the schema demands items (`minItems`) or `forced` passes through one. Strings are empty unless
    * their format calls for something else.
    *
    * @param choose picks which alternative of a `oneOf` / `anyOf` at a given path to use, where
    *               `forced` does not say
    * @param forced a path that must be present in the result, even through optional properties
    */
  def sample(
    root: Json,
    schema: Json,
    path: SchemaPath,
    choose: (SchemaPath, Variants) => Int,
    forced: SchemaPath = Nil,
  ): Json = {
    def go(s: Json, here: SchemaPath, depth: Int): Json =
      if (depth > MaxDepth) Json.Null
      else {
        val res = resolve(root, s)
        variants(root, res) match {
          case Some(v) =>
            val forcedIndex =
              forced.lift(here.size).collect { case VariantStep(n) if forced.startsWith(here) => n.toInt }
            val i = math.max(0, math.min(forcedIndex.getOrElse(choose(here, v)), v.options.size - 1))
            val value = go(v.options(i), here :+ variantStep(i), depth + 1)
            (v.discriminator, v.discriminatorValues(i), value.asObject) match {
              case (Some(prop), Some(dv), Some(obj)) =>
                Json.fromJsonObject((prop, Json.fromString(dv)) +: obj.remove(prop))
              case _ => value
            }
          case None if forced.startsWith(here) && forced.size > here.size =>
            // An example would not contain the forced path, so build the value instead.
            fromType(res, here, depth)
          case None =>
            val c = res.hcursor
            c.downField("example")
              .focus
              .orElse(c.downField("examples").downArray.focus)
              .orElse(c.downField("default").focus)
              .orElse(constValue(res))
              .orElse(enumValues(res).headOption)
              .getOrElse(fromType(res, here, depth))
        }
      }

    def fromType(res: Json, here: SchemaPath, depth: Int): Json = typeOf(res) match {
      case Some("object") =>
        val req = required(res)
        val props = properties(res).collect {
          case (name, propSchema) if req.contains(name) || forced.startsWith(here :+ name) =>
            name -> go(propSchema, here :+ name, depth + 1)
        }
        val forcedEntry = (forced.lift(here.size), mapValues(res)) match {
          case (Some(step @ EntryStep(key)), Some(values)) if forced.startsWith(here) =>
            List(key -> go(values, here :+ step, depth + 1))
          case _ => Nil
        }
        Json.fromFields(props ++ forcedEntry)
      case Some("array") =>
        val minItems = res.hcursor.get[Int]("minItems").getOrElse(0)
        val forcedIndex = forced.lift(here.size).collect { case IndexStep(i) if forced.startsWith(here) => i.toInt }
        val count = math.max(minItems, forcedIndex.fold(0)(_ + 1))
        res.hcursor.downField("items").focus match {
          case Some(items) => Json.fromValues((0 until count).map(i => go(items, here :+ indexStep(i), depth + 1)))
          case None => Json.arr()
        }
      case Some("string") =>
        Json.fromString(res.hcursor.get[String]("format").toOption match {
          case Some("date-time") => "2024-01-01T00:00:00Z"
          case Some("date") => "2024-01-01"
          case Some("uuid") => "00000000-0000-0000-0000-000000000000"
          case Some("uri" | "url") => "https://example.com"
          case _ => ""
        })
      case Some("integer" | "number") => Json.fromInt(0)
      case Some("boolean") => Json.True
      case _ => Json.Null
    }

    go(schema, path, 0)
  }
}
