package com.thatdot.apidocs.readonly

import io.circe.{Json, JsonObject}

/** Interprets raw JSON Schema objects (as found in an OpenAPI document): resolving references, and
  * listing properties, allowed values, and `oneOf` / `anyOf` alternatives.
  */
object JsonSchemas {

  private val MaxDepth = 24

  /** The alternatives of a `oneOf` / `anyOf` schema.
    *
    * @param options             each alternative's schema, unresolved (so `$ref` names survive)
    * @param labels              a display name for each alternative
    * @param discriminator       the property whose value names the alternative, if any
    * @param discriminatorValues the value of `discriminator` that selects each alternative
    */
  final case class Variants(
    options: List[Json],
    labels: List[String],
    discriminator: Option[String],
    discriminatorValues: List[Option[String]],
  )

  /** Given a JSON pointer such as `#/components/schemas/Foo`, returns the value it names in `root`. */
  def pointer(root: Json, ref: String): Option[Json] =
    if (!ref.startsWith("#")) None
    else
      ref
        .drop(1)
        .split('/')
        .filter(_.nonEmpty)
        .map(_.replace("~1", "/").replace("~0", "~"))
        .foldLeft(Option(root))((acc, seg) => acc.flatMap(_.hcursor.downField(seg).focus))

  /** Given a schema that is a `$ref`, returns the last segment of the reference (the schema's name). */
  def refName(schema: Json): Option[String] =
    schema.hcursor.get[String]("$ref").toOption.map(_.split('/').last)

  /** Given a schema, returns an equivalent schema with no top-level `$ref` or `allOf`.
    *
    * Keywords written beside a `$ref` (such as `description`) take precedence over the referenced
    * schema's. A `oneOf` / `anyOf` with a single non-null alternative and no discriminator is
    * merged into its parent, because it is only a wrapper (OpenAPI 3.0 cannot put a description
    * beside a `$ref`, so generators wrap the reference instead).
    */
  def resolve(root: Json, schema: Json, depth: Int = 0): Json = {
    val obj = schema.asObject.getOrElse(JsonObject.empty)
    if (depth > MaxDepth) Json.fromJsonObject(obj.remove("$ref"))
    else
      obj("$ref").flatMap(_.asString) match {
        case Some(refText) =>
          val target = pointer(root, refText).flatMap(_.asObject).getOrElse(JsonObject.empty)
          resolve(root, Json.fromJsonObject(overlay(target, obj.remove("$ref"))), depth + 1)

        case None if obj.contains("allOf") =>
          val parts = obj("allOf").flatMap(_.asArray).getOrElse(Vector.empty).map(resolve(root, _, depth + 1))
          val merged = parts.flatMap(_.asObject).foldLeft(JsonObject.empty)(mergeAllOfPart)
          resolve(root, Json.fromJsonObject(mergeAllOfPart(merged, obj.remove("allOf"))), depth + 1)

        case None =>
          val alternatives = List("oneOf", "anyOf").flatMap(k => obj(k).flatMap(_.asArray).map(k -> _))
          alternatives match {
            case (key, alts) :: Nil if !obj.contains("discriminator") && alts.count(!isNullSchema(_)) == 1 =>
              val only = alts.find(!isNullSchema(_)).get.asObject.getOrElse(JsonObject.empty)
              val nullable = alts.exists(isNullSchema)
              val base = overlay(only, obj.remove(key))
              resolve(root, Json.fromJsonObject(if (nullable) base.add("nullable", Json.True) else base), depth + 1)
            case _ => Json.fromJsonObject(obj)
          }
      }
  }

  /** Given a resolved schema, returns its alternatives, or None if it is not a `oneOf` / `anyOf`. */
  def variants(root: Json, resolved: Json): Option[Variants] = {
    val c = resolved.hcursor
    val options =
      c.downField("oneOf")
        .focus
        .orElse(c.downField("anyOf").focus)
        .flatMap(_.asArray)
        .map(_.toList.filterNot(isNullSchema))
    options.filter(_.nonEmpty).map { opts =>
      val discriminator = c.downField("discriminator").get[String]("propertyName").toOption
      val mapping: Map[String, String] =
        c.downField("discriminator")
          .downField("mapping")
          .focus
          .flatMap(_.asObject)
          .map(_.toMap.collect { case (k, v) if v.isString => v.asString.get -> k })
          .getOrElse(Map.empty)
      val resolvedOpts = opts.map(resolve(root, _))
      val discValues = opts.zip(resolvedOpts).map { case (raw, res) =>
        discriminator.flatMap { prop =>
          raw.hcursor
            .get[String]("$ref")
            .toOption
            .flatMap(mapping.get)
            .orElse(
              constValue(resolve(root, res.hcursor.downField("properties").downField(prop).focus.getOrElse(Json.obj())))
                .flatMap(_.asString),
            )
            .orElse(refName(raw))
        }
      }
      val labels = opts.zip(resolvedOpts).zip(discValues).zipWithIndex.map { case (((raw, res), dv), i) =>
        res.hcursor
          .get[String]("title")
          .toOption
          .orElse(refName(raw))
          .orElse(dv)
          .orElse(typeOf(res))
          .getOrElse(s"Option ${i + 1}")
      }
      Variants(opts, labels, discriminator, discValues)
    }
  }

  /** Given a resolved schema, returns its JSON type (`object`, `array`, `string`, ...), inferring
    * `object` or `array` from `properties` or `items` when `type` is absent.
    */
  def typeOf(resolved: Json): Option[String] = {
    val c = resolved.hcursor
    c.get[String]("type")
      .toOption
      .orElse(c.get[List[String]]("type").toOption.flatMap(_.find(_ != "null")))
      .orElse(if (c.downField("properties").succeeded) Some("object") else None)
      .orElse(if (c.downField("items").succeeded) Some("array") else None)
  }

  /** Given a resolved schema, returns the single value it allows (`const`, or a one-element `enum`). */
  def constValue(resolved: Json): Option[Json] = {
    val c = resolved.hcursor
    c.downField("const").focus.orElse(c.downField("enum").focus.flatMap(_.asArray).filter(_.size == 1).map(_.head))
  }

  /** Given a resolved schema, returns its `enum` values. */
  def enumValues(resolved: Json): List[Json] =
    resolved.hcursor.downField("enum").focus.flatMap(_.asArray).map(_.toList).getOrElse(Nil)

  /** Given a resolved schema, returns the values it allows, or, if it is an array schema, the values
    * its items may have. Returns Nil if the values are not limited to a fixed set.
    */
  def allowedValues(root: Json, resolved: Json): List[Json] =
    enumValues(resolved) match {
      case Nil if typeOf(resolved).contains("array") => enumValues(resolve(root, items(resolved)))
      case values => values
    }

  /** Given a resolved array schema, returns the schema of its items, unresolved. */
  def items(resolved: Json): Json = resolved.hcursor.downField("items").focus.getOrElse(Json.obj())

  /** Given a resolved schema, returns its properties in declaration order, unresolved. */
  def properties(resolved: Json): List[(String, Json)] =
    resolved.hcursor.downField("properties").focus.flatMap(_.asObject).map(_.toList).getOrElse(Nil)

  /** Given a resolved schema, returns the names of its required properties. */
  def required(resolved: Json): List[String] =
    resolved.hcursor.get[List[String]]("required").toOption.map(_.distinct).getOrElse(Nil)

  /** Given a resolved schema, returns the schema of its map values, if it allows arbitrary keys. */
  def mapValues(resolved: Json): Option[Json] =
    resolved.hcursor.downField("additionalProperties").focus.filter(_.isObject)

  /** Returns `base` with every field of `top` written over it. */
  private def overlay(base: JsonObject, top: JsonObject): JsonObject =
    top.toList.foldLeft(base) { case (acc, (k, v)) => acc.add(k, v) }

  /** Folds one `allOf` part into the accumulated schema: properties and required lists are
    * unioned; for every other keyword the part's value wins.
    */
  private def mergeAllOfPart(acc: JsonObject, part: JsonObject): JsonObject = {
    val props = (acc("properties").flatMap(_.asObject).toList ++ part("properties").flatMap(_.asObject).toList)
      .foldLeft(JsonObject.empty)(overlay)
    val req = (acc("required").flatMap(_.asArray).getOrElse(Vector.empty) ++
      part("required").flatMap(_.asArray).getOrElse(Vector.empty)).distinct
    val merged = overlay(acc, part)
    val withProps = if (props.nonEmpty) merged.add("properties", Json.fromJsonObject(props)) else merged
    if (req.nonEmpty) withProps.add("required", Json.fromValues(req)) else withProps
  }

  private def isNullSchema(s: Json): Boolean =
    s.hcursor.get[String]("type").toOption.contains("null")
}
