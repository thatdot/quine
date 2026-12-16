package com.thatdot.apidocs.readonly

import scala.util.Try

import io.circe.{Json, JsonObject}

/** The parts of an OpenAPI 3.0 or 3.1 document that the API documentation page displays.
  *
  * Schemas are kept as raw JSON (rather than parsed into a typed tree) so that the page can show
  * every keyword the server emits; [[JsonSchemas]] interprets them against `root`.
  *
  * @param root        the whole OpenAPI document, used to resolve `$ref` pointers
  * @param title       `info.title`
  * @param version     `info.version`
  * @param description `info.description` (Markdown)
  * @param groups      operations grouped by their first tag, in the order the document's top-level
  *                    `tags` list declares them; untagged operations come last under "Other"
  */
final case class ApiSpec(
  root: Json,
  title: String,
  version: Option[String],
  description: Option[String],
  groups: List[OperationGroup],
) {
  lazy val operations: List[Operation] = groups.flatMap(_.operations)
}

final case class OperationGroup(name: String, description: Option[String], operations: List[Operation])

/** One HTTP method on one path.
  *
  * `key` uniquely identifies the operation within its document and is what the page uses to
  * remember which operation is selected.
  *
  * @param operationId        the document's name for this operation
  * @param acceptsBearerToken whether the document says that a bearer token authorizes this operation
  */
final case class Operation(
  method: String,
  path: String,
  operationId: Option[String],
  summary: Option[String],
  description: Option[String],
  deprecated: Boolean,
  parameters: List[Parameter],
  requestBody: Option[RequestBody],
  responses: List[Response],
  acceptsBearerToken: Boolean,
) {
  def key: String = s"$method $path"
  def title: String = summary.getOrElse(path)
}

/** A path, query, or header parameter. `example` is the first of `example` / `examples`. */
final case class Parameter(
  name: String,
  in: String,
  required: Boolean,
  description: Option[String],
  schema: Json,
  example: Option[Json],
)

/** A request body. `contents` lists each media type the operation accepts, preferred one first. */
final case class RequestBody(required: Boolean, description: Option[String], contents: List[MediaType])

/** A response. `contents` lists each media type the response may carry. */
final case class Response(status: String, description: Option[String], contents: List[MediaType])

/** A media type entry such as `application/json`, with its schema and any examples.
  *
  * `examples` pairs a display name with an example value. An unnamed `example` is named "Example".
  */
final case class MediaType(contentType: String, schema: Option[Json], examples: List[(String, Json)])

object ApiSpec {

  private val httpMethods = List("get", "put", "post", "delete", "patch", "options", "head")

  /** Given the text of an OpenAPI document, returns the parsed [[ApiSpec]]. Fails if the text is not JSON. */
  def parse(text: String): Try[ApiSpec] =
    io.circe.parser.parse(text).map(fromJson).toTry

  /** Given a decoded OpenAPI document, returns the parsed [[ApiSpec]]. Missing fields are tolerated. */
  def fromJson(root: Json): ApiSpec = {
    val info = root.hcursor.downField("info")
    val declaredTags: List[(String, Option[String])] =
      root.hcursor.downField("tags").focus.flatMap(_.asArray).getOrElse(Vector.empty).toList.flatMap { t =>
        t.hcursor.get[String]("name").toOption.map(_ -> t.hcursor.get[String]("description").toOption)
      }

    val tagged: List[(String, Operation)] = obj(root, "paths").toList.flatMap { case (path, itemJson) =>
      val item = deref(root, itemJson)
      val sharedParams = item.hcursor.downField("parameters").focus.flatMap(_.asArray).getOrElse(Vector.empty)
      httpMethods.flatMap { m =>
        item.hcursor.downField(m).focus.map { opJson =>
          val tag = opJson.hcursor.downField("tags").downArray.as[String].getOrElse("Other")
          tag -> parseOperation(root, m.toUpperCase, path, opJson, sharedParams)
        }
      }
    }

    val tagOrder = declaredTags.map(_._1) ++ tagged.map(_._1).distinct.filterNot(declaredTags.map(_._1).contains)
    val groups = tagOrder.flatMap { tag =>
      val ops = tagged.collect { case (`tag`, op) => op }
      if (ops.isEmpty) None else Some(OperationGroup(tag, declaredTags.toMap.get(tag).flatten, ops))
    }

    ApiSpec(
      root = root,
      title = info.get[String]("title").getOrElse("API"),
      version = info.get[String]("version").toOption,
      description = info.get[String]("description").toOptionNonEmpty,
      groups = groups,
    )
  }

  private def parseOperation(root: Json, method: String, path: String, op: Json, shared: Vector[Json]): Operation = {
    val c = op.hcursor
    val ownParams = c.downField("parameters").focus.flatMap(_.asArray).getOrElse(Vector.empty).map(deref(root, _))
    val sharedParams = shared.map(deref(root, _))
    // An operation-level parameter overrides a path-level one with the same name and location.
    val ownKeys = ownParams.map(p => (p.hcursor.get[String]("name").toOption, p.hcursor.get[String]("in").toOption))
    val mergedParams = sharedParams.filterNot { p =>
      ownKeys.contains((p.hcursor.get[String]("name").toOption, p.hcursor.get[String]("in").toOption))
    } ++ ownParams

    Operation(
      method = method,
      path = path,
      operationId = c.get[String]("operationId").toOptionNonEmpty,
      summary = c.get[String]("summary").toOptionNonEmpty,
      description = c.get[String]("description").toOptionNonEmpty,
      deprecated = c.get[Boolean]("deprecated").getOrElse(false),
      parameters = mergedParams.toList.flatMap(parseParameter),
      requestBody = c.downField("requestBody").focus.map(deref(root, _)).map { rb =>
        RequestBody(
          required = rb.hcursor.get[Boolean]("required").getOrElse(false),
          description = rb.hcursor.get[String]("description").toOptionNonEmpty,
          contents = parseContents(rb),
        )
      },
      responses = obj(op, "responses").toList.map { case (status, respJson) =>
        val resp = deref(root, respJson)
        Response(status, resp.hcursor.get[String]("description").toOptionNonEmpty, parseContents(resp))
      },
      acceptsBearerToken = acceptsBearerToken(root, op),
    )
  }

  /** Returns whether any of the operation's security requirements names an HTTP bearer scheme. The
    * document's top-level requirements apply to an operation that declares none of its own.
    */
  private def acceptsBearerToken(root: Json, op: Json): Boolean = {
    val securitySchemes =
      root.hcursor.downField("components").focus.map(obj(_, "securitySchemes")).getOrElse(JsonObject.empty)
    val bearerSchemes = securitySchemes.toList.collect {
      case (name, declared) if {
            val scheme = deref(root, declared).hcursor
            scheme.get[String]("type").contains("http") &&
            scheme.get[String]("scheme").exists(_.equalsIgnoreCase("bearer"))
          } =>
        name
    }
    val requirements = op.hcursor
      .downField("security")
      .focus
      .orElse(root.hcursor.downField("security").focus)
      .flatMap(_.asArray)
      .getOrElse(Vector.empty)
    requirements.flatMap(_.asObject).exists(requirement => bearerSchemes.exists(requirement.contains))
  }

  private def parseParameter(p: Json): Option[Parameter] = {
    val c = p.hcursor
    for {
      name <- c.get[String]("name").toOption
      in <- c.get[String]("in").toOption
    } yield {
      val schema = c.downField("schema").focus.getOrElse(Json.obj())
      Parameter(
        name = name,
        in = in,
        required = c.get[Boolean]("required").getOrElse(in == "path"),
        description = c.get[String]("description").toOptionNonEmpty,
        schema = schema,
        example = c
          .downField("example")
          .focus
          .orElse(c.downField("examples").focus.flatMap(firstExample))
          .orElse(schema.hcursor.downField("example").focus)
          .orElse(schema.hcursor.downField("examples").downArray.focus),
      )
    }
  }

  /** Returns the media types under `content`, with JSON first and YAML (which the page cannot
    * edit structurally) last.
    */
  private def parseContents(owner: Json): List[MediaType] = {
    val entries = obj(owner, "content").toList.map { case (ct, mt) =>
      val c = mt.hcursor
      val named: List[(String, Json)] = obj(mt, "examples").toList.flatMap { case (name, ex) =>
        ex.hcursor
          .downField("value")
          .focus
          .map(v => ex.hcursor.get[String]("summary").getOrElse(name) -> v)
      }
      val single = c.downField("example").focus.map("Example" -> _).toList
      MediaType(ct, c.downField("schema").focus, single ++ named)
    }
    entries.sortBy { case MediaType(ct, _, _) =>
      if (ct.contains("json")) 0 else if (ct.startsWith("text/")) 1 else if (ct.contains("yaml")) 3 else 2
    }
  }

  /** `examples` can be an OpenAPI example map (`{name: {value}}`) or a JSON Schema array. */
  private def firstExample(examples: Json): Option[Json] =
    examples.asArray
      .flatMap(_.headOption)
      .orElse(examples.asObject.flatMap(_.values.headOption).flatMap(_.hcursor.downField("value").focus))

  private def obj(json: Json, field: String): JsonObject =
    json.hcursor.downField(field).focus.flatMap(_.asObject).getOrElse(JsonObject.empty)

  /** Follows a non-schema `$ref` (for parameters, request bodies, responses). */
  private def deref(root: Json, json: Json): Json =
    json.hcursor.get[String]("$ref").toOption.flatMap(JsonSchemas.pointer(root, _)).getOrElse(json)

  implicit private class ResultOps(private val r: io.circe.Decoder.Result[String]) {
    def toOptionNonEmpty: Option[String] = r.toOption.map(_.trim).filter(_.nonEmpty)
  }
}
