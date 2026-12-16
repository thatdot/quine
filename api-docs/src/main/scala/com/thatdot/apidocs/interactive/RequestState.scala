package com.thatdot.apidocs.interactive

import scala.scalajs.js

import com.raquo.laminar.api.L._
import io.circe.Json
import org.scalajs.dom
import org.scalajs.macrotaskexecutor.MacrotaskExecutor.Implicits._

import com.thatdot.apidocs.interactive.JsonValues.SchemaPath
import com.thatdot.apidocs.readonly.JsonSchemas.Variants
import com.thatdot.apidocs.readonly.{ApiSpec, MediaType, Operation}

/** The outcome of sending an operation's request from the documentation page. */
sealed trait RequestResult
object RequestResult {
  final case class Received(status: Int, statusText: String, millis: Double, contentType: String, body: String)
      extends RequestResult
  final case class NotSent(reason: String) extends RequestResult
  final case class Failed(reason: String) extends RequestResult
}

/** The editable request for one operation: its parameter values, chosen media type, and body
  * text, plus the outcome of the last send.
  *
  * The documentation page keeps one instance per open operation tab, so a request that the user
  * has edited survives switching to another tab and back.
  *
  * The body text is the source of truth for the request body. [[body]] lets the
  * request-body schema view read and edit it: the alternative shown for each `oneOf` is the one
  * the body currently matches (falling back to the user's last pick when the body does not say),
  * and picking an alternative, ticking a property, typing a value, adding an array item or map
  * entry, or clicking an allowed value rewrites the matching part of the body while leaving the
  * rest of the body alone.
  *
  * @param baseUrl prefix for request URLs; `None` for same-origin
  * @param bearerTokenVariable name of the shell variable that generated `curl` commands read the
  *                            bearer token from
  * @param onUnauthorized called whenever a sent request is answered with HTTP status 401
  */
final class RequestState(
  val spec: ApiSpec,
  val operation: Operation,
  baseUrl: Option[String],
  val bearerTokenVariable: String,
  onUnauthorized: () => Unit,
) {

  private val root = spec.root

  /** Current value of each parameter, keyed by `(in, name)`. Empty strings mean "not set". */
  val paramValues: Var[Map[(String, String), String]] = Var(
    operation.parameters.map { p =>
      (p.in, p.name) -> p.schema.hcursor
        .downField("default")
        .focus
        .map(j => j.asString.getOrElse(j.noSpaces))
        .getOrElse("")
    }.toMap,
  )

  private val contents: List[MediaType] = operation.requestBody.map(_.contents).getOrElse(Nil)

  /** Index into the request body's media types. */
  val mediaTypeIndex: Var[Int] = Var(0)

  def mediaType: Signal[Option[MediaType]] = mediaTypeIndex.signal.map(contents.lift)

  def mediaTypes: List[MediaType] = contents

  val bodyText: Var[String] = Var(contents.headOption.map(initialBody).getOrElse(""))

  val result: Var[Option[RequestResult]] = Var(None)
  val sending: Var[Boolean] = Var(false)

  /** The user's explicit `oneOf` picks, keyed by [[JsonValues.pathKey]]. */
  private val explicitPicks = Var(Map.empty[String, Int])

  private def isJson(mt: MediaType): Boolean = mt.contentType.contains("json")

  private def parseBody(text: String): Option[Json] = io.circe.parser.parse(text).toOption

  /** Given a media type, returns the body to start from: its first example, or else a sample
    * generated from its schema.
    */
  def initialBody(mt: MediaType): String = mt.examples.headOption.map(_._2) match {
    case Some(ex) if isJson(mt) => ex.spaces2
    case Some(ex) => ex.asString.getOrElse(ex.spaces2)
    case None if isJson(mt) =>
      mt.schema.map(s => JsonValues.sample(root, s, Nil, choose(None, Map.empty)).spaces2).getOrElse("")
    case None => ""
  }

  /** Replaces the body with a sample built from the current media type's schema. */
  def resetToSkeleton(): Unit =
    contents.lift(mediaTypeIndex.now()).flatMap(mt => mt.schema.filter(_ => isJson(mt))).foreach { s =>
      bodyText.set(JsonValues.sample(root, s, Nil, choose(None, explicitPicks.now())).spaces2)
    }

  /** Replaces the body with the named example of the current media type. */
  def loadExample(index: Int): Unit =
    contents.lift(mediaTypeIndex.now()).foreach { mt =>
      mt.examples.lift(index).foreach { case (_, ex) =>
        bodyText.set(if (isJson(mt)) ex.spaces2 else ex.asString.getOrElse(ex.spaces2))
      }
    }

  /** Switches the body to media type `index`, starting from that media type's initial body. */
  def selectMediaType(index: Int): Unit = {
    mediaTypeIndex.set(index)
    contents.lift(index).foreach(mt => bodyText.set(initialBody(mt)))
  }

  /** The alternative to use at each `oneOf`: the one the body matches, else the user's last pick,
    * else the first.
    */
  private def choose(body: Option[Json], picks: Map[String, Int])(path: SchemaPath, v: Variants): Int =
    body
      .flatMap(JsonValues.getAt(_, JsonValues.jsonPath(path)))
      .flatMap(JsonValues.matchVariant(root, v, _))
      .orElse(pickAt(picks, path, v))
      .getOrElse(0)

  private def pickAt(picks: Map[String, Int], path: SchemaPath, v: Variants): Option[Int] =
    picks.get(JsonValues.pathKey(path)).filter(v.options.indices.contains)

  /** Reads and edits [[bodyText]] by location within the request body's schema. Only meaningful while
    * a JSON media type is selected; the page does not offer it otherwise.
    *
    * Paths are [[JsonValues.SchemaPath]]s relative to the request body's schema.
    */
  object body {
    private val bodyJson: Signal[Option[Json]] = bodyText.signal.map(parseBody)

    private def schema: Option[Json] = contents.lift(mediaTypeIndex.now()).flatMap(_.schema)

    /** Given the path of a `oneOf` / `anyOf`, returns the index of the alternative to display. */
    def selected(path: SchemaPath, v: Variants): Signal[Int] =
      bodyJson.combineWith(explicitPicks.signal).map { case (b, picks) => choose(b, picks)(path, v) }.distinct

    /** Records that the user picked alternative `index` at `path`, and rewrites that part of the body.
      * Picks that the user made inside that alternative earlier are restored.
      */
    def select(path: SchemaPath, v: Variants, index: Int): Unit = {
      explicitPicks.update(_ + (JsonValues.pathKey(path) -> index))
      val json = parseBody(bodyText.now())
      val picks = explicitPicks.now()
      fill(
        path,
        (p, vv) =>
          if (p == path) index
          else {
            // Beneath `path`, the body still describes the alternative that is being replaced.
            val restored = if (p.startsWith(path)) pickAt(picks, p, vv) else None
            restored.getOrElse(choose(json, picks)(p, vv))
          },
      )
    }

    /** Whether the body has something at `path`. */
    def present(path: SchemaPath): Signal[Boolean] = valueAt(path).map(_.isDefined).distinct

    /** Adds a sample value at `path` if nothing is there, and removes what is there otherwise. */
    def toggle(path: SchemaPath): Unit =
      if (parseBody(bodyText.now()).exists(JsonValues.getAt(_, JsonValues.jsonPath(path)).isDefined)) remove(path)
      else fill(path)

    /** The value currently at `path`, or None if absent. */
    def valueAt(path: SchemaPath): Signal[Option[Json]] =
      bodyJson.map(_.flatMap(JsonValues.getAt(_, JsonValues.jsonPath(path)))).distinct

    /** Writes `value` at `path`. */
    def setValue(path: SchemaPath, value: Json): Unit = JsonValues.jsonPath(path) match {
      case Nil => bodyText.set(value.spaces2)
      case jp =>
        // Create missing parents first, so that they get their required properties (and, inside an
        // alternative, its discriminator) rather than being bare objects.
        if (parseBody(bodyText.now()).forall(JsonValues.getAt(_, jp.init).isEmpty)) fill(path)
        parseBody(bodyText.now()).foreach(json => bodyText.set(JsonValues.setAt(json, jp, value).spaces2))
    }

    /** Removes whatever is at `path`. */
    def remove(path: SchemaPath): Unit = JsonValues.jsonPath(path) match {
      case Nil => bodyText.set("")
      case jp => parseBody(bodyText.now()).foreach(json => bodyText.set(JsonValues.removeAt(json, jp).spaces2))
    }

    /** Puts a sample value at `path` if nothing is there (for example, `path` can name the array item
      * one past the end, or a new map key).
      */
    def add(path: SchemaPath): Unit =
      if (!parseBody(bodyText.now()).exists(JsonValues.getAt(_, JsonValues.jsonPath(path)).isDefined)) fill(path)

    private def fill(path: SchemaPath): Unit = fill(path, choose(parseBody(bodyText.now()), explicitPicks.now()))

    /** Makes the body contain a freshly generated value at `path`.
      *
      * The value is generated at the shallowest location along `path` that the body lacks (or at
      * `path` itself when every location exists), so missing parent objects are created with
      * their required properties. When the body is not valid JSON, the whole body is regenerated.
      */
    private def fill(path: SchemaPath, chooser: (SchemaPath, Variants) => Int): Unit =
      schema.foreach { rootSchema =>
        parseBody(bodyText.now()) match {
          case Some(b) =>
            val target = (1 to path.size).iterator
              .map(path.take)
              .find { prefix =>
                !JsonValues.isVariantStep(prefix.last) &&
                JsonValues.getAt(b, JsonValues.jsonPath(prefix)).isEmpty
              }
              .getOrElse(path)
            JsonValues.schemaAt(root, rootSchema, target).foreach { targetSchema =>
              val value = JsonValues.sample(root, targetSchema, target, chooser, forced = path)
              bodyText.set(JsonValues.setAt(b, JsonValues.jsonPath(target), value).spaces2)
            }
          case None =>
            bodyText.set(JsonValues.sample(root, rootSchema, Nil, chooser, forced = path).spaces2)
        }
      }
  }

  /** The request URL for the given parameter values, with unset parameters left as `{name}`. */
  def url(values: Map[(String, String), String]): String = {
    val path = operation.parameters.filter(_.in == "path").foldLeft(operation.path) { (acc, p) =>
      values.get(("path", p.name)).filter(_.nonEmpty) match {
        case Some(v) => acc.replace(s"{${p.name}}", js.URIUtils.encodeURIComponent(v))
        case None => acc
      }
    }
    val query = operation.parameters.filter(_.in == "query").flatMap { p =>
      values.get(("query", p.name)).filter(_.nonEmpty).map { v =>
        js.URIUtils.encodeURIComponent(p.name) + "=" + js.URIUtils.encodeURIComponent(v)
      }
    }
    absoluteBase + path + (if (query.isEmpty) "" else query.mkString("?", "&", ""))
  }

  private def absoluteBase: String = baseUrl.getOrElse(dom.window.location.origin)

  /** Headers the request will carry, given the parameter values and media type. */
  def headers(values: Map[(String, String), String], mt: Option[MediaType]): List[(String, String)] =
    mt.map(m => "Content-Type" -> m.contentType).toList ++
    operation.parameters
      .filter(_.in == "header")
      .flatMap(p => values.get(("header", p.name)).filter(_.nonEmpty).map(p.name -> _))

  /** A `curl` command equivalent to the request that [[send]] would make now, except that an
    * operation accepting a bearer token is authorized by the shell variable
    * [[bearerTokenVariable]] instead of by the browser's session cookie, and that the command
    * sends the cookie parameters the user filled in rather than the browser's cookies.
    */
  def curl: Signal[String] =
    paramValues.signal.combineWith(mediaType, bodyText.signal).map { case (values, mt, body) =>
      val q: String => String = s => "'" + s.replace("'", "'\\''") + "'"
      val cookies = operation.parameters
        .filter(_.in == "cookie")
        .flatMap(p => values.get(("cookie", p.name)).filter(_.nonEmpty).map(v => s"${p.name}=$v"))
      val parts = List(s"curl -X ${operation.method} ${q(url(values))}") ++
        (if (operation.acceptsBearerToken) List("-H \"Authorization: Bearer $" + bearerTokenVariable + "\"")
         else Nil) ++
        headers(values, mt).map { case (k, v) =>
          s"-H ${q(s"$k: $v")}"
        } ++
        (if (cookies.isEmpty) Nil else List(s"--cookie ${q(cookies.mkString("; "))}")) ++
        mt.filter(_ => body.nonEmpty).map(_ => s"--data-raw ${q(body)}").toList
      parts.mkString(" \\\n  ")
    }

  /** Sends the request described by the current state and records the outcome in [[result]].
    * Does nothing while a previous request is still in flight. Cookie parameters are not sent from
    * the state; the browser attaches its own cookies.
    */
  def send(): Unit = if (!sending.now()) {
    val values = paramValues.now()
    val missing = operation.parameters.filter { p =>
      p.required && p.in != "cookie" && values.get((p.in, p.name)).forall(_.isEmpty)
    }
    if (missing.nonEmpty) result.set(Some(RequestResult.NotSent(s"Fill in ${missing.map(_.name).mkString(", ")}.")))
    else {
      val mt = contents.lift(mediaTypeIndex.now())
      val reqHeaders = new dom.Headers()
      reqHeaders.set("Accept", "application/json, */*;q=0.8")
      headers(values, mt).foreach { case (k, v) => reqHeaders.set(k, v) }
      val init = new dom.RequestInit {
        this.method = operation.method.asInstanceOf[dom.HttpMethod]
        this.headers = reqHeaders
        this.credentials = dom.RequestCredentials.include
      }
      if (mt.isDefined) init.body = bodyText.now()

      sending.set(true)
      val started = dom.window.performance.now()

      dom
        .fetch(url(values), init)
        .toFuture
        .flatMap(response => response.text().toFuture.map(response -> _))
        .map[RequestResult] { case (response, responseText) =>
          if (response.status == 401) onUnauthorized()
          RequestResult.Received(
            status = response.status,
            statusText = response.statusText,
            millis = dom.window.performance.now() - started,
            contentType = Option(response.headers.get("Content-Type")).getOrElse(""),
            body = responseText,
          )
        }
        .recover { case e: Throwable => RequestResult.Failed(s"The request could not be sent: ${e.getMessage}") }
        .foreach { r =>
          result.set(Some(r))
          sending.set(false)
        }
    }
  }
}
