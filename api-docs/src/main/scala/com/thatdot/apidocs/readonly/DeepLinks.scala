package com.thatdot.apidocs.readonly

import scala.scalajs.js.URIUtils
import scala.util.Try
import scala.util.matching.Regex

/** Links to the operations of a docs page, made with the hash of the page's URL. Such a hash has one of
  * two forms:
  *
  *  - `#/operations/<operationId>`
  *  - `#/paths/<METHOD>/<path>`, such as `#/paths/GET/api/v1/ingest/%7Bname%7D`
  */
object DeepLinks {

  /** Returns the hash that links to `op`. It names `op` by its id, unless `op` has no id or shares it with
    * an earlier operation.
    */
  def hashOf(spec: ApiSpec, op: Operation): String =
    op.operationId.filter(id => spec.operations.find(_.operationId.contains(id)).contains(op)) match {
      case Some(id) => "#/operations/" + URIUtils.encodeURIComponent(id)
      case None => s"#/paths/${op.method}${URIUtils.encodeURI(op.path)}"
    }

  /** Returns the operation that `hash` links to. Ignores a second `#` in `hash` and anything after it. */
  def operationAt(spec: ApiSpec, hash: String): Option[Operation] =
    "#" + hash.stripPrefix("#").takeWhile(_ != '#') match {
      case ById(id) => decode(id).flatMap(i => spec.operations.find(_.operationId.contains(i)))
      case ByPath(httpMethod, path) =>
        decode(path).flatMap(p => spec.operations.find(op => op.method == httpMethod && op.path == p))
      case _ => None
    }

  /** Whether `hash` is for the docs page to act on. A nonempty hash that does not begin with `#/` belongs to
    * something else on the host page.
    */
  def isForDocs(hash: String): Boolean = hash.length <= 1 || hash.startsWith("#/")

  private val ById: Regex = "#/operations/(.+)".r
  private val ByPath: Regex = "#/paths/([A-Z]+)(/.*)".r

  /** Undoes percent-encoding. None if `text` is malformed. */
  private def decode(text: String): Option[String] = Try(URIUtils.decodeURIComponent(text)).toOption
}
