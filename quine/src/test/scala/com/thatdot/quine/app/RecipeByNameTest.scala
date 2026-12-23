package com.thatdot.quine.app

import java.net.{InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, Executors}

import scala.concurrent.duration.DurationInt
import scala.util.Using

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.{BeforeAndAfterAll, EitherValues}

import com.thatdot.api.v2.ProductVersion

/** Looks recipes up by name against a local stand-in for the recipe service, which answers each way the real one can */
class RecipeByNameTest extends AnyFunSuite with EitherValues with BeforeAndAfterAll {

  private val recipeYaml = "version: 1\ntitle: Served Recipe\n"
  private val lastUserAgent = new AtomicReference[String]()
  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
  private lazy val base = s"http://127.0.0.1:${server.getAddress.getPort}"
  private val executor = Executors.newCachedThreadPool()
  // Holds a stalled answer back until the suite ends
  private val suiteEnded = new CountDownLatch(1)

  private def stall(exchange: HttpExchange): Unit = {
    suiteEnded.await()
    exchange.close()
  }

  private def respond(exchange: HttpExchange, status: Int, location: Option[String] = None, body: String = ""): Unit = {
    lastUserAgent.set(exchange.getRequestHeaders.getFirst("User-Agent"))
    location.foreach(exchange.getResponseHeaders.set("Location", _))
    val bytes = body.getBytes(UTF_8)
    exchange.sendResponseHeaders(status, if (bytes.isEmpty) -1 else bytes.length.toLong)
    if (bytes.nonEmpty) exchange.getResponseBody.write(bytes)
    exchange.close()
  }

  override def beforeAll(): Unit = {
    server.createContext(
      "/",
      (exchange: HttpExchange) =>
        exchange.getRequestURI.getPath match {
          case "/served" | "/content/redirected.yaml" => respond(exchange, 200, body = recipeYaml)
          case "/redirected" => respond(exchange, 301, Some(s"$base/content/redirected.yaml"))
          case "/redirected-elsewhere" => respond(exchange, 301, Some(s"$base/elsewhere/recipe.yaml"))
          case "/redirected-nowhere" => respond(exchange, 301)
          case "/missing-today" => respond(exchange, 302, Some("https://app.rebrandly.com/broken-links"))
          case "/stalled" | "/content/stalled.yaml" => stall(exchange)
          case "/redirected-stalled" => respond(exchange, 301, Some(s"$base/content/stalled.yaml"))
          case "/broken" => respond(exchange, 500)
          case _ => respond(exchange, 404)
        },
    )
    server.setExecutor(executor)
    server.start()
  }

  override def afterAll(): Unit = {
    suiteEnded.countDown()
    server.stop(0)
    executor.shutdown()
  }

  private def lookup(name: String, product: ProductVersion = ProductVersion.Oss) =
    RecipeLoader.loadJsonByName(name, product, s"$base/", s"$base/content/")

  private def title(name: String): String =
    lookup(name).value.hcursor.get[String]("title").value

  test("a recipe the service answers with is read from the response") {
    assert(title("served") == "Served Recipe")
  }

  test("a recipe the service redirects to is read from the redirect location") {
    assert(title("redirected") == "Served Recipe")
  }

  test("a redirect outside the expected location is refused") {
    assert(lookup("redirected-elsewhere").left.value == Seq(s"Unexpected redirect URL $base/elsewhere/recipe.yaml"))
    assert(lookup("redirected-nowhere").left.value == Seq("Unexpected redirect URL (none)"))
  }

  test("a name with no recipe is reported as missing, however the service says so") {
    val expected = (name: String) => Seq(s"Recipe $name does not exist; please visit https://quine.io/recipes")
    assert(lookup("missing").left.value == expected("missing"))
    assert(lookup("missing-today").left.value == expected("missing-today"))
  }

  test("any other answer is reported with its status") {
    assert(lookup("broken").left.value == Seq(s"Unexpected response code 500 from URL $base/broken"))
  }

  test("a service or a redirect location that stops answering is reported as a timeout") {
    val impatient = (name: String) =>
      RecipeLoader.loadJsonByName(name, ProductVersion.Oss, s"$base/", s"$base/content/", 200.millis).left.value
    assert(impatient("stalled") == Seq(s"The recipe service at $base did not answer in time"))
    assert(impatient("redirected-stalled") == Seq(s"The server at $base did not answer in time"))
  }

  test("a service that refuses the connection is reported as unreachable") {
    val closedPort = Using.resource(new ServerSocket(0))(_.getLocalPort)
    val nobody = s"http://127.0.0.1:$closedPort"
    val result = RecipeLoader.loadJsonByName("served", ProductVersion.Oss, s"$nobody/", s"$nobody/content/")
    assert(result.left.value == Seq(s"Could not connect to the recipe service at $nobody"))
  }

  test("a blank recipe identifying string is refused without a lookup") {
    val expected =
      Seq("No recipe was named: give a recipe name, a file or a URL. Recipes are listed at https://quine.io/recipes")
    assert(RecipeLoader.loadRecipeJson("", ProductVersion.Oss).left.value == expected)
    assert(RecipeLoader.loadRecipeJson("  ", ProductVersion.Oss).left.value == expected)
  }

  test("the lookup names the product and its version") {
    lookup("served")
    assert(lastUserAgent.get == s"Quine/${QuineBuildInfo.version} (oss)")
    lookup("served", ProductVersion.Enterprise)
    assert(lastUserAgent.get == s"Quine/${QuineBuildInfo.version} (enterprise)")
  }
}
