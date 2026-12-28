package com.thatdot.quine.webapp.queryui

import scala.collection.mutable
import scala.concurrent.{Future, Promise}
import scala.scalajs.js

import org.scalajs.dom.IDBDatabase
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

/** How a page holds its connection to the explorer database: one connection however many callers
  * open it at once, a new attempt after a failed one, and none after the page shut it down.
  *
  * The test jsdom has no IndexedDB, so the connections here are stand-ins that only count their
  * `close` calls, and each test opens them when it chooses. Each test has its own [[SnapshotDb]].
  */
class SnapshotDbTest extends AsyncFunSuite with Matchers {

  /** A stand-in for an open connection. */
  final private class Connection {
    var closes: Int = 0
    val db: IDBDatabase =
      js.Dynamic.literal(close = (() => closes += 1): js.Function0[Unit]).asInstanceOf[IDBDatabase]
  }

  /** A browser whose connection requests the test answers, in the order they were made. */
  final private class Browser {
    val requests: mutable.Buffer[Promise[IDBDatabase]] = mutable.Buffer.empty
    val lateHandlers: mutable.Buffer[IDBDatabase => Unit] = mutable.Buffer.empty
    val page: SnapshotDb = new SnapshotDb(late => {
      lateHandlers += late
      val request = Promise[IDBDatabase]()
      requests += request
      request.future
    })
  }

  private val shutDownMessage = "IndexedDB closed because the user is no longer signed in"

  test("callers that open while a connection is opening share that one connection") {
    val browser = new Browser
    val connection = new Connection
    val first = browser.page.open()
    val second = browser.page.open()
    browser.requests should have size 1
    browser.page.cached shouldBe None
    browser.requests.head.success(connection.db)
    for {
      a <- first
      b <- second
      c <- browser.page.open()
    } yield {
      a shouldBe theSameInstanceAs(connection.db)
      b shouldBe theSameInstanceAs(connection.db)
      c shouldBe theSameInstanceAs(connection.db)
      browser.requests should have size 1
      browser.page.cached.map(_ eq connection.db) shouldBe Some(true)
      connection.closes shouldBe 0
    }
  }

  test("after a failed open, the next caller tries again") {
    val browser = new Browser
    val connection = new Connection
    val failed = browser.page.open()
    browser.requests.head.failure(new Exception("IndexedDB open failed"))
    failed.failed.flatMap { e =>
      e.getMessage shouldBe "IndexedDB open failed"
      val retried = browser.page.open()
      browser.requests should have size 2
      browser.requests(1).success(connection.db)
      retried.map(_ shouldBe theSameInstanceAs(connection.db))
    }
  }

  test("a connection that arrives after its open failed becomes the page's connection") {
    val browser = new Browser
    val connection = new Connection
    val blocked = browser.page.open()
    browser.requests.head.failure(new Exception("IndexedDB open blocked"))
    blocked.failed.flatMap { _ =>
      browser.lateHandlers.head(connection.db)
      browser.page.cached.map(_ eq connection.db) shouldBe Some(true)
      browser.page.open().map { db =>
        db shouldBe theSameInstanceAs(connection.db)
        browser.requests should have size 1
        connection.closes shouldBe 0
      }
    }
  }

  test("a late connection is closed when the page already has another") {
    val browser = new Browser
    val late = new Connection
    val current = new Connection
    val blocked = browser.page.open()
    browser.requests.head.failure(new Exception("IndexedDB open blocked"))
    blocked.failed.flatMap { _ =>
      val retried = browser.page.open()
      browser.requests(1).success(current.db)
      retried.map { db =>
        browser.lateHandlers.head(late.db)
        db shouldBe theSameInstanceAs(current.db)
        browser.page.cached.map(_ eq current.db) shouldBe Some(true)
        late.closes shouldBe 1
        current.closes shouldBe 0
      }
    }
  }

  test("after shut-down the page's connection is closed, and every open fails without a request") {
    val browser = new Browser
    val connection = new Connection
    val opened = browser.page.open()
    browser.requests.head.success(connection.db)
    opened.flatMap { _ =>
      browser.page.shutDown()
      connection.closes shouldBe 1
      browser.page.cached shouldBe None
      browser.page.open().failed.map { e =>
        e.getMessage shouldBe shutDownMessage
        browser.requests should have size 1
      }
    }
  }

  test("a connection that arrives after shut-down is closed, and its callers fail") {
    val browser = new Browser
    val connection = new Connection
    val first = browser.page.open()
    val second = browser.page.open()
    browser.page.shutDown()
    browser.requests.head.success(connection.db)
    for {
      a <- first.failed
      b <- second.failed
    } yield {
      a.getMessage shouldBe shutDownMessage
      b.getMessage shouldBe shutDownMessage
      connection.closes shouldBe 1
      browser.page.cached shouldBe None
    }
  }

  test("a late connection that arrives after shut-down is closed") {
    val browser = new Browser
    val connection = new Connection
    val blocked = browser.page.open()
    browser.requests.head.failure(new Exception("IndexedDB open blocked"))
    blocked.failed.map { _ =>
      browser.page.shutDown()
      browser.lateHandlers.head(connection.db)
      connection.closes shouldBe 1
      browser.page.cached shouldBe None
    }
  }

  test("the range deletion shuts the page down at once, on a connection of its own when none is open") {
    val browser = new Browser
    val pending = new Connection
    val opening = browser.page.open()
    val deletion = browser.page.deleteRangeThenShutDown("a", "b")
    // The deletion does not wait for the connection that was opening: it asks for one itself.
    browser.requests should have size 2
    browser.requests(1).failure(new Exception("IndexedDB open failed"))
    browser.requests.head.success(pending.db)
    for {
      refused <- opening.failed
      failed <- deletion.failed
      later <- browser.page.open().failed
    } yield {
      refused.getMessage shouldBe shutDownMessage
      failed.getMessage shouldBe "IndexedDB open failed"
      later.getMessage shouldBe shutDownMessage
      pending.closes shouldBe 1
      browser.requests should have size 2
    }
  }

  test("an open that fails at once, with no request pending, still lets the next caller try again") {
    var attempts = 0
    val connection = new Connection
    val page = new SnapshotDb(_ => {
      attempts += 1
      if (attempts == 1) Future.failed(new Exception("IndexedDB not available")) else Future.successful(connection.db)
    })
    page.open().failed.flatMap { e =>
      e.getMessage shouldBe "IndexedDB not available"
      page.open().map { db =>
        db shouldBe theSameInstanceAs(connection.db)
        attempts shouldBe 2
      }
    }
  }
}
