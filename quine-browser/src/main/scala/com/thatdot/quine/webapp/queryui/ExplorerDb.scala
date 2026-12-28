package com.thatdot.quine.webapp.queryui

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

import org.scalajs.dom
import org.scalajs.dom.{IDBCursor, IDBDatabase, IDBFactory, IDBKeyRange, IDBObjectStore, IDBTransactionMode, console}
import org.scalajs.macrotaskexecutor.MacrotaskExecutor

/** One page's connection to the explorer's IndexedDB database.
  *
  * Kept apart from [[ExplorerStore]] so that the sign-in check (`BrowserData.signIn`) can delete
  * other users' snapshots before anything settles this tab's identity: naming `ExplorerStore` runs
  * its initializer, which reads and writes the tab id in sessionStorage.
  *
  * @param connect opens a connection. Its argument receives the connection when it arrives after
  *                the returned Future already failed (see `onblocked` in [[SnapshotDb.browserConnect]])
  */
class SnapshotDb private[queryui] (connect: (IDBDatabase => Unit) => Future[IDBDatabase])(implicit
  ec: ExecutionContext,
) {

  import SnapshotDb._

  private var connection: Connection = Closed

  /** This page's open connection, if one is open. */
  def cached: Option[IDBDatabase] = connection match {
    case Open(db) => Some(db)
    case Closed | Opening(_) | ShutDown => None
  }

  /** This page's connection. Callers that arrive while it opens share the one connection: a second
    * connection would never be closed, and an open connection holds up another tab's version change.
    */
  def open(): Future[IDBDatabase] = connection match {
    case Open(db) => Future.successful(db)
    case Opening(pending) => pending
    case ShutDown => Future.failed(shutDownError)
    case Closed =>
      val opening = Promise[IDBDatabase]()
      connection = Opening(opening.future)
      connect { late =>
        val _ = adopt(late)
      }.onComplete {
        case Success(db) => opening.complete(adopt(db).toRight(shutDownError).toTry)
        case Failure(e) =>
          // A failed open leaves the page free to try again.
          connection match {
            case Opening(pending) if pending eq opening.future => connection = Closed
            case _ => ()
          }
          opening.failure(e)
      }
      opening.future
  }

  /** Make `db` this page's connection, unless the page is shut down or already has one. Yields the
    * connection to use, and closes `db` when that is not `db`.
    */
  private def adopt(db: IDBDatabase): Option[IDBDatabase] = connection match {
    case ShutDown =>
      db.close()
      None
    case Open(current) =>
      if (current ne db) db.close()
      Some(current)
    case Closed | Opening(_) =>
      connection = Open(db)
      Some(db)
  }

  /** Run `issue` in one readwrite transaction on the snapshot store. Resolves with the value of
    * `result` once the transaction is committed.
    *
    * Deletes entries rather than the database: `deleteDatabase` waits until every other tab
    * closes its connection, while a readwrite transaction runs alongside them.
    */
  private def inReadwrite[A](db: IDBDatabase)(issue: IDBObjectStore => Unit)(result: () => A): Future[A] =
    try {
      val done = Promise[A]()
      val tx = db.transaction(StoreName, IDBTransactionMode.readwrite)
      tx.oncomplete = (_: dom.Event) => { val _ = done.trySuccess(result()) }
      tx.onerror = (_: dom.ErrorEvent) => { val _ = done.tryFailure(new Exception("IndexedDB delete failed")) }
      tx.onabort = (_: dom.Event) => { val _ = done.tryFailure(new Exception("IndexedDB delete aborted")) }
      issue(tx.objectStore(StoreName))
      done.future
    } catch {
      case e: Exception => Future.failed(e)
    }

  /** Delete the snapshots, of every tab, whose key matches `p`. Resolves with how many were deleted.
    *
    * Walks the keys only: the values are whole snapshots.
    */
  private def deleteIn(db: IDBDatabase, p: String => Boolean): Future[Int] = {
    var deleted = 0
    inReadwrite(db) { store =>
      val request = store.openKeyCursor()
      request.onsuccess = (_: dom.IDBEvent[IDBCursor[IDBObjectStore]]) => {
        val cursor = request.result
        if (cursor != null) {
          val key = cursor.primaryKey
          if (p(key.asInstanceOf[String])) {
            val _ = store.delete(key)
            deleted += 1
          }
          cursor.continue()
        }
      }
    }(() => deleted)
  }

  def deleteWhere(p: String => Boolean): Future[Int] = open().flatMap(deleteIn(_, p))

  /** Refuse every later use of the database by this page, then delete the snapshots from key
    * `from` (included) to key `until` (excluded), then close the connection.
    *
    * With an open connection, the deletion is one request issued at once, with no step in between.
    * It is not certain to be committed: a browser aborts a transaction that is still waiting (for
    * example on another tab's transaction) when the page leaves. The caller records the deletion and
    * finishes it later (`BrowserData.pendingDeletionKey`).
    * Transactions this page issued earlier commit before the deletion, because readwrite
    * transactions on one store run in the order they are created. `close` waits for the deletion to
    * complete.
    */
  def deleteRangeThenShutDown(from: String, until: String): Future[Unit] = {
    def deleteThenClose(db: IDBDatabase): Future[Unit] = {
      val range = IDBKeyRange.bound(from, until, lowerOpen = false, upperOpen = true)
      val deletion = inReadwrite(db) { store =>
        val _ = store.delete(range)
      }(() => ())
      db.close()
      deletion
    }
    val open = cached
    // A connection that is still opening is closed when it arrives (see `adopt`).
    connection = ShutDown
    open.fold(connect(_.close()).flatMap(deleteThenClose))(deleteThenClose)
  }

  /** Close this page's connection and refuse every later open, so that the page cannot write the
    * state of a user who is no longer signed in back into the database (for example from the
    * `beforeunload` save) while it leaves.
    */
  def shutDown(): Unit = {
    cached.foreach(_.close())
    connection = ShutDown
  }
}

object SnapshotDb {

  private val Name = "thatdot.explorer"
  private val Version = 1d
  val StoreName = "snapshots"

  /** What a page has of its connection. */
  sealed private trait Connection
  private case object Closed extends Connection
  final private case class Opening(pending: Future[IDBDatabase]) extends Connection
  final private case class Open(db: IDBDatabase) extends Connection

  /** The user this page shows data for is no longer signed in: the page holds no connection and
    * opens none.
    */
  private case object ShutDown extends Connection

  private def shutDownError = new Exception("IndexedDB closed because the user is no longer signed in")

  /** A new connection to the browser's database.
    *
    * @param late receives the connection when it arrives after the caller already gave up (see
    *             `onblocked`)
    */
  private[queryui] def browserConnect(late: IDBDatabase => Unit): Future[IDBDatabase] =
    // Reading `indexedDB` and opening the database can both throw (for example in a sandboxed
    // frame). Callers recover from a failed Future, so a throw must become one.
    Try(dom.window.indexedDB.toOption).toOption.flatten match {
      case None => Future.failed(new Exception("IndexedDB not available"))
      case Some(factory) => Try(connectWith(factory, late)).fold(Future.failed, identity)
    }

  private def connectWith(factory: IDBFactory, late: IDBDatabase => Unit): Future[IDBDatabase] = {
    val promise = Promise[IDBDatabase]()
    val request = factory.open(Name, Version)

    request.onupgradeneeded = (_: dom.IDBVersionChangeEvent) => {
      val db = request.result
      if (!db.objectStoreNames.contains(StoreName))
        db.createObjectStore(StoreName)
    }

    request.onsuccess = (_: dom.IDBEvent[IDBDatabase]) => {
      val db = request.result
      if (!promise.trySuccess(db)) late(db)
    }

    request.onerror = (_: dom.ErrorEvent) => {
      console.warn("[Explorer] Failed to open IndexedDB")
      val _ = promise.tryFailure(new Exception("IndexedDB open failed"))
    }

    // Fired when a version upgrade is held up by another open connection. Fail this
    // caller rather than leave its Future pending forever; onsuccess can still fire
    // later (once the blocker closes) and hands the connection to `late`.
    request.onblocked = (_: dom.IDBVersionChangeEvent) => {
      console.warn("[Explorer] IndexedDB open blocked by another connection")
      val _ = promise.tryFailure(new Exception("IndexedDB open blocked"))
    }

    promise.future
  }
}

/** This page's connection to the explorer's database. */
object ExplorerDb extends SnapshotDb(SnapshotDb.browserConnect)(MacrotaskExecutor)
