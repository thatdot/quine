package com.thatdot.quine.webapp.util

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.scalajs.concurrent.JSExecutionContext
import scala.scalajs.js

import org.scalajs.dom
import org.scalajs.dom.window
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.quine.webapp.util.BrowserData._

/** The Web Storage half of `Storage`, kept in memory: the test jsdom (9.9) has no Web Storage. */
class MemoryStorage extends js.Object {
  private val entries = mutable.LinkedHashMap.empty[String, String]

  /** Every key that was set, in order. */
  val written: mutable.Buffer[String] = mutable.Buffer.empty
  def length: Int = entries.size
  def key(index: Int): String = entries.keys.drop(index).headOption.orNull
  def getItem(key: String): String = entries.getOrElse(key, null)
  def setItem(key: String, value: String): Unit = { written += key; entries.update(key, value) }
  def removeItem(key: String): Unit = { val _ = entries.remove(key) }
  def clear(): Unit = entries.clear()
}

/** Sign-in, sign-out, and what a page does when its user leaves, run on Web Storage kept in memory.
  * The test jsdom has no IndexedDB either, so the explorer snapshot operations are recorded, and
  * answer as each test says: these tests cover Web Storage, the owner record, the sign-in state, the
  * time limits, and the order of the steps.
  *
  * Each test has its own browser (storage) and its own pages, so no test depends on another.
  */
class BrowserDataStorageTest extends AsyncFunSuite with Matchers {

  // Some tests wait for a timer (the sign-out limit). ScalaTest's default context only runs what is
  // already queued, so it cannot wait for one.
  implicit override def executionContext: ExecutionContext = JSExecutionContext.queue

  private val appPath = "/app"
  private val userA = Scope.of(appPath, "subject-a", Set("read", "write"))
  private val userB = Scope.of(appPath, "subject-b", Set("read"))
  private val otherApp = Scope.of("/other-app", "subject-a", Set("read"))

  /** One browser: the storage its tabs share. Each tab is modelled with the same session area, which
    * is enough here: no test depends on one tab's session keys being hidden from another.
    */
  final private class Browser {
    val localMemory: MemoryStorage = new MemoryStorage()
    val localArea: dom.Storage = localMemory.asInstanceOf[dom.Storage]
    val sessionArea: dom.Storage = new MemoryStorage().asInstanceOf[dom.Storage]
    val storage: WebStorage = WebStorage(() => localArea, () => sessionArea)
    def local(key: String): Option[String] = Option(localArea.getItem(key))
    def session(key: String): Option[String] = Option(sessionArea.getItem(key))
    def owner(scope: Scope): Option[String] = local(ownerKey(scope.app))

    /** What another tab does to `key`: it stores `value`, or removes the key. */
    def otherTabWrites(key: String, value: Option[String]): Unit =
      value.fold(localArea.removeItem(key))(localArea.setItem(key, _))
  }

  /** A browser that user A used in this app and in another app, before and after scopes. */
  private def usedBrowser(): Browser = {
    val browser = new Browser
    import browser.{localArea, sessionArea}
    localArea.setItem(userA.prefix + "thatdot.query-editor.history", "[\"MATCH (n) RETURN n\"]")
    localArea.setItem(otherApp.prefix + "thatdot.query-editor.history", "[\"other app query\"]")
    localArea.setItem("thatdot.query-editor.history", "[\"query from before scopes\"]")
    localArea.setItem("bpc_scope", "cluster")
    localArea.setItem("unrelated.pref", "kept")
    localArea.setItem(ownerKey(userA.app), userA.user)
    localArea.setItem(ownerKey(otherApp.app), otherApp.user)
    sessionArea.setItem(userA.prefix + "thatdot.explorer.tabId", "tab-a")
    sessionArea.setItem("thatdot.explorer.tabId", "tab-before-scopes")
    browser
  }

  /** What a page asked of the explorer database, in order, and how the database answers. */
  final private class Explorer(
    deleted: Future[Int] = Future.successful(0),
    rangeDeleted: Future[Unit] = Future.unit,
  ) {
    val predicates: mutable.Buffer[String => Boolean] = mutable.Buffer.empty
    val ranges: mutable.Buffer[(String, String)] = mutable.Buffer.empty
    var shutDowns: Int = 0

    /** The one snapshot deletion the page asked for at sign-in. */
    def asked: String => Boolean = {
      predicates should have size 1
      predicates.head
    }
    val deletion: Future[Int] = deleted
    val snapshots: Snapshots = Snapshots(
      deleteWhere = p => { predicates += p; deleted },
      deleteThenShutDown = (from, until) => { ranges += ((from, until)); rangeDeleted },
      shutDown = () => shutDowns += 1,
    )
  }

  /** A database that never answers. */
  private def stuckExplorer(): Explorer = new Explorer(Future.never, Future.never)

  /** One tab of the app in `browser`, and the departures it told the UI of. */
  final private class Tab(browser: Browser, val explorer: Explorer = new Explorer) {
    val left: mutable.Buffer[Departure] = mutable.Buffer.empty
    val page: Page = new Page(browser.storage, explorer.snapshots)
    page.awaitSignIn(appPath, left += _)

    def signedIn(subject: String, permissions: Set[String]): Tab = {
      page.signIn(subject, permissions) shouldBe true
      this
    }
    def asUserA(): Tab = signedIn("subject-a", Set("read", "write"))
    def asUserB(): Tab = signedIn("subject-b", Set("read"))

    /** Another tab changes `key`, and the browser tells this tab at once. */
    def otherTabWrote(key: String, value: Option[String]): Unit = {
      browser.otherTabWrites(key, value)
      page.ownerChanged(Some(key))
    }
  }

  test("with no sign-in, keys keep their plain names") {
    val browser = new Browser
    val page = new Page(browser.storage, new Explorer().snapshots)
    page.signInState shouldBe SignIn.NoSignIn
    page.key("thatdot.query-editor.history") shouldBe "thatdot.query-editor.history"
    page.local.set("bpc_scope", "cluster")
    browser.local("bpc_scope") shouldBe Some("cluster")
    page.local.get("bpc_scope") shouldBe Some("cluster")
  }

  test("while the sign-in check has no answer, a request for a key fails") {
    val tab = new Tab(new Browser)
    tab.page.signInState shouldBe SignIn.AwaitingSignIn(userA.app)
    an[IllegalStateException] should be thrownBy tab.page.key("thatdot.explorer.tabId")
    an[IllegalStateException] should be thrownBy tab.page.session.set("thatdot.explorer.tabId", "tab-1")
    an[IllegalStateException] should be thrownBy tab.page.session.get("thatdot.explorer.tabId")
  }

  test("a page signs in once, and only after it said that the app has a sign-in") {
    val browser = new Browser
    an[IllegalStateException] should be thrownBy
    new Page(browser.storage, new Explorer().snapshots).signIn("subject-a", Set("read"))
    val tab = new Tab(browser).asUserA()
    an[IllegalStateException] should be thrownBy tab.page.signIn("subject-b", Set("read"))
  }

  test("a different user's sign-in deletes the earlier user's data in this app, and only that") {
    val browser = usedBrowser()
    val tab = new Tab(browser).asUserB()
    tab.page.signInState shouldBe SignIn.SignedIn(userB)
    browser.local(userA.prefix + "thatdot.query-editor.history") shouldBe None
    browser.session(userA.prefix + "thatdot.explorer.tabId") shouldBe None
    // The other app's user has their own session there.
    browser.local(otherApp.prefix + "thatdot.query-editor.history") shouldBe Some("[\"other app query\"]")
    browser.owner(otherApp) shouldBe Some(otherApp.user)
    browser.local("unrelated.pref") shouldBe Some("kept")
    browser.owner(userB) shouldBe Some(userB.user)
    // The snapshots of user A, of every tab, are asked to be deleted, and those of nobody else.
    val foreign = tab.explorer.asked
    foreign(userA.prefix + "tab-a:default") shouldBe true
    foreign(userB.prefix + "tab-b:default") shouldBe false
    foreign(otherApp.prefix + "tab-a:default") shouldBe false
  }

  test("the first sign-in to the app in a browser deletes the data stored with no scope, and later ones do not") {
    val browser = usedBrowser()
    val first = new Tab(browser).asUserB()
    // Written before scopes existed, so its owner is unknown.
    browser.local("thatdot.query-editor.history") shouldBe None
    browser.local("bpc_scope") shouldBe None
    browser.session("thatdot.explorer.tabId") shouldBe None
    first.explorer.asked("tab-1:default") shouldBe true
    browser.local(unscopedRemovedKey(userB.app)) shouldBe Some("1")
    first.explorer.deletion.map { _ =>
      browser.local(unscopedSnapshotsRemovedKey(userB.app)) shouldBe Some("1")
      // An app with no sign-in on the same origin writes its keys again.
      browser.localArea.setItem("thatdot.query-editor.history", "[\"no sign-in app query\"]")
      browser.sessionArea.setItem("thatdot.explorer.tabId", "tab-no-sign-in-app")
      val later = new Tab(browser).asUserA()
      browser.local("thatdot.query-editor.history") shouldBe Some("[\"no sign-in app query\"]")
      browser.session("thatdot.explorer.tabId") shouldBe Some("tab-no-sign-in-app")
      later.explorer.asked("tab-1:default") shouldBe false
      // The records this object keeps are not data with no scope.
      browser.owner(userA) shouldBe Some(userA.user)
      browser.local(unscopedRemovedKey(userA.app)) shouldBe Some("1")
      browser.local(unscopedSnapshotsRemovedKey(userA.app)) shouldBe Some("1")
    }
  }

  test("where the snapshot deletion always fails, Web Storage data with no scope is still deleted one time only") {
    val browser = usedBrowser()
    def noDatabase = new Explorer(deleted = Future.failed(new Exception("no database")))
    val failed = new Tab(browser, noDatabase).asUserB()
    browser.local("bpc_scope") shouldBe None
    failed.explorer.asked("tab-1:default") shouldBe true
    failed.explorer.deletion.failed.map { _ =>
      browser.local(unscopedRemovedKey(userB.app)) shouldBe Some("1")
      browser.local(unscopedSnapshotsRemovedKey(userB.app)) shouldBe None
      // An app with no sign-in on the same origin writes its keys again.
      browser.localArea.setItem("bpc_scope", "cluster")
      browser.sessionArea.setItem("thatdot.explorer.tabId", "tab-no-sign-in-app")
      val next = new Tab(browser, noDatabase).asUserB()
      browser.local("bpc_scope") shouldBe Some("cluster")
      browser.session("thatdot.explorer.tabId") shouldBe Some("tab-no-sign-in-app")
      // The snapshots with no scope are still there, so this sign-in asks again.
      next.explorer.asked("tab-1:default") shouldBe true
      next.explorer.deletion.failed.map(_ => browser.local(unscopedSnapshotsRemovedKey(userB.app)) shouldBe None)
    }.flatten
  }

  test("the snapshots with no scope are asked to be deleted at each sign-in until one deletion completes") {
    val browser = usedBrowser()
    // The browser aborts this one: the page leaves, or another tab holds the store.
    val aborted = new Tab(browser, stuckExplorer()).asUserB()
    aborted.explorer.asked("tab-1:default") shouldBe true
    browser.local(unscopedSnapshotsRemovedKey(userB.app)) shouldBe None
    val completed = new Tab(browser).asUserB()
    completed.explorer.asked("tab-1:default") shouldBe true
    completed.explorer.deletion.map { _ =>
      browser.local(unscopedSnapshotsRemovedKey(userB.app)) shouldBe Some("1")
      val later = new Tab(browser).asUserB()
      later.explorer.asked("tab-1:default") shouldBe false
      // The snapshots of other users of the app are still asked for, as at every sign-in.
      later.explorer.asked(userA.prefix + "tab-a:default") shouldBe true
    }
  }

  test("after sign-in, the UI's keys are in the signed-in user's scope") {
    val browser = new Browser
    val tab = new Tab(browser).asUserB()
    tab.page.key("thatdot.query-editor.history") shouldBe userB.prefix + "thatdot.query-editor.history"
    tab.page.local.set("bpc_scope", "cluster")
    tab.page.session.set("thatdot.explorer.tabId", "tab-b")
    browser.local(userB.prefix + "bpc_scope") shouldBe Some("cluster")
    browser.session(userB.prefix + "thatdot.explorer.tabId") shouldBe Some("tab-b")
    browser.local("bpc_scope") shouldBe None
    tab.page.local.get("bpc_scope") shouldBe Some("cluster")
    tab.page.session.get("thatdot.explorer.tabId") shouldBe Some("tab-b")
    tab.page.local.get("thatdot.explorer.tabId") shouldBe None
    tab.page.local.remove("bpc_scope")
    browser.local(userB.prefix + "bpc_scope") shouldBe None
  }

  test("the same user's sign-in keeps their data") {
    val browser = new Browser
    val _ = new Tab(browser).asUserB()
    browser.localArea.setItem(userB.prefix + "thatdot.query-editor.history", "[\"user B query\"]")
    browser.sessionArea.setItem(userB.prefix + "thatdot.explorer.tabId", "tab-b")
    val again = new Tab(browser).asUserB()
    browser.local(userB.prefix + "thatdot.query-editor.history") shouldBe Some("[\"user B query\"]")
    browser.session(userB.prefix + "thatdot.explorer.tabId") shouldBe Some("tab-b")
    browser.owner(userB) shouldBe Some(userB.user)
    again.explorer.asked(userB.prefix + "tab-b:default") shouldBe false
  }

  test("a permission change deletes the data stored under the old permissions") {
    val browser = new Browser
    val _ = new Tab(browser).asUserB()
    browser.localArea.setItem(userB.prefix + "thatdot.query-editor.history", "[\"user B query\"]")
    browser.sessionArea.setItem(userB.prefix + "thatdot.explorer.tabId", "tab-b")
    val more = new Tab(browser).signedIn("subject-b", Set("read", "write"))
    browser.local(userB.prefix + "thatdot.query-editor.history") shouldBe None
    browser.session(userB.prefix + "thatdot.explorer.tabId") shouldBe None
    browser.owner(userB) shouldBe Some(fingerprint("subject-b", Set("read", "write")))
    more.explorer.asked(userB.prefix + "tab-b:default") shouldBe true
  }

  test("sign-in records the user at once, and does not wait for a snapshot deletion that never completes") {
    val browser = usedBrowser()
    val tab = new Tab(browser, stuckExplorer()).asUserB()
    // The owner record does not wait for the snapshot deletion, so the earlier user's tabs stop.
    browser.owner(userB) shouldBe Some(userB.user)
    browser.local(userA.prefix + "thatdot.query-editor.history") shouldBe None
    browser.local(otherApp.prefix + "thatdot.query-editor.history") shouldBe Some("[\"other app query\"]")
    // The removal from Web Storage is on record at once too. The removal of the snapshots is not,
    // so the next sign-in asks again.
    browser.local(unscopedRemovedKey(userB.app)) shouldBe Some("1")
    browser.local(unscopedSnapshotsRemovedKey(userB.app)) shouldBe None
    tab.page.key("bpc_scope") shouldBe userB.prefix + "bpc_scope"
  }

  test("a page leaves when another tab records another user or a sign-out for its app, and only then") {
    def changed(key: String, newValue: Option[String]): Seq[Departure] = {
      val tab = new Tab(new Browser).asUserA()
      tab.otherTabWrote(key, newValue)
      tab.left.toSeq
    }
    changed(ownerKey(otherApp.app), Some(userB.user)) shouldBe empty
    changed(ownerKey(otherApp.app), Some(SignedOut)) shouldBe empty
    changed(ownerKey(otherApp.app), Some(SigningOut)) shouldBe empty
    changed(ownerKey(userA.app), Some(userA.user)) shouldBe empty
    changed(ownerKey(userA.app), None) shouldBe empty
    changed("thatdot.query-editor.history", Some(userB.user)) shouldBe empty
    changed(ownerKey(userA.app), Some(userB.user)) shouldBe Seq(Departure.Replaced)
    changed(ownerKey(userA.app), Some(SigningOut)) shouldBe Seq(Departure.SignedOut)
    changed(ownerKey(userA.app), Some(SignedOut)) shouldBe Seq(Departure.SignedOut)
  }

  test("a page leaves once: the second record of one sign-out, and a later sign-in, change nothing more") {
    val tab = new Tab(new Browser).asUserA()
    val owner = ownerKey(userA.app)
    tab.otherTabWrote(owner, Some(SigningOut))
    tab.otherTabWrote(owner, Some(SignedOut))
    tab.otherTabWrote(owner, Some(userB.user))
    tab.left.toSeq shouldBe Seq(Departure.SignedOut)
    tab.explorer.ranges.toSeq shouldBe Seq((userA.prefix, userA.end))
    tab.explorer.shutDowns shouldBe 0
  }

  test("a page that learns of the sign-out hides the app, deletes the user's data again, and records nothing") {
    val browser = new Browser
    val events = mutable.Buffer.empty[String]
    val explorer = new Explorer(rangeDeleted = Future.never)
    val page = new Page(
      browser.storage,
      explorer.snapshots.copy(deleteThenShutDown = (from, until) => {
        events += "delete snapshots"
        explorer.snapshots.deleteThenShutDown(from, until)
      }),
    )
    page.awaitSignIn(appPath, why => events += s"leave: $why")
    page.signIn("subject-b", Set("read")) shouldBe true
    // Saved by this page after the other tab deleted the scope.
    page.local.set("thatdot.explorer.lastGraph", "default")
    page.session.set("thatdot.explorer.selectedGraph", "default")
    browser.otherTabWrites(ownerKey(userB.app), Some(SigningOut))
    browser.localMemory.written.clear()
    page.ownerChanged(Some(ownerKey(userB.app)))
    // The app is hidden before the deletion, and does not wait for it.
    events.toSeq shouldBe Seq("leave: SignedOut", "delete snapshots")
    explorer.ranges.toSeq shouldBe Seq((userB.prefix, userB.end))
    browser.local(userB.prefix + "thatdot.explorer.lastGraph") shouldBe None
    browser.session(userB.prefix + "thatdot.explorer.selectedGraph") shouldBe None
    // Any write of the record would show here, also one of the same value.
    browser.localMemory.written should not contain ownerKey(userB.app)
    browser.owner(userB) shouldBe Some(SigningOut)
    page.signInState shouldBe SignIn.Departed(userB.app, Some(userB))
  }

  test("a page whose user was replaced stops its explorer writes, tells the UI, and stores nothing more") {
    val browser = new Browser
    val tab = new Tab(browser).asUserA()
    tab.page.local.set("bpc_scope", "cluster")
    tab.otherTabWrote(ownerKey(userA.app), Some(userB.user))
    tab.left.toSeq shouldBe Seq(Departure.Replaced)
    tab.explorer.shutDowns shouldBe 1
    // The new user's sign-in deleted this user's data. This page does not delete it again.
    tab.explorer.ranges shouldBe empty
    tab.page.local.set("bpc_lastRefresh", "1700000000000")
    browser.local(userA.prefix + "bpc_lastRefresh") shouldBe None
    tab.page.departed shouldBe true
  }

  test("after its user left, a page reads and stores nothing, and a late caller still gets a key") {
    val browser = new Browser
    val tab = new Tab(browser).asUserB()
    tab.page.local.set("bpc_scope", "cluster")
    tab.otherTabWrote(ownerKey(userB.app), Some(SignedOut))
    // Another tab of the same user, signed in again, saves under the same scope.
    browser.localArea.setItem(userB.prefix + "bpc_scope", "member-1")
    tab.page.local.get("bpc_scope") shouldBe None
    tab.page.local.set("bpc_scope", "cluster")
    tab.page.session.set("thatdot.explorer.selectedGraph", "default")
    tab.page.local.remove("bpc_scope")
    browser.local(userB.prefix + "bpc_scope") shouldBe Some("member-1")
    browser.session(userB.prefix + "thatdot.explorer.selectedGraph") shouldBe None
    tab.page.key("tab-b:default") shouldBe userB.prefix + "tab-b:default"
  }

  test("a sign-out recorded while the sign-in check is on its way keeps the page from signing in") {
    val browser = new Browser
    browser.localArea.setItem(ownerKey(userA.app), userA.user)
    browser.localArea.setItem(userA.prefix + "bpc_scope", "cluster")
    val tab = new Tab(browser)
    // Another app's sign-out, and a sign-in to this app, are not this user's sign-out.
    tab.otherTabWrote(ownerKey(otherApp.app), Some(SignedOut))
    tab.otherTabWrote(ownerKey(userA.app), Some(userB.user))
    tab.left shouldBe empty
    tab.otherTabWrote(ownerKey(userA.app), Some(SigningOut))
    tab.left.toSeq shouldBe Seq(Departure.SignedOut)
    // The check was answered before the server refused the session.
    tab.page.signIn("subject-a", Set("read", "write")) shouldBe false
    browser.owner(userA) shouldBe Some(SigningOut)
    tab.explorer.predicates shouldBe empty
    tab.page.signInState shouldBe SignIn.Departed(userA.app, None)
    an[IllegalStateException] should be thrownBy tab.page.key("bpc_scope")
    tab.page.local.get("bpc_scope") shouldBe None
  }

  test("a page restored from the back/forward cache leaves when its user is no longer the app's user, and only then") {
    def restoredWith(owner: Option[String]): Seq[Departure] = {
      val browser = new Browser
      val tab = new Tab(browser).asUserA()
      owner.fold(browser.localArea.removeItem(ownerKey(userA.app)))(browser.localArea.setItem(ownerKey(userA.app), _))
      tab.page.restored()
      tab.left.toSeq
    }
    restoredWith(Some(userA.user)) shouldBe empty
    restoredWith(None) shouldBe empty
    restoredWith(Some(SigningOut)) shouldBe Seq(Departure.SignedOut)
    restoredWith(Some(SignedOut)) shouldBe Seq(Departure.SignedOut)
    restoredWith(Some(userB.user)) shouldBe Seq(Departure.Replaced)
  }

  test("a page that signed the user out shows the signed-out view when it is restored, whoever signed in since") {
    val browser = new Browser
    val tab = new Tab(browser).asUserA()
    tab.page.signOut(() => Future.unit, limitMs = 50).map { _ =>
      // The same user signed in again in another tab.
      browser.localArea.setItem(ownerKey(userA.app), userA.user)
      tab.page.restored()
      tab.left.toSeq shouldBe Seq(Departure.SigningOut, Departure.SignedOut)
    }
  }

  test("a page that waits for the sign-in check does nothing when it is restored") {
    val tab = new Tab(usedBrowser())
    tab.page.restored()
    tab.left shouldBe empty
    tab.page.signInState shouldBe SignIn.AwaitingSignIn(userA.app)
  }

  test("a sign-out event that arrives after the same user signed in again changes nothing") {
    val browser = new Browser
    // A tab that the browser froze before the sign-out. The event waits for it.
    val frozen = new Tab(browser).asUserA()
    val stop = listen(frozen.page)
    val other = new Tab(browser).asUserA()
    other.page
      .signOut(() => Future.unit, limitMs = 10000)
      .map { _ =>
        browser.owner(userA) shouldBe Some(SignedOut)
        // The same user signs in again in the other tab, and works.
        val again = new Tab(browser).asUserA()
        again.page.local.set("bpc_scope", "cluster")
        again.page.session.set("thatdot.explorer.selectedGraph", "default")
        browser.owner(userA) shouldBe Some(userA.user)
        // The frozen tab runs again and gets the events of the sign-out.
        deliverStorageEvent(ownerKey(userA.app), Some(SigningOut))
        deliverStorageEvent(ownerKey(userA.app), Some(SignedOut))
        frozen.left shouldBe empty
        frozen.explorer.ranges shouldBe empty
        frozen.explorer.shutDowns shouldBe 0
        frozen.page.signInState shouldBe SignIn.SignedIn(userA)
        browser.local(userA.prefix + "bpc_scope") shouldBe Some("cluster")
        browser.session(userA.prefix + "thatdot.explorer.selectedGraph") shouldBe Some("default")
        browser.local(pendingDeletionKey(userA.app)) shouldBe None
        browser.owner(userA) shouldBe Some(userA.user)
      }
      // The page listens until the events were delivered: the future is not complete before that.
      .andThen { case _ => stop() }
  }

  test("a sign-out event that arrives after another user signed in makes the page reload, and deletes nothing") {
    val browser = new Browser
    val frozen = new Tab(browser).asUserA()
    // User A signed out, and user B signed in, before the tab ran again.
    browser.otherTabWrites(ownerKey(userA.app), Some(userB.user))
    browser.localArea.setItem(userB.prefix + "bpc_scope", "cluster")
    frozen.page.ownerChanged(Some(ownerKey(userA.app)))
    frozen.left.toSeq shouldBe Seq(Departure.Replaced)
    frozen.explorer.ranges shouldBe empty
    browser.local(userB.prefix + "bpc_scope") shouldBe Some("cluster")
    browser.local(pendingDeletionKey(userA.app)) shouldBe None
  }

  test("a sign-out event that arrives after a new sign-in does not keep a page from signing in") {
    val browser = new Browser
    browser.localArea.setItem(ownerKey(userA.app), userA.user)
    val tab = new Tab(browser)
    val stop = listen(tab.page)
    try {
      deliverStorageEvent(ownerKey(userA.app), Some(SigningOut))
      deliverStorageEvent(ownerKey(userA.app), Some(SignedOut))
      tab.left shouldBe empty
      tab.page.signIn("subject-a", Set("read", "write")) shouldBe true
    } finally stop()
  }

  /** The `storage` event of a change of `key` to `newValue`, with no change of the storage: jsdom
    * 9.9 has no `StorageEvent`, so a plain event of that type, with the fields of a real one.
    */
  private def deliverStorageEvent(key: String, newValue: Option[String]): Unit = {
    val e = new dom.Event("storage").asInstanceOf[js.Dynamic]
    e.key = key
    e.newValue = newValue.orNull[String]
    val _ = window.dispatchEvent(e.asInstanceOf[dom.Event])
  }

  /** Another tab changes `key` in `browser`, and the browser delivers the event at once. */
  private def storageEvent(browser: Browser, key: String, newValue: Option[String]): Unit = {
    browser.otherTabWrites(key, newValue)
    deliverStorageEvent(key, newValue)
  }

  /** What the browser delivers when it shows the page: jsdom 9.9 has no `PageTransitionEvent`, so a
    * plain event of that type, with the field the listener reads.
    */
  private def pageShow(persisted: Boolean): Unit = {
    val e = new dom.Event("pageshow").asInstanceOf[js.Dynamic]
    e.persisted = persisted
    val _ = window.dispatchEvent(e.asInstanceOf[dom.Event])
  }

  test("a page acts on the browser's storage and pageshow events until it stops listening") {
    val browser = new Browser
    val tab = new Tab(browser).asUserA()
    val stop = listen(tab.page)
    try {
      storageEvent(browser, ownerKey(otherApp.app), Some(SignedOut))
      storageEvent(browser, "thatdot.query-editor.history", Some(userB.user))
      // A first load, or a reload: the sign-in check runs.
      browser.localArea.setItem(ownerKey(userA.app), SignedOut)
      pageShow(persisted = false)
      tab.left shouldBe empty
      pageShow(persisted = true)
      tab.left.toSeq shouldBe Seq(Departure.SignedOut)
    } finally stop()
    val later = new Tab(browser).asUserA()
    val stopLater = listen(later.page)
    try {
      storageEvent(browser, ownerKey(userA.app), Some(userB.user))
      later.left.toSeq shouldBe Seq(Departure.Replaced)
    } finally stopLater()
    // Neither page listens any more.
    val unheard = new Tab(browser).asUserA()
    storageEvent(browser, ownerKey(userA.app), Some(SignedOut))
    pageShow(persisted = true)
    later.left.toSeq shouldBe Seq(Departure.Replaced)
    unheard.left shouldBe empty
  }

  test("sign-out hides the app, tells the other tabs, deletes the user's data, ends the session, and then records it") {
    val browser = usedBrowser()
    val events = mutable.Buffer.empty[String]
    val sessionEnded = Promise[Unit]()
    val explorer = new Explorer
    val page = new Page(browser.storage, explorer.snapshots)
    page.awaitSignIn(appPath, why => events += s"leave: $why, owner ${browser.owner(userA)}")
    page.signIn("subject-a", Set("read", "write")) shouldBe true
    page.local.set("thatdot.query-editor.history", "[\"MATCH (n) RETURN n\"]")
    page.session.set("thatdot.explorer.tabId", "tab-a")
    val signedOut = page.signOut(
      () => {
        events += s"end session, owner ${browser.owner(userA)}"
        sessionEnded.future
      },
      limitMs = 10000,
    )
    // All of this is done before sign-out waits for anything.
    events.toSeq shouldBe Seq(
      s"leave: SigningOut, owner ${Some(userA.user)}",
      s"end session, owner ${Some(SigningOut)}",
    )
    page.signInState shouldBe SignIn.Departed(userA.app, Some(userA))
    explorer.ranges.toSeq shouldBe Seq((userA.prefix, userA.end))
    browser.local(userA.prefix + "thatdot.query-editor.history") shouldBe None
    browser.session(userA.prefix + "thatdot.explorer.tabId") shouldBe None
    browser.local(otherApp.prefix + "thatdot.query-editor.history") shouldBe Some("[\"other app query\"]")
    browser.local("unrelated.pref") shouldBe Some("kept")
    signedOut.isCompleted shouldBe false
    // The server refuses the session only now.
    browser.owner(userA) shouldBe Some(SigningOut)
    sessionEnded.success(())
    signedOut.map { _ =>
      browser.owner(userA) shouldBe Some(SignedOut)
      browser.owner(otherApp) shouldBe Some(otherApp.user)
    }
  }

  test("sign-out resolves at the limit when neither the snapshot deletion nor the session's end completes") {
    val browser = new Browser
    val tab = new Tab(browser, stuckExplorer()).asUserB()
    tab.page.local.set("thatdot.query-editor.history", "[\"user B query\"]")
    val started = js.Date.now()
    tab.page.signOut(() => Future.never, limitMs = 50).map { _ =>
      (js.Date.now() - started) should be < 5000d
      tab.explorer.ranges.toSeq shouldBe Seq((userB.prefix, userB.end))
      browser.local(userB.prefix + "thatdot.query-editor.history") shouldBe None
      // The browser leaves for the logout endpoint next, so the other tabs are told all the same.
      browser.owner(userB) shouldBe Some(SignedOut)
    }
  }

  test("sign-out completes when the session's end fails, or throws") {
    def signOutWith(endSession: () => Future[Unit]): Future[Option[String]] = {
      val browser = new Browser
      val tab = new Tab(browser).asUserB()
      tab.page.signOut(endSession, limitMs = 10000).map(_ => browser.owner(userB))
    }
    for {
      failed <- signOutWith(() => Future.failed(new Exception("network")))
      threw <- signOutWith(() => throw new Exception("no fetch"))
    } yield {
      failed shouldBe Some(SignedOut)
      threw shouldBe Some(SignedOut)
    }
  }

  test("what a view stores while sign-out waits is not stored") {
    val browser = new Browser
    val tab = new Tab(browser, stuckExplorer()).asUserB()
    val signedOut = tab.page.signOut(() => Future.never, limitMs = 50)
    // A view that is still on the page, or a callback that outlived its view.
    tab.page.local.set("bpc_lastRefresh", "1700000000000")
    tab.page.session.set("thatdot.explorer.selectedGraph", "default")
    signedOut.map { _ =>
      browser.local(userB.prefix + "bpc_lastRefresh") shouldBe None
      browser.session(userB.prefix + "thatdot.explorer.selectedGraph") shouldBe None
    }
  }

  test("the snapshot deletion is on record from its start until it is committed") {
    val browser = new Browser
    val committed = Promise[Unit]()
    val tab = new Tab(browser, new Explorer(rangeDeleted = committed.future)).asUserB()
    browser.local(pendingDeletionKey(userB.app)) shouldBe None
    val signedOut = tab.page.signOut(() => Future.unit, limitMs = 10000)
    browser.local(pendingDeletionKey(userB.app)) shouldBe Some(userB.user)
    committed.success(())
    signedOut.map(_ => browser.local(pendingDeletionKey(userB.app)) shouldBe None)
  }

  test("a tab that learns of the sign-out records its own snapshot deletion until it is committed") {
    val browser = new Browser
    val committed = Promise[Unit]()
    val tab = new Tab(browser, new Explorer(rangeDeleted = committed.future)).asUserB()
    tab.otherTabWrote(ownerKey(userB.app), Some(SigningOut))
    browser.local(pendingDeletionKey(userB.app)) shouldBe Some(userB.user)
    committed.success(())
    committed.future.map(_ => browser.local(pendingDeletionKey(userB.app)) shouldBe None)
  }

  test("a snapshot deletion that the browser aborted is finished by the next page of the app") {
    val browser = new Browser
    // The page leaves for the logout endpoint at the limit, and the browser aborts the deletion.
    val leaving = new Tab(browser, stuckExplorer()).asUserB()
    leaving.page.signOut(() => Future.unit, limitMs = 50).flatMap { _ =>
      browser.local(pendingDeletionKey(userB.app)) shouldBe Some(userB.user)
      // The next page, before its sign-in check has an answer.
      val next = new Tab(browser)
      val finishing = next.explorer.asked
      finishing(userB.prefix + "tab-b:default") shouldBe true
      finishing(userA.prefix + "tab-a:default") shouldBe false
      finishing(otherApp.prefix + "tab-b:default") shouldBe false
      finishing("tab-1:default") shouldBe false
      next.explorer.deletion.map { _ =>
        browser.local(pendingDeletionKey(userB.app)) shouldBe None
        // Nothing is left to finish.
        new Tab(browser).explorer.predicates shouldBe empty
      }
    }
  }

  test("a deletion that could not be finished stays on record, and so does one that another sign-out recorded since") {
    val browser = new Browser
    browser.localArea.setItem(pendingDeletionKey(userB.app), userB.user)
    val failed = new Tab(browser, new Explorer(deleted = Future.failed(new Exception("no database"))))
    val slow = Promise[Int]()
    val overtaken = new Tab(browser, new Explorer(deleted = slow.future))
    failed.explorer.deletion.failed.flatMap { _ =>
      browser.local(pendingDeletionKey(userB.app)) shouldBe Some(userB.user)
      // User A signs out in another tab, and that deletion is aborted too.
      browser.localArea.setItem(pendingDeletionKey(userA.app), userA.user)
      slow.success(3)
      overtaken.explorer.deletion.map(_ => browser.local(pendingDeletionKey(userA.app)) shouldBe Some(userA.user))
    }
  }

  test("the record of a snapshot deletion is not data with no scope: the first sign-in keeps it") {
    val browser = usedBrowser()
    browser.localArea.setItem(pendingDeletionKey(userA.app), userA.user)
    val tab = new Tab(browser, stuckExplorer()).asUserB()
    browser.local("bpc_scope") shouldBe None
    browser.local(pendingDeletionKey(userA.app)) shouldBe Some(userA.user)
    // Two deletions were asked for: the one on record, then the sign-in's own.
    tab.explorer.predicates should have size 2
  }

  test("a tab that signed the user in again during a sign-out leaves when the session's end is recorded") {
    val browser = new Browser
    val leaving = new Tab(browser).asUserA()
    val sessionEnded = Promise[Unit]()
    val signedOut = leaving.page.signOut(() => sessionEnded.future, limitMs = 10000)
    browser.owner(userA) shouldBe Some(SigningOut)
    // The user reloads another tab. The server has not refused the session yet, so the tab signs in.
    val reloaded = new Tab(browser).asUserA()
    browser.owner(userA) shouldBe Some(userA.user)
    reloaded.page.local.set("bpc_scope", "cluster")
    sessionEnded.success(())
    signedOut.map { _ =>
      // The record changed, so the browser sends the reloaded tab a `storage` event.
      browser.owner(userA) shouldBe Some(SignedOut)
      reloaded.page.ownerChanged(Some(ownerKey(userA.app)))
      reloaded.left.toSeq shouldBe Seq(Departure.SignedOut)
      browser.local(userA.prefix + "bpc_scope") shouldBe None
    }
  }

  test("a second sign-out completes, so a second click on Logout still leaves") {
    val browser = new Browser
    val tab = new Tab(browser).asUserA()
    var sessionsEnded = 0
    def endSession(): Future[Unit] = { sessionsEnded += 1; Future.unit }
    for {
      _ <- tab.page.signOut(() => endSession(), limitMs = 10000)
      _ <- tab.page.signOut(() => endSession(), limitMs = 10000)
    } yield {
      browser.owner(userA) shouldBe Some(SignedOut)
      sessionsEnded shouldBe 1
      tab.left.toSeq shouldBe Seq(Departure.SigningOut)
      tab.explorer.ranges should have size 1
    }
  }

  test("sign-out with no sign-in, and before the sign-in check has an answer, does nothing") {
    val browser = new Browser
    val noSignIn = new Page(browser.storage, new Explorer().snapshots)
    val waiting = new Tab(browser)
    for {
      _ <- noSignIn.signOut(() => fail("no session to end"), limitMs = 10000)
      _ <- waiting.page.signOut(() => fail("no session to end"), limitMs = 10000)
    } yield {
      browser.owner(userA) shouldBe None
      waiting.left shouldBe empty
      waiting.explorer.ranges shouldBe empty
    }
  }

  test("atMost resolves when the work completes, before the limit") {
    val started = js.Date.now()
    // Qualified: ScalaTest's inspectors have an `atMost` too.
    BrowserData.atMost(10000, "test work")(Future.unit).map(_ => (js.Date.now() - started) should be < 5000d)
  }
}
