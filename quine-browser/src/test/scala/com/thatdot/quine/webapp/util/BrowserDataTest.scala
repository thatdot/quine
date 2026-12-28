package com.thatdot.quine.webapp.util

import scala.scalajs.js

import org.scalajs.dom
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.thatdot.quine.webapp.util.BrowserData._

/** The rules of [[BrowserData]] that need no browser: which keys the UI owns, how a scope and its
  * keys are named, which stored data a sign-in must delete, and what a change of an owner record
  * means to a page. `BrowserDataStorageTest` covers the steps that use them.
  */
class BrowserDataTest extends AnyFunSuite with Matchers {

  private val app = appId("/app")
  private val otherApp = appId("/other-app")
  private val userA = fingerprint("subject-a", Set("read", "write", "admin"))
  private val userB = fingerprint("subject-b", Set("admin"))
  private val userAScope = Scope(app, userA)
  private val userBScope = Scope(app, userB)

  test("every key the UI writes with no scope is recognized as a UI key") {
    val written = Seq(
      "thatdot.explorer.tabId",
      "thatdot.explorer.selectedGraph",
      "thatdot.explorer.lastGraph",
      "thatdot.explorer.enabledTaps.default",
      "thatdot.explorer.graphMenuHidden.default",
      "thatdot.query-editor.history",
      "bpc_lastRefresh",
      "bpc_namespaces",
      "bpc_scope",
    )
    all(written.map(isUiKey)) shouldBe true
  }

  test("keys of other applications on the same origin are not UI keys") {
    Seq("coreui-free-theme", "thatdotx", "THATDOT.explorer.tabId", "bpc", "", "my.thatdot.key")
      .map(isUiKey) shouldBe Seq.fill(6)(false)
  }

  test("the fingerprint is 16 hex characters and stable") {
    userA should fullyMatch regex "[0-9a-f]{16}"
    fingerprint("subject-a", Set("admin", "write", "read")) shouldBe userA
  }

  test("the fingerprint changes with the subject") {
    fingerprint("subject-a", Set("read")) should not be fingerprint("subject-b", Set("read"))
  }

  test("the fingerprint changes when the permissions change") {
    val before = fingerprint("subject-a", Set("read", "write"))
    fingerprint("subject-a", Set("write")) should not be before
    fingerprint("subject-a", Set("read", "write", "admin")) should not be before
  }

  test("the fingerprint does not run the subject into the permissions") {
    fingerprint("ab", Set("c")) should not be fingerprint("a", Set("bc"))
    fingerprint("a", Set("b", "c")) should not be fingerprint("a", Set("b\u0000c"))
  }

  test("the app id is 8 hex characters, stable, and differs between base paths") {
    app should fullyMatch regex "[0-9a-f]{8}"
    appId("/app") shouldBe app
    Seq(appId(""), appId("/app"), appId("/app/"), appId("/other-app")).distinct should have size 4
  }

  test("a scope is built from the base path, the subject, and the permissions") {
    Scope.of("/app", "subject-b", Set("admin")) shouldBe userBScope
  }

  test("with no scope, a key keeps its plain name") {
    scopedKey(None, "thatdot.query-editor.history") shouldBe "thatdot.query-editor.history"
    scopedKey(None, "bpc_scope") shouldBe "bpc_scope"
  }

  test("a scoped key splits back into its scope and its plain name") {
    val key = scopedKey(Some(userBScope), "thatdot.explorer.tabId")
    key shouldBe s"thatdot.scope.$app.$userB/thatdot.explorer.tabId"
    Scope.split(key) shouldBe Some((userBScope, "thatdot.explorer.tabId"))
    baseOf(key) shouldBe "thatdot.explorer.tabId"
  }

  test("a snapshot key keeps its tab id and namespace after the scope") {
    val key = scopedKey(Some(userBScope), "tab-1a-2b:default")
    baseOf(key) shouldBe "tab-1a-2b:default"
    baseOf("tab-1a-2b:default") shouldBe "tab-1a-2b:default"
  }

  test("a key that only looks scoped has no scope") {
    Seq(
      "thatdot.scope.",
      s"thatdot.scope.$app",
      s"thatdot.scope.$app.$userB",
      s"thatdot.scope.XYZ.$userB/thatdot.explorer.tabId",
      s"thatdot.scope.$app.$userB.thatdot.explorer.tabId",
    ).map(Scope.split) shouldBe Seq.fill(5)(None)
  }

  test("another user's keys in the same app are foreign") {
    foreignKey(userBScope)(scopedKey(Some(userAScope), "thatdot.query-editor.history")) shouldBe true
    foreignSnapshot(userBScope, unscoped = false)(scopedKey(Some(userAScope), "tab-1:default")) shouldBe true
    foreignSnapshot(userBScope, unscoped = true)(scopedKey(Some(userAScope), "tab-1:default")) shouldBe true
  }

  test("the user's own keys are not foreign") {
    foreignKey(userBScope)(scopedKey(Some(userBScope), "thatdot.query-editor.history")) shouldBe false
    foreignSnapshot(userBScope, unscoped = false)(scopedKey(Some(userBScope), "tab-1:default")) shouldBe false
    foreignSnapshot(userBScope, unscoped = true)(scopedKey(Some(userBScope), "tab-1:default")) shouldBe false
  }

  test("the keys of another app are not foreign, whoever they belong to") {
    // That app has its own session: its user may still be signed in.
    val elsewhere = Scope(otherApp, userA)
    foreignKey(userBScope)(scopedKey(Some(elsewhere), "thatdot.query-editor.history")) shouldBe false
    foreignSnapshot(userBScope, unscoped = false)(scopedKey(Some(elsewhere), "tab-1:default")) shouldBe false
    foreignSnapshot(userBScope, unscoped = true)(scopedKey(Some(elsewhere), "tab-1:default")) shouldBe false
  }

  test("keys with no scope are not foreign: a key does not say whether an app with no sign-in wrote it") {
    foreignKey(userBScope)("thatdot.query-editor.history") shouldBe false
    foreignKey(userBScope)("bpc_scope") shouldBe false
    foreignKey(userBScope)("coreui-free-theme") shouldBe false
    foreignKey(userBScope)(ownerKey(app)) shouldBe false
    foreignKey(userBScope)(ownerKey(otherApp)) shouldBe false
  }

  test("a snapshot with no scope is foreign only while the data with no scope is to be removed") {
    foreignSnapshot(userBScope, unscoped = true)("tab-1:default") shouldBe true
    foreignSnapshot(userBScope, unscoped = false)("tab-1:default") shouldBe false
  }

  test("the UI keys with no scope that hold data are the unscoped keys") {
    unscopedKey("thatdot.query-editor.history") shouldBe true
    unscopedKey("thatdot.explorer.tabId") shouldBe true
    unscopedKey("bpc_scope") shouldBe true
  }

  test("scoped keys, the records of this object, and the keys of other applications are not unscoped keys") {
    unscopedKey(scopedKey(Some(userAScope), "thatdot.query-editor.history")) shouldBe false
    unscopedKey(scopedKey(Some(Scope(otherApp, userA)), "bpc_scope")) shouldBe false
    unscopedKey(ownerKey(app)) shouldBe false
    unscopedKey(ownerKey(otherApp)) shouldBe false
    unscopedKey(unscopedRemovedKey(app)) shouldBe false
    unscopedKey(unscopedRemovedKey(otherApp)) shouldBe false
    unscopedKey(unscopedSnapshotsRemovedKey(app)) shouldBe false
    unscopedKey(unscopedSnapshotsRemovedKey(otherApp)) shouldBe false
    unscopedKey(pendingDeletionKey(app)) shouldBe false
    unscopedKey(pendingDeletionKey(otherApp)) shouldBe false
    unscopedKey("coreui-free-theme") shouldBe false
  }

  test("a tab must leave, and reload, when another user becomes the app's user") {
    departure(userAScope, Some(ownerKey(app)), Some(userB)) shouldBe Some(Departure.Replaced)
  }

  test("a tab must leave, and not reload, when its user signs out in another tab") {
    departure(userAScope, Some(ownerKey(app)), Some(SigningOut)) shouldBe Some(Departure.SignedOut)
    departure(userAScope, Some(ownerKey(app)), Some(SignedOut)) shouldBe Some(Departure.SignedOut)
  }

  test("a tab must leave, and reload, when its user's permissions change") {
    val fewer = fingerprint("subject-a", Set("read"))
    departure(userAScope, Some(ownerKey(app)), Some(fewer)) shouldBe Some(Departure.Replaced)
  }

  test("a tab stays when its own user signs in again") {
    departure(userAScope, Some(ownerKey(app)), Some(userA)) shouldBe None
  }

  test("a tab stays when another app records a different user or a sign-out") {
    // Two apps behind one proxy: reacting to each other's records reloads both tabs forever.
    departure(userAScope, Some(ownerKey(otherApp)), Some(userB)) shouldBe None
    departure(userAScope, Some(ownerKey(otherApp)), Some(SigningOut)) shouldBe None
    departure(userAScope, Some(ownerKey(otherApp)), Some(SignedOut)) shouldBe None
  }

  test("a tab stays when a record is removed, when storage is cleared, or when another key changes") {
    departure(userAScope, Some(ownerKey(app)), None) shouldBe None
    departure(userAScope, None, None) shouldBe None
    departure(userAScope, Some("thatdot.query-editor.history"), Some(userB)) shouldBe None
  }

  test("a change records a sign-out only when it writes a sign-out value to the app's own owner record") {
    recordsSignOut(app, Some(ownerKey(app)), Some(SigningOut)) shouldBe true
    recordsSignOut(app, Some(ownerKey(app)), Some(SignedOut)) shouldBe true
    recordsSignOut(app, Some(ownerKey(app)), Some(userA)) shouldBe false
    recordsSignOut(app, Some(ownerKey(app)), None) shouldBe false
    recordsSignOut(app, Some(ownerKey(otherApp)), Some(SignedOut)) shouldBe false
    recordsSignOut(app, Some("thatdot.query-editor.history"), Some(SignedOut)) shouldBe false
    recordsSignOut(app, None, None) shouldBe false
  }

  test("the sign-out values differ from each other and from every fingerprint") {
    SigningOut should not be SignedOut
    Seq(SigningOut, SignedOut).foreach(_ should not(fullyMatch regex "[0-9a-f]{16}"))
  }

  test("prefixEnd is the first text after every text that starts with the prefix") {
    prefixEnd("thatdot.scope.a1.b2/") shouldBe "thatdot.scope.a1.b20"
    prefixEnd("ab") shouldBe "ac"
  }

  test("a scope's key range holds exactly the keys of that scope") {
    // IndexedDB orders string keys by UTF-16 code unit, as String.compareTo does.
    def inRange(scope: Scope)(key: String): Boolean = key >= scope.prefix && key < scope.end
    val ownKeys = Seq("", "tab-1:default", "tab-1:￿", "￿￿").map(scopedKey(Some(userBScope), _))
    every(ownKeys.map(inRange(userBScope))) shouldBe true
    val longerUser = Scope(app, userB + "0")
    val others = Seq(
      scopedKey(Some(userAScope), "tab-1:default"),
      scopedKey(Some(Scope(otherApp, userB)), "tab-1:default"),
      scopedKey(Some(longerUser), "tab-1:default"),
      ownerKey(app),
      "tab-1:default",
      "thatdot.scope." + app + "." + userB,
    )
    every(others.map(inRange(userBScope))) shouldBe false
  }

  /** The two members of `Storage` that `keys` reads. */
  private def storageOf(keys: String*): dom.Storage =
    js.Dynamic
      .literal(
        length = keys.length,
        key = ((i: Int) => if (i < keys.length) keys(i) else null): js.Function1[Int, String],
      )
      .asInstanceOf[dom.Storage]

  test("keys lists every key in storage") {
    keys(storageOf("thatdot.explorer.tabId", "coreui-free-theme")) shouldBe
    Seq("thatdot.explorer.tabId", "coreui-free-theme")
    keys(storageOf()) shouldBe empty
  }
}
