package com.thatdot.quine.webapp.util

import java.util.regex.Pattern

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.scalajs.js
import scala.scalajs.js.timers.setTimeout
import scala.util.Try
import scala.util.hashing.MurmurHash3

import org.scalajs.dom
import org.scalajs.dom.window
import org.scalajs.macrotaskexecutor.MacrotaskExecutor

import com.thatdot.quine.webapp.queryui.ExplorerDb

/** The data the UI keeps in this browser, and who owns it.
  *
  * The UI keeps graph data in browser storage: explorer snapshots (nodes, properties, query
  * results) in IndexedDB, and query history, graph selections, and feed preferences in Web
  * Storage. Browser storage is shared by everything on the origin, so one browser can hold the
  * data of several users, and of several apps behind one reverse proxy.
  *
  * When a user signs in, every key the UI writes is put in a [[Scope]]: the app (its base path)
  * and the user (subject and permissions). A user reads and writes only their own scope, so they
  * cannot read the data of an earlier user even before it is deleted. Each app has its own session
  * cookie, so on one browser the other scopes of the same app can only belong to an earlier user,
  * or to the same user with other permissions. [[signIn]] deletes them. Scopes of other apps are
  * left alone: they belong to users who may still be signed in to those apps.
  *
  * With no sign-in (Quine OSS, or authentication turned off) there is no scope, and keys keep their
  * plain names.
  *
  * A page is in one [[SignIn]] state at a time. Views use [[local]] and [[session]] for Web Storage
  * and [[key]] for every other stored name, and all three follow that state. New code that stores
  * data in the browser must use them, not `window.localStorage` or `window.sessionStorage`.
  */
object BrowserData {

  /** Every Web Storage key the UI writes without a scope starts with one of these. */
  val KeyPrefixes: Seq[String] = Seq("thatdot.", "bpc_")

  def isUiKey(key: String): Boolean = KeyPrefixes.exists(key.startsWith)

  private val ScopePrefix = "thatdot.scope."
  private val OwnerPrefix = "thatdot.owner."
  private val UnscopedRemovedPrefix = "thatdot.unscoped-removed."
  private val UnscopedSnapshotsRemovedPrefix = "thatdot.unscoped-snapshots-removed."
  private val PendingDeletionPrefix = "thatdot.pending-deletion."

  /** The owner record value while a page signs the user out: the app's other tabs must stop
    * showing the user's data, but the server can still accept the session.
    */
  val SigningOut: String = "signing-out"

  /** The owner record value after the server refused the session. It follows [[SigningOut]], so
    * this write always changes the record and every tab of the app gets a `storage` event for it,
    * including a tab that signed the user in again in between.
    */
  val SignedOut: String = "signed-out"

  /** The owner of a set of stored data: one user of one app.
    *
    * @param app  a digest of the app's base path (see [[appId]])
    * @param user a digest of the user's subject and permissions (see [[fingerprint]])
    */
  final case class Scope(app: String, user: String) {

    /** The text in front of every key in this scope. */
    def prefix: String = s"$ScopePrefix$app.$user/"

    /** The first key after this scope, in key order. The keys from [[prefix]] (included) to `end`
      * (excluded) are exactly the keys of this scope, so one IndexedDB key range selects them.
      */
    def end: String = prefixEnd(prefix)
  }

  /** The first text after every text that starts with `prefix`: `prefix` with its last character
    * moved up by one. `prefix` must not be empty or end in the highest character.
    */
  def prefixEnd(prefix: String): String = prefix.init + (prefix.last + 1).toChar

  object Scope {
    def of(appPath: String, subject: String, permissions: Set[String]): Scope =
      Scope(appId(appPath), fingerprint(subject, permissions))

    private val Hex = "[0-9a-f]+"
    private val Scoped = s"""(?s)${Pattern.quote(ScopePrefix)}($Hex)\\.($Hex)/(.*)""".r

    /** The scope of `key`, and the key without the scope, when `key` is in a scope. */
    def split(key: String): Option[(Scope, String)] = key match {
      case Scoped(app, user, base) => Some((Scope(app, user), base))
      case _ => None
    }
  }

  /** A short, stable digest of the app's base path. Apps behind one reverse proxy share an origin
    * and so share browser storage, but each has its own base path and its own session cookie.
    */
  def appId(appPath: String): String = f"${MurmurHash3.stringHash(appPath, 0x7A3C19E5)}%08x"

  /** A short, stable digest of who the user is and what they may read. Stored instead of the
    * subject itself so that the browser keeps no user identifier after the data is gone.
    */
  def fingerprint(subject: String, permissions: Set[String]): String = {
    // Length-prefixed, so no two (subject, permissions) pairs encode to the same text.
    val text = (subject +: permissions.toSeq.sorted).map(part => s"${part.length}:$part").mkString
    val high = MurmurHash3.stringHash(text, 0x2F6B7A91)
    val low = MurmurHash3.stringHash(text, 0x5D3E1C07)
    f"$high%08x$low%08x"
  }

  /** The key `base` has in `scope`. With no scope, `base` itself. */
  def scopedKey(scope: Option[Scope], base: String): String = scope.fold(base)(_.prefix + base)

  /** `key` without its scope. */
  def baseOf(key: String): String = Scope.split(key).fold(key)(_._2)

  /** Holds the user fingerprint of the last sign-in to `app`, or [[SigningOut]], or [[SignedOut]].
    * Tabs of the app watch it to learn that the user they show data for is no longer signed in.
    */
  def ownerKey(app: String): String = s"$OwnerPrefix$app"

  /** Present once `app` removed the data stored with no scope from Web Storage (see
    * [[unscopedKey]]). That removal cannot fail, so it is done one time.
    */
  def unscopedRemovedKey(app: String): String = s"$UnscopedRemovedPrefix$app"

  /** Present once `app` removed the explorer snapshots stored with no scope. That removal can fail,
    * or the browser can abort it when the page leaves, so each sign-in tries until one completes.
    */
  def unscopedSnapshotsRemovedKey(app: String): String = s"$UnscopedSnapshotsRemovedPrefix$app"

  /** Holds the fingerprint of a user of `app` whose explorer snapshots are to be deleted, from the
    * start of that deletion until it is committed. A browser aborts a deletion that is still waiting
    * when its page leaves (for example at logout, while another tab holds the snapshot store), so the
    * next page of the app finishes it (see [[Page.awaitSignIn]]).
    */
  def pendingDeletionKey(app: String): String = s"$PendingDeletionPrefix$app"

  /** True for a Web Storage key that holds data `scope` must not keep: a scoped key of another
    * user of the same app.
    */
  def foreignKey(scope: Scope)(key: String): Boolean =
    Scope.split(key).exists { case (owner, _) => owner.app == scope.app && owner.user != scope.user }

  /** True for a UI key with no scope that holds data. Such a key has two possible writers that the
    * key cannot tell apart: this app before scopes existed, and an app with no sign-in on the same
    * origin. The records this object keeps (owner records and the like) are not data.
    */
  def unscopedKey(key: String): Boolean =
    isUiKey(key) && !Seq(
      ScopePrefix,
      OwnerPrefix,
      UnscopedRemovedPrefix,
      UnscopedSnapshotsRemovedPrefix,
      PendingDeletionPrefix,
    )
      .exists(key.startsWith)

  /** True for an explorer snapshot key that holds data `scope` must not keep: a snapshot of
    * another user of the same app, and, when `unscoped` is set, a snapshot with no scope.
    */
  def foreignSnapshot(scope: Scope, unscoped: Boolean)(key: String): Boolean = Scope.split(key) match {
    case Some((owner, _)) => owner.app == scope.app && owner.user != scope.user
    case None => unscoped
  }

  /** Why the user that a page shows data for is no longer the app's user. */
  sealed trait Departure extends Product with Serializable
  object Departure {

    /** This page signs the user out, and the browser is about to leave for the logout endpoint. */
    case object SigningOut extends Departure

    /** The user signed out in another tab, or in this page before the browser showed it again from
      * its back/forward cache. Their session ends, so the page must not load the app again: a reload
      * can sign in again with the session cookie before the logout clears it.
      */
    case object SignedOut extends Departure

    /** Another user, or the same user with other permissions, signed in to the app in another tab.
      * The session cookie now belongs to them, so a reload shows the app to them.
      */
    case object Replaced extends Departure
  }

  /** True when a change of `key` to `newValue` records that the user of `app` signs out. A change of
    * another app's record means nothing: that app has its own session.
    */
  def recordsSignOut(app: String, key: Option[String], newValue: Option[String]): Boolean =
    key.contains(ownerKey(app)) && newValue.exists(Seq(SigningOut, SignedOut).contains)

  /** What a change of `key` to `newValue` in another tab means to a page that shows the data of
    * `scope`: nothing, or that this user is no longer the one signed in to the app.
    */
  def departure(scope: Scope, key: Option[String], newValue: Option[String]): Option[Departure] =
    if (recordsSignOut(scope.app, key, newValue)) Some(Departure.SignedOut)
    else if (key.contains(ownerKey(scope.app))) newValue.filter(_ != scope.user).map(_ => Departure.Replaced)
    else None

  /** Where a page is in the sign-in of its user. */
  sealed trait SignIn extends Product with Serializable
  object SignIn {

    /** The product has no sign-in: keys keep their plain names. */
    case object NoSignIn extends SignIn

    /** The sign-in check has no answer yet. No view is on the page, so nothing may ask for a key. */
    final case class AwaitingSignIn(app: String) extends SignIn

    /** The page shows the app to the user of `scope`. */
    final case class SignedIn(scope: Scope) extends SignIn

    /** The user this page showed data for, or was about to, is no longer the app's user. The page
      * stores nothing more.
      *
      * @param scope the scope the page used, when it got as far as [[SignedIn]]
      */
    final case class Departed(app: String, scope: Option[Scope]) extends SignIn
  }

  /** Every key in `storage`, read in full before any is removed (removal renumbers keys). */
  def keys(storage: dom.Storage): Seq[String] =
    (0 until storage.length).flatMap(i => Option(storage.key(i)))

  /** The two Web Storage areas. Each is read when used, because reading one can throw (for example
    * in a sandboxed frame).
    */
  final private[util] case class WebStorage(local: () => dom.Storage, session: () => dom.Storage) {
    def both: Seq[() => dom.Storage] = Seq(local, session)
  }

  /** Run `use` on `storage`. A browser that refuses (no storage, storage full) costs the UI a
    * remembered value, not the view that asked.
    */
  private def attempt[A](what: String, fallback: A)(use: => A): A =
    Try(use).fold(
      e => {
        dom.console.warn(s"Could not $what in browser storage: ${e.getMessage}")
        fallback
      },
      identity,
    )

  private def read(storage: () => dom.Storage, key: String): Option[String] =
    attempt[Option[String]](s"read '$key'", None)(Option(storage().getItem(key)))

  private def write(storage: () => dom.Storage, key: String, value: String): Unit =
    attempt(s"save '$key'", ())(storage().setItem(key, value))

  private def delete(storage: () => dom.Storage, key: String): Unit =
    attempt(s"remove '$key'", ())(storage().removeItem(key))

  /** Remove the keys of `storage` that match `p`. Yields how many were removed. */
  private def removeKeys(storage: () => dom.Storage, p: String => Boolean): Int =
    attempt("remove keys", 0) {
      val s = storage()
      val doomed = keys(s).filter(p)
      doomed.foreach(s.removeItem)
      doomed.size
    }

  /** One Web Storage area, as the views use it: every name is a plain name (`base`), stored under
    * the key it has for the page's user.
    *
    * @param keyOf the key a plain name has now. Empty when the page stores nothing more
    */
  final class Area private[util] (storage: () => dom.Storage, keyOf: String => Option[String]) {
    def get(base: String): Option[String] = keyOf(base).flatMap(read(storage, _))
    def set(base: String, value: String): Unit = keyOf(base).foreach(write(storage, _, value))
    def remove(base: String): Unit = keyOf(base).foreach(delete(storage, _))
  }

  /** The longest time sign-out waits, for the explorer database and for the server. Neither may
    * keep logout from leaving.
    */
  val SignOutLimitMs: Double = 3000d

  /** Resolves when `work` completes, or after `limitMs`, whichever is first. `work` continues after
    * the limit: only the wait stops.
    */
  private[util] def atMost(limitMs: Double, what: String)(work: Future[_])(implicit
    ec: ExecutionContext,
  ): Future[Unit] = {
    val done = Promise[Unit]()
    work.onComplete(_ => done.trySuccess(()))
    val _ = setTimeout(limitMs) {
      if (done.trySuccess(()))
        dom.console.warn(s"$what did not complete in ${limitMs.toInt} ms. It continues in the background.")
    }
    done.future
  }

  /** The explorer snapshot operations a [[Page]] uses. Tests replace them, because the test jsdom
    * has no IndexedDB.
    *
    * @param deleteWhere        delete the snapshots whose key matches the predicate. Yields how many
    * @param deleteThenShutDown refuse every later use of the database by this page, then delete the
    *                           snapshots from the first key (included) to the second (excluded)
    * @param shutDown           refuse every later use of the database by this page
    */
  final private[util] case class Snapshots(
    deleteWhere: (String => Boolean) => Future[Int],
    deleteThenShutDown: (String, String) => Future[Unit],
    shutDown: () => Unit,
  )

  /** One page's view of the browser's stored UI data: the [[SignIn]] state, and every step that
    * changes it. Each step changes the state first and at once, so that whatever else runs on the
    * page between the later, slower parts of the step already sees the new state.
    */
  final private[util] class Page(storage: WebStorage, snapshots: Snapshots)(implicit ec: ExecutionContext) {

    private var state: SignIn = SignIn.NoSignIn
    private var onLeave: Departure => Unit = _ => ()

    def signInState: SignIn = state

    def departed: Boolean = state match {
      case _: SignIn.Departed => true
      case SignIn.NoSignIn | _: SignIn.AwaitingSignIn | _: SignIn.SignedIn => false
    }

    def key(base: String): String = state match {
      case SignIn.NoSignIn => base
      case SignIn.SignedIn(scope) => scope.prefix + base
      // A caller that outlived its view still gets a name. `local` and `session` store nothing.
      case SignIn.Departed(_, Some(scope)) => scope.prefix + base
      case _: SignIn.AwaitingSignIn | SignIn.Departed(_, None) =>
        throw new IllegalStateException(
          s"The key of '$base' in browser storage was requested before the sign-in check gave a user.",
        )
    }

    private def liveKey(base: String): Option[String] = if (departed) None else Some(key(base))

    val local: Area = new Area(storage.local, liveKey)
    val session: Area = new Area(storage.session, liveKey)

    def awaitSignIn(appPath: String, onLeave: Departure => Unit): Unit = {
      val app = appId(appPath)
      state = SignIn.AwaitingSignIn(app)
      this.onLeave = onLeave
      finishPendingDeletion(app)
    }

    /** Delete the explorer snapshots that a page of `app` set out to delete and did not see deleted.
      * Started before the sign-in check has an answer, so it is ahead of every snapshot this page
      * saves, also when the same user signs in again.
      */
    private def finishPendingDeletion(app: String): Unit = {
      val pending = pendingDeletionKey(app)
      read(storage.local, pending).foreach { user =>
        val prefix = Scope(app, user).prefix
        snapshots
          .deleteWhere(_.startsWith(prefix))
          // Another sign-out can have recorded another user since.
          .map(_ => if (read(storage.local, pending).contains(user)) delete(storage.local, pending))
          .recover { case e =>
            dom.console.warn(s"Could not finish the deletion of the explorer snapshots: ${e.getMessage}")
          }
      }
    }

    def signIn(subject: String, permissions: Set[String]): Boolean = state match {
      case SignIn.AwaitingSignIn(app) =>
        val scope = Scope(app, fingerprint(subject, permissions))
        state = SignIn.SignedIn(scope)
        // The data with no scope has two records, because the two removals differ. The one from Web
        // Storage is done here and now. The one of the snapshots can fail or be aborted. One record
        // for both, written at completion, would delete the Web Storage data of an app with no
        // sign-in on the same origin at every sign-in where the explorer database always fails.
        val unscopedKeys = read(storage.local, unscopedRemovedKey(app)).isEmpty
        val unscopedSnapshots = read(storage.local, unscopedSnapshotsRemovedKey(app)).isEmpty
        val inWebStorage =
          storage.both.map(removeKeys(_, k => foreignKey(scope)(k) || (unscopedKeys && unscopedKey(k)))).sum
        write(storage.local, ownerKey(app), scope.user)
        if (unscopedKeys) write(storage.local, unscopedRemovedKey(app), "1")
        // Not waited for: the scope already keeps this user from reading the data of others, so the
        // deletion only protects stored data.
        snapshots
          .deleteWhere(foreignSnapshot(scope, unscopedSnapshots))
          .map { inExplorer =>
            if (unscopedSnapshots) write(storage.local, unscopedSnapshotsRemovedKey(app), "1")
            if (inWebStorage + inExplorer > 0)
              dom.console.info(s"Deleted ${inWebStorage + inExplorer} items that the UI stored for another user.")
          }
          .recover { case e =>
            dom.console.warn(s"Could not delete the explorer snapshots of other users: ${e.getMessage}")
          }
        true
      // The user signed out in another tab while the sign-in check was on its way.
      case _: SignIn.Departed => false
      case SignIn.NoSignIn | _: SignIn.SignedIn =>
        throw new IllegalStateException("A page signs in once, after awaitSignIn.")
    }

    def signOut(endSession: () => Future[Unit], limitMs: Double): Future[Unit] = state match {
      case SignIn.SignedIn(scope) =>
        val owner = ownerKey(scope.app)
        state = SignIn.Departed(scope.app, Some(scope))
        onLeave(Departure.SigningOut)
        write(storage.local, owner, SigningOut)
        val deleted = atMost(limitMs, "The deletion of the explorer snapshots")(forget(scope))
        val ended = atMost(limitMs, "The end of the session")(
          Try(endSession()).fold(Future.failed, identity).recover { case e =>
            dom.console.warn(s"Could not end the session before leaving: ${e.getMessage}")
          },
        )
        ended.map(_ => write(storage.local, owner, SignedOut)).flatMap(_ => deleted)
      case SignIn.NoSignIn | _: SignIn.AwaitingSignIn | _: SignIn.Departed => Future.unit
    }

    /** Delete what this page and browser keep in `scope`, and stop this page's explorer writes. */
    private def forget(scope: Scope): Future[Unit] = {
      val pending = pendingDeletionKey(scope.app)
      // Recorded until the deletion is committed: the browser aborts it when this page leaves first.
      write(storage.local, pending, scope.user)
      // Stop this page's explorer writes first: the `beforeunload` save would put the snapshot back.
      val inExplorer = snapshots.deleteThenShutDown(scope.prefix, scope.end)
      storage.both.foreach(removeKeys(_, _.startsWith(scope.prefix)))
      inExplorer
        .map(_ => if (read(storage.local, pending).contains(scope.user)) delete(storage.local, pending))
        .recover { case e =>
          dom.console.warn(s"Could not delete the explorer snapshots: ${e.getMessage}")
        }
    }

    /** What the owner record of `app` holds now, when `key` is that record. */
    private def ownerNow(app: String, key: Option[String]): Option[String] =
      key.filter(_ == ownerKey(app)).flatMap(read(storage.local, _))

    /** Another tab changed `key` (a `storage` event). The page acts on what the owner record holds
      * now, not on the value in the event. A browser can deliver the event long after the change
      * (for example to a tab that it had frozen), and the same user can have signed in again since:
      * the sign-out in the event is then over, and the data in the scope is that of the new session.
      */
    def ownerChanged(key: Option[String]): Unit = state match {
      case SignIn.SignedIn(scope) =>
        departure(scope, key, ownerNow(scope.app, key)).foreach { why =>
          state = SignIn.Departed(scope.app, Some(scope))
          why match {
            case Departure.Replaced =>
              snapshots.shutDown()
              onLeave(Departure.Replaced)
            case Departure.SignedOut | Departure.SigningOut =>
              // Hide the app first: that does not depend on the deletion. The other tab deleted this
              // user's data. This page may have saved some since: delete again.
              onLeave(Departure.SignedOut)
              val _ = forget(scope)
          }
        }
      case SignIn.AwaitingSignIn(app) =>
        if (recordsSignOut(app, key, ownerNow(app, key))) {
          state = SignIn.Departed(app, None)
          onLeave(Departure.SignedOut)
        }
      case SignIn.NoSignIn | _: SignIn.Departed => ()
    }

    /** The browser shows this page again from its back/forward cache (for example after Back from
      * the logout page). Such a page ran no sign-in check, and got no `storage` event while it was
      * in the cache.
      */
    def restored(): Unit = state match {
      case SignIn.SignedIn(scope) =>
        ownerChanged(Some(ownerKey(scope.app)))
      // The page left before it went into the cache. It has no app to show.
      case _: SignIn.Departed => onLeave(Departure.SignedOut)
      case SignIn.NoSignIn | _: SignIn.AwaitingSignIn => ()
    }
  }

  /** Tell `page` of the browser events it acts on. Yields a function that stops that. */
  private[util] def listen(page: Page): () => Unit = {
    val onStorage: js.Function1[dom.StorageEvent, Unit] =
      e => page.ownerChanged(Option(e.key))
    val onPageShow: js.Function1[dom.PageTransitionEvent, Unit] =
      e => if (e.persisted) page.restored()
    window.addEventListener("storage", onStorage)
    window.addEventListener("pageshow", onPageShow)
    () => {
      window.removeEventListener("storage", onStorage)
      window.removeEventListener("pageshow", onPageShow)
    }
  }

  /** This page. Made at first use: the explorer database and the executor are not usable where
    * the unit tests run.
    */
  private lazy val page: Page = {
    val made = new Page(
      WebStorage(() => window.localStorage, () => window.sessionStorage),
      Snapshots(ExplorerDb.deleteWhere, ExplorerDb.deleteRangeThenShutDown, () => ExplorerDb.shutDown()),
    )(MacrotaskExecutor)
    val _ = listen(made)
    made
  }

  /** The key that `base` has for the signed-in user. Use it for every stored name that [[local]]
    * and [[session]] do not cover (explorer snapshot keys, and keys handed to JavaScript code).
    * It throws while the sign-in check has no answer: a key made then would have no scope.
    */
  def key(base: String): String = page.key(base)

  /** `localStorage`, for the signed-in user. After the user leaves, it reads and stores nothing. */
  def local: Area = page.local

  /** `sessionStorage`, for the signed-in user. After the user leaves, it reads and stores nothing. */
  def session: Area = page.session

  /** True when the user this page showed data for is no longer the app's user. */
  def departed: Boolean = page.departed

  /** Say that this app has a sign-in, before the sign-in check is sent. From here until [[signIn]],
    * [[key]] throws.
    *
    * The page listens for the app's other tabs from this call on, so a sign-out that another tab
    * records while the check is on its way is not missed.
    *
    * @param appPath the app's base path
    * @param onLeave called, once the page stores nothing more, when the user is no longer the app's
    *                user. The UI must then stop showing the app
    */
  def awaitSignIn(appPath: String, onLeave: Departure => Unit): Unit = page.awaitSignIn(appPath, onLeave)

  /** Make browser storage safe for the user the sign-in check gave, and record them as the app's
    * user. Call this before the UI renders.
    *
    * Deletes the other users' data of this app, and, the first time for this app in this browser,
    * the data stored with no scope. The explorer snapshots among them are deleted in the background.
    *
    * @return false when the user signed out in another tab since [[awaitSignIn]]. The UI must then
    *         show no app
    */
  def signIn(subject: String, permissions: Set[String]): Boolean = page.signIn(subject, permissions)

  /** Sign the user out of this page and this browser. Call this before the browser leaves for the
    * logout endpoint.
    *
    * In order: the page stops storing, and `onLeave` gets [[Departure.SigningOut]]. The app's other
    * tabs are told to stop showing the user's data. The user's data for this app is deleted.
    * `endSession` runs, and when the server refuses the session the other tabs are told so.
    * Resolves once the deletion is committed and the session is ended, or after [[SignOutLimitMs]].
    *
    * @param endSession ask the server to refuse the user's session from now on
    */
  def signOut(endSession: () => Future[Unit]): Future[Unit] = page.signOut(endSession, SignOutLimitMs)
}
