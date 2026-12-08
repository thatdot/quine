package com.thatdot.quine.compiler.cypher

import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink}
import org.apache.pekko.stream.{KillSwitches, Materializer, UniqueKillSwitch}
import org.apache.pekko.util.Timeout

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import com.thatdot.common.logging.Log.LogConfig
import com.thatdot.common.quineid.QuineId
import com.thatdot.quine.graph.MasterStream.SqResultsExecToken
import com.thatdot.quine.graph.StandingQueryPattern.MultipleValuesQueryPattern
import com.thatdot.quine.graph.cypher.Expr
import com.thatdot.quine.graph.{
  GraphService,
  PatternOrigin,
  QuineIdLongProvider,
  StandingQueryId,
  StandingQueryResult,
  defaultNamespaceId,
}
import com.thatdot.quine.model.QuineValue
import com.thatdot.quine.persistor.{EventEffectOrder, InMemoryPersistor}

/** What taking an edge away and putting it back costs a standing query, counted in the query part states the nodes
  * hold, for a middle node with more and more edges of its own.
  *
  * The pattern is `(n)-[:e]->(m:L)-[:f]->(o)`, and the edge that comes and goes is `n -> m`. Taking it away should
  * leave `m` and every `o` holding what they held before it existed; putting it back has to rebuild whatever was
  * taken down, and how much that is depends on how many `f` edges `m` has.
  */
class StandingQueryEdgeChurnCost extends AnyFunSuite with BeforeAndAfterAll {

  import StandingQueryEdgeChurnCost.Flap

  implicit private val idProvider: QuineIdLongProvider = QuineIdLongProvider()
  implicit private val logConfig: LogConfig = LogConfig.permissive
  implicit private val timeout: Timeout = Timeout(10.seconds)

  private val graph: GraphService = Await.result(
    GraphService(
      "standing-query-edge-churn-cost",
      effectOrder = EventEffectOrder.PersistorFirst,
      persistorMaker = InMemoryPersistor.persistorMaker,
      idProvider = idProvider,
    ),
    10.seconds,
  )

  implicit private def materializer: Materializer = graph.materializer

  /** Long enough for a correct run to settle many times over; a run that has not settled by then is reported as
    * never having done so rather than waited on.
    */
  private val SettleDeadlineMillis: Long = 20000

  override def afterAll(): Unit = {
    Await.result(graph.shutdown(), 20.seconds)
    ()
  }

  private def run(queryText: String): Vector[Vector[QuineValue]] = {
    val running = queryCypherValues(queryText, defaultNamespaceId, cacheCompilation = false)(graph)
    Await
      .result(running.results.runWith(Sink.seq), 60.seconds)
      .toVector
      .map(_.toVector.map(Expr.toQuineValue(_).fold(throw _, identity)))
  }

  private def idOf(name: String): QuineId =
    run(s"MATCH (x) WHERE id(x) = idFrom('$name') RETURN id(x)") match {
      case Vector(Vector(value)) => idProvider.valueToQid(value).getOrElse(fail(s"$value is not a node id"))
      case other => fail(s"no single id for $name: $other")
    }

  /** How many of the standing query's part states each node holds. */
  private def statesOf(sqId: StandingQueryId, nodes: Seq[QuineId]): Int = {
    val literalOps = graph.literalOps(defaultNamespaceId)
    nodes.map { qid =>
      Await
        .result(literalOps.logState(qid), 10.seconds)
        .multipleValuesStandingQueryStates
        .count(_.globalId.contains(sqId.uuid.toString))
    }.sum
  }

  /** Poll until `done`, returning how long it took, or None if it never was. */
  private def timeUntil(done: => Boolean): Option[Long] = {
    val start = System.nanoTime()
    val deadline = System.currentTimeMillis + SettleDeadlineMillis
    while (!done && System.currentTimeMillis < deadline) Thread.sleep(5)
    if (done) Some((System.nanoTime() - start) / 1000000) else None
  }

  private def netMatches(reported: ConcurrentLinkedQueue[StandingQueryResult]): Int =
    reported.asScala.count(_.meta.isPositiveMatch) - reported.asScala.count(!_.meta.isPositiveMatch)

  private def register(queryText: String, reported: ConcurrentLinkedQueue[StandingQueryResult]): StandingQueryId = {
    val sqId = StandingQueryId.fresh()
    val compiled = compileStandingQueryGraphPattern(queryText)(graph.idProvider, logConfig)
      .compiledMultipleValuesStandingQuery(graph.labelsProperty, graph.idProvider)
    val outputs: Map[String, Sink[StandingQueryResult, UniqueKillSwitch]] = Map(
      "cost" -> Flow[StandingQueryResult]
        .viaMat(KillSwitches.single)(Keep.right)
        .map { result =>
          reported.offer(result)
          SqResultsExecToken("cost")
        }
        .to(Sink.ignore),
    )
    val standingQueries = graph.standingQueries(defaultNamespaceId).get
    standingQueries.createStandingQuery(
      s"cost-${sqId.uuid}",
      MultipleValuesQueryPattern(compiled, includeCancellation = true, PatternOrigin.DirectSqV4),
      outputs,
      sqId = sqId,
    )
    Await.result(standingQueries.propagateStandingQueries(Some(4)), 20.seconds)
    sqId
  }

  /** Add `n -> m`, take it away, then change every node that may still hold a state for it, until they hold what
    * they held before the edge existed, and put the edge back.
    *
    * A leftover state is only told its part is gone when it next reports, so each round changes the nodes one level
    * further down: first every `o`, whose report reaches the leftover edge part on `m`; then every `o` again, whose
    * report now finds that part gone; then `m`'s label, which is the last leftover on `m`.
    */
  private def flap(fanOut: Int): Flap = {
    val s = s"k$fanOut"
    val leaves = (1 to fanOut).map(i => s"o${i}_$s")
    run(s"MATCH (m) WHERE id(m) = idFrom('m_$s') SET m:L_$s")
    def setLeaves(value: String): Unit = leaves.grouped(500).foreach { group =>
      run(
        s"UNWIND [${group.map(l => s"'$l'").mkString(",")}] AS name MATCH (o) WHERE id(o) = idFrom(name) " +
        s"SET o.q_$s = name + '$value'",
      )
    }
    leaves.grouped(500).foreach { group =>
      run(
        s"UNWIND [${group.map(l => s"'$l'").mkString(",")}] AS name MATCH (m), (o) " +
        s"WHERE id(m) = idFrom('m_$s') AND id(o) = idFrom(name) CREATE (m)-[:f_$s]->(o)",
      )
    }
    setLeaves("")
    run(s"MATCH (n) WHERE id(n) = idFrom('n_$s') SET n.p_$s = 'n'")
    val farSide = (idOf(s"m_$s") +: leaves.map(idOf)).toVector

    val reported = new ConcurrentLinkedQueue[StandingQueryResult]()
    val sqId = register(
      s"MATCH (n)-[:e_$s]->(m:L_$s)-[:f_$s]->(o) WHERE n.p_$s IS NOT NULL AND o.q_$s IS NOT NULL RETURN n.p_$s, o.q_$s",
      reported,
    )
    try {
      val before = statesOf(sqId, farSide)
      val ends = s"MATCH (n), (m) WHERE id(n) = idFrom('n_$s') AND id(m) = idFrom('m_$s')"

      run(s"$ends CREATE (n)-[:e_$s]->(m)")
      val firstMatch = timeUntil(netMatches(reported) == fanOut)
      val withEdge = statesOf(sqId, farSide)

      run(s"MATCH (n)-[e:e_$s]->(m) WHERE id(n) = idFrom('n_$s') AND id(m) = idFrom('m_$s') DELETE e")
      val _ = timeUntil(netMatches(reported) == 0)
      val afterRemoval = statesOf(sqId, farSide)

      // Each round's cancellations are sent as the changes are reported, so let the count stop moving first.
      def settledCount(): Int = {
        var last = statesOf(sqId, farSide)
        var stable = 0
        while (stable < 20) {
          Thread.sleep(10)
          val now = statesOf(sqId, farSide)
          if (now == last) stable += 1 else { last = now; stable = 0 }
        }
        last
      }
      val start = System.nanoTime()
      setLeaves("-1")
      val round1 = settledCount()
      setLeaves("-2")
      val round2 = settledCount()
      run(s"MATCH (m) WHERE id(m) = idFrom('m_$s') REMOVE m:L_$s")
      run(s"MATCH (m) WHERE id(m) = idFrom('m_$s') SET m:L_$s")
      // Timed from the first round, since all three rounds are the cleanup.
      val cleanedUp = timeUntil(statesOf(sqId, farSide) == before).map(_ => (System.nanoTime() - start) / 1000000)
      val round3 = statesOf(sqId, farSide)

      run(s"$ends CREATE (n)-[:e_$s]->(m)")
      val reMatch = timeUntil(netMatches(reported) == fanOut)

      Flap(fanOut, before, withEdge, afterRemoval, Seq(round1, round2, round3), cleanedUp, firstMatch, reMatch)
    } finally {
      Await.result(graph.standingQueries(defaultNamespaceId).get.cancelStandingQuery(sqId).get, 20.seconds)
      ()
    }
  }

  // The timings are a measurement, compared between builds by whoever changes the code they measure. What the test
  // checks is that the leftovers go once the nodes holding them have changed, and that the edge matches again.
  test("taking away and putting back one edge into a node with many edges of its own") {
    Seq(10, 100, 1000).foreach { fanOut =>
      val flapped = flap(fanOut)
      info(flapped.toString)
      assert(flapped.cleanedUp.isDefined, s"leftover states never went: $flapped")
      assert(flapped.reMatch.isDefined, s"the edge never matched again: $flapped")
    }
  }
}

object StandingQueryEdgeChurnCost {

  /** What one flap of `n -> m` cost, for a middle node with `fanOut` matching edges of its own. */
  final private case class Flap(
    fanOut: Int,
    before: Int,
    withEdge: Int,
    afterRemoval: Int,
    afterEachRound: Seq[Int],
    cleanedUp: Option[Long],
    firstMatch: Option[Long],
    reMatch: Option[Long],
  ) {
    private def ms(t: Option[Long]) = t.fold("never")(t => s"${t}ms")
    override def toString: String =
      s"fan-out $fanOut: far-side states before $before, with the edge $withEdge, after removal $afterRemoval, " +
      s"after each round of neighbour changes ${afterEachRound.mkString(" -> ")} (back to before: ${ms(cleanedUp)}); " +
      s"matched ${ms(firstMatch)}, matched again after cleanup ${ms(reMatch)}"
  }
}
