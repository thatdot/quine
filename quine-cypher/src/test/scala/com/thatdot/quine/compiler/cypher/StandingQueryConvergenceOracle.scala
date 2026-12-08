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
import com.thatdot.quine.graph.MasterStream.SqResultsExecToken
import com.thatdot.quine.graph.StandingQueryPattern.MultipleValuesQueryPattern
import com.thatdot.quine.graph.behavior.MultipleValuesStandingQueryBehavior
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

/** What a MultipleValues standing query settles on, compared against the same query run as an ordinary one.
  *
  * A standing query and an ad-hoc query are two implementations of one thing: the rows a pattern matches against the
  * graph as it stands. One of them is incremental, distributed across nodes, and carries state through sleep; the
  * other walks the graph and answers. So the ad-hoc interpreter can serve as an oracle for the standing one, which
  * is worth far more than any expectation written by hand: it is not a restatement of what the code does, and it
  * does not have to be maintained as the implementation changes underneath it.
  *
  * Each case is run in both directions, because they exercise different code and are not equally likely to be
  * wrong: registering against a graph that already holds the data replays the node's current state into a freshly
  * created state, and registering first makes every match arrive as an event.
  */
class StandingQueryConvergenceOracle extends AnyFunSuite with BeforeAndAfterAll {

  implicit private val idProvider: QuineIdLongProvider = QuineIdLongProvider()
  implicit private val logConfig: LogConfig = LogConfig.permissive
  implicit private val timeout: Timeout = Timeout(10.seconds)

  private val graph: GraphService = Await.result(
    GraphService(
      "standing-query-convergence-oracle",
      effectOrder = EventEffectOrder.PersistorFirst,
      persistorMaker = InMemoryPersistor.persistorMaker,
      idProvider = idProvider,
      // So that a case can put a node to sleep straight after writing to it.
      declineSleepWhenWriteWithinMillis = 0L,
    ),
    10.seconds,
  )

  implicit private def materializer: Materializer = graph.materializer

  /** How long a standing query is given to reach the answer the case owes before the run is called inconclusive.
    * A passing run never waits this long; it only bounds how long a hang takes to report.
    */
  private val AnswerDeadlineMillis: Long = 120000

  private val AnswerPollMillis: Long = 10

  /** A case expecting no rows has nothing owed to wait for, so a wrong row is given this long to arrive. */
  private val NoRowsSpanMillis: Long = 250

  override def afterAll(): Unit = {
    Await.result(graph.shutdown(), 20.seconds)
    ()
  }

  import StandingQueryConvergenceOracle.{Row, Settled, SleepNodes, Step, Write}

  private def runAdHoc(queryText: String): Vector[Row] = {
    val running = queryCypherValues(queryText, defaultNamespaceId, cacheCompilation = false)(graph)
    val columns = running.columns.map(_.name)
    Await
      .result(running.results.runWith(Sink.seq), 20.seconds)
      .toVector
      .map { row =>
        columns
          .zip(row)
          .map { case (column, value) =>
            column -> Expr.toQuineValue(value).fold(throw _, identity)
          }
          .toMap
      }
  }

  /** What the standing query currently says it matches: its positive reports, less anything it has withdrawn. */
  private def foldToCurrentMatches(reported: Iterable[StandingQueryResult]): Vector[Row] = {
    val (positive, negative) = reported.toVector.partition(_.meta.isPositiveMatch)
    negative.map(_.data).foldLeft(positive.map(_.data)) { (remaining, withdrawn) =>
      remaining.indexOf(withdrawn) match {
        case -1 => remaining // withdrawing something never reported; the comparison below will show it
        case i => remaining.patch(i, Nil, 1)
      }
    }
  }

  /** Run the standing query until it reports the rows the case owes, then report what it settled on. */
  private def standingMatches(
    queryText: String,
    populate: (Int => Unit) => Any,
    dataFirst: Boolean,
    expectedRows: Int,
  ): Settled = {
    val reported = new ConcurrentLinkedQueue[StandingQueryResult]()

    // Wait for the net matches, positives less withdrawals, to reach what is owed. Giving up is recorded rather
    // than ignored: a run that never got there has a partial answer, which compared against the ad-hoc one looks
    // exactly like a query that reported the wrong rows, so the two are told apart here.
    var gaveUpWaiting = false
    def currentMatches: Int = foldToCurrentMatches(reported.asScala.toVector).size
    def awaitNetMatches(rows: Int): Unit = {
      val deadline = System.currentTimeMillis + AnswerDeadlineMillis
      while (currentMatches != rows && System.currentTimeMillis < deadline) Thread.sleep(AnswerPollMillis)
      if (currentMatches != rows) gaveUpWaiting = true
    }

    if (dataFirst) { val _ = populate(awaitNetMatches) }
    val sqId = register(queryText, reported)
    if (!dataFirst) { val _ = populate(awaitNetMatches) }

    try {
      if (expectedRows == 0) Thread.sleep(NoRowsSpanMillis) else awaitNetMatches(expectedRows)
      val settled = reported.asScala.toVector
      val (positive, negative) = settled.partition(_.meta.isPositiveMatch)
      assert(
        !gaveUpWaiting,
        s"the standing query had not reported $expectedRows rows after ${AnswerDeadlineMillis / 1000} seconds: " +
        s"${positive.size} matches and ${negative.size} withdrawals so far",
      )
      Settled(foldToCurrentMatches(settled), positive.size, negative.size)
    } finally cancel(sqId)
  }

  /** Register a standing query that puts every report it makes into `reported`, and wait until every node has it. */
  private def register(queryText: String, reported: ConcurrentLinkedQueue[StandingQueryResult]): StandingQueryId = {
    val sqId = StandingQueryId.fresh()
    val graphPattern = compileStandingQueryGraphPattern(queryText)(graph.idProvider, logConfig)
    val compiled = graphPattern.compiledMultipleValuesStandingQuery(graph.labelsProperty, graph.idProvider)
    val outputs: Map[String, Sink[StandingQueryResult, UniqueKillSwitch]] = Map(
      "oracle" -> Flow[StandingQueryResult]
        .viaMat(KillSwitches.single)(Keep.right)
        .map { result =>
          reported.offer(result)
          SqResultsExecToken("oracle")
        }
        .to(Sink.ignore),
    )
    val standingQueries = graph.standingQueries(defaultNamespaceId).get
    standingQueries.createStandingQuery(
      s"oracle-${sqId.uuid}",
      MultipleValuesQueryPattern(compiled, includeCancellation = true, PatternOrigin.DirectSqV4),
      outputs,
      sqId = sqId,
    )
    Await.result(standingQueries.propagateStandingQueries(Some(4)), 20.seconds)
    sqId
  }

  private def cancel(sqId: StandingQueryId): Unit = {
    Await.result(graph.standingQueries(defaultNamespaceId).get.cancelStandingQuery(sqId).get, 20.seconds)
    ()
  }

  /** Compare as bags: a pattern reports one row per way it matches, so how many times a row appears is part of the
    * answer, and the order it appears in is not.
    */
  private def counted(rows: Vector[Row]): Map[Row, Int] = rows.groupBy(identity).view.mapValues(_.size).toMap

  private def assertAgrees(actual: Settled, expected: Vector[Row], clue: String): Unit = {
    // Whether the missing rows were never reported or were reported and then withdrawn is the whole difference
    // between a query that is behind and one that is wrong, and the counts are the only place it still shows.
    assert(
      counted(actual.rows) == counted(expected),
      s"$clue (${actual.matches} matches and ${actual.withdrawals} withdrawals reported)",
    )
    ()
  }

  /** Both directions of one case.
    *
    * Each direction gets its own corner of the graph, with `_X` in the setup and the query standing for a suffix
    * unique to that test, so that neither can see the other's data, and the number of rows either side should
    * produce is a fixed number this test can state. Without that, an oracle can agree with itself about nothing at all.
    *
    * @param expectedRows how many rows the pattern matches, which pins the oracle rather than the implementation
    */
  private def oracleCase(
    name: String,
    setup: String,
    standingQuery: String,
    expectedRows: Int,
    bothDirections: Boolean = true,
  ): Unit = {
    def scoped(text: String, variant: String): String = text.replace("_X", s"_$variant")

    def check(variant: String, dataFirst: Boolean): Unit = {
      val query = scoped(standingQuery, variant)
      val populate = (_: Int => Unit) => runAdHoc(scoped(setup, variant)).size
      val actual = standingMatches(query, populate, dataFirst, expectedRows)
      val expected = runAdHoc(query)
      assert(expected.size == expectedRows, "the ad-hoc query did not match what this case says it should")
      assertAgrees(actual, expected, "the standing query did not settle on what the ad-hoc query answers")
    }

    test(s"$name, registered against data that is already there")(check("a", dataFirst = true))
    if (bothDirections) test(s"$name, registered before the data arrives")(check("b", dataFirst = false))
  }

  // Each case works in its own corner of the graph, with its own edge type and property keys, so that one case's
  // data is never matched by another's pattern, and both sides see the same rows.

  oracleCase(
    "a bound property on a single node",
    setup = "CREATE (:A1_X {p1_X: 'x'}), (:A1_X {p1_X: 'y'}), (:A1_X {q1_X: 'ignored'})",
    standingQuery = "MATCH (n) WHERE n.p1_X IS NOT NULL RETURN n.p1_X",
    expectedRows = 2,
  )

  oracleCase(
    "a value carried across one edge",
    setup = """CREATE (a {p2_X: 'a'})-[:e2_X]->(b {q2_X: 'b'}),
              |       (c {p2_X: 'c'})-[:e2_X]->(d {q2_X: 'd'})""".stripMargin,
    standingQuery = "MATCH (n)-[:e2_X]->(m) WHERE n.p2_X IS NOT NULL AND m.q2_X IS NOT NULL RETURN n.p2_X, m.q2_X",
    expectedRows = 2,
  )

  oracleCase(
    "one node matching along several edges, so a row per edge",
    setup = """CREATE (hub {p3_X: 'hub'})-[:e3_X]->({q3_X: '1'}),
              |       (hub)-[:e3_X]->({q3_X: '2'}),
              |       (hub)-[:e3_X]->({q3_X: '3'})""".stripMargin,
    standingQuery = "MATCH (n)-[:e3_X]->(m) WHERE n.p3_X IS NOT NULL AND m.q3_X IS NOT NULL RETURN n.p3_X, m.q3_X",
    expectedRows = 3,
  )

  oracleCase(
    "a chain of two edges",
    setup = """CREATE (a {p4_X: 'a'})-[:e4_X]->(b {q4_X: 'b'})-[:f4_X]->(c {r4_X: 'c'}),
              |       (d {p4_X: 'd'})-[:e4_X]->(e {q4_X: 'e'})""".stripMargin,
    standingQuery = """MATCH (n)-[:e4_X]->(m)-[:f4_X]->(o)
                      |WHERE n.p4_X IS NOT NULL AND m.q4_X IS NOT NULL AND o.r4_X IS NOT NULL
                      |RETURN n.p4_X, o.r4_X""".stripMargin,
    expectedRows = 1,
  )

  oracleCase(
    "a pattern that matches nothing",
    setup = "CREATE (:A5_X {other5_X: 'x'})",
    standingQuery = "MATCH (n)-[:e5_X]->(m) WHERE n.p5_X IS NOT NULL AND m.q5_X IS NOT NULL RETURN n.p5_X",
    expectedRows = 0,
  )

  oracleCase(
    "several edges out of one node into several out of another, so a row per pair",
    setup = """CREATE (a {p6_X: 'a'})-[:e6_X]->(b {q6_X: 'b'}),
              |       (a)-[:e6_X]->(c {q6_X: 'c'}),
              |       (a)-[:f6_X]->(d {r6_X: 'd'}),
              |       (a)-[:f6_X]->(e {r6_X: 'e'})""".stripMargin,
    standingQuery = """MATCH (m)<-[:e6_X]-(n)-[:f6_X]->(o)
                      |WHERE n.p6_X IS NOT NULL AND m.q6_X IS NOT NULL AND o.r6_X IS NOT NULL
                      |RETURN m.q6_X, o.r6_X""".stripMargin,
    expectedRows = 4,
  )

  // The cases below are the ones that can tell a bag from a set. Everything above returns rows that differ from one
  // another, so an implementation that collapsed duplicates would agree with the oracle anyway, and how many times
  // a row is produced is part of the answer, not a detail of it.

  oracleCase(
    "several edges producing the very same row",
    setup = """CREATE (hub {p7_X: 'hub'})-[:e7_X]->({q7_X: '1'}),
              |       (hub)-[:e7_X]->({q7_X: '2'}),
              |       (hub)-[:e7_X]->({q7_X: '3'})""".stripMargin,
    // Only the near node's property is returned, so each of the three edges yields an identical row.
    standingQuery = "MATCH (n)-[:e7_X]->(m) WHERE n.p7_X IS NOT NULL AND m.q7_X IS NOT NULL RETURN n.p7_X",
    expectedRows = 3,
  )

  oracleCase(
    "two edges whose far nodes carry the same value",
    setup = """CREATE (a {p8_X: 'a'})-[:e8_X]->({q8_X: 'same'}),
              |       (a)-[:e8_X]->({q8_X: 'same'})""".stripMargin,
    standingQuery = "MATCH (n)-[:e8_X]->(m) WHERE n.p8_X IS NOT NULL AND m.q8_X IS NOT NULL RETURN n.p8_X, m.q8_X",
    expectedRows = 2,
  )

  oracleCase(
    "a crossed pattern where both branches produce the same row",
    setup = """CREATE (a {p9_X: 'a'})-[:e9_X]->({q9_X: 'l'}),
              |       (a)-[:e9_X]->({q9_X: 'l'}),
              |       (a)-[:f9_X]->({r9_X: 'r'}),
              |       (a)-[:f9_X]->({r9_X: 'r'})""".stripMargin,
    // Two indistinguishable rows on each side of the cross, so the product is four indistinguishable rows.
    standingQuery = """MATCH (m)<-[:e9_X]-(n)-[:f9_X]->(o)
                      |WHERE n.p9_X IS NOT NULL AND m.q9_X IS NOT NULL AND o.r9_X IS NOT NULL
                      |RETURN m.q9_X, o.r9_X""".stripMargin,
    expectedRows = 4,
  )

  /** Enough edges out of one node that describing it to a newly registered query part spans several pages of the
    * replay, so that the case below is answered by a description that was consumed a page at a time.
    */
  private val edgesPastOnePage: Int = MultipleValuesStandingQueryBehavior.initialEventPageSize + 200

  oracleCase(
    "a node with more edges than one page of a replay describes",
    setup = s"""CREATE (hub {p10_X: 'hub'})
               |WITH hub UNWIND range(1, $edgesPastOnePage) AS i
               |CREATE (hub)-[:e10_X]->({q10_X: toString(i)})""".stripMargin,
    standingQuery = "MATCH (n)-[:e10_X]->(m) WHERE n.p10_X IS NOT NULL AND m.q10_X IS NOT NULL RETURN n.p10_X, m.q10_X",
    expectedRows = edgesPastOnePage,
    // Describing a node that already holds its edges is the only thing that pages them: a node that gains its edges
    // afterwards is told about each one as it arrives and never fills a page. Running the other direction here would
    // build a node this size to test nothing about page boundaries.
    bothDirections = false,
  )

  private def sleepsCompleted: Long =
    graph.metrics.metricRegistry.getCounters.asScala.collect {
      case (name, counter) if name.endsWith("sleep-counters.slept-success") => counter.getCount
    }.sum

  private def sleepNodes(idsQuery: String): Unit =
    runAdHoc(idsQuery).flatMap(_.values).map(v => v -> idProvider.valueToQid(v)).foreach {
      case (_, Some(qid)) =>
        val before = sleepsCompleted
        Await.result(graph.requestNodeSleep(defaultNamespaceId, qid), 10.seconds)
        val deadline = System.currentTimeMillis + 10000
        while (sleepsCompleted == before && System.currentTimeMillis < deadline) Thread.sleep(AnswerPollMillis)
        assert(sleepsCompleted != before, s"node $qid never slept when asked")
      case (other, None) => fail(s"`$idsQuery` returned $other where a node id was expected")
    }

  /** Wait until the standing query's net matches are the very rows the ad-hoc query answers now, and fail with
    * `clue` if they never are.
    */
  private def awaitAgreement(
    query: String,
    reported: ConcurrentLinkedQueue[StandingQueryResult],
    clue: String,
  ): Unit = {
    val expected = counted(runAdHoc(query))
    def current = counted(foldToCurrentMatches(reported.asScala.toVector))
    val deadline = System.currentTimeMillis + AnswerDeadlineMillis
    while (current != expected && System.currentTimeMillis < deadline) Thread.sleep(AnswerPollMillis)
    val settled = current
    assert(settled == expected, s"$clue: the standing query holds $settled where the ad-hoc query answers $expected")
    ()
  }

  /** Register the standing query first, then apply the steps, comparing against the ad-hoc query after every step
    * that settles and after the last one.
    */
  private def runSequence(query: String, steps: Seq[Step], describe: Int => String): Unit = {
    val reported = new ConcurrentLinkedQueue[StandingQueryResult]()
    val sqId = register(query, reported)
    try {
      steps.zipWithIndex.foreach {
        case (Write(text, settle), i) =>
          val _ = runAdHoc(text)
          if (settle) awaitAgreement(query, reported, describe(i))
        case (SleepNodes(idsQuery), _) => sleepNodes(idsQuery)
      }
      awaitAgreement(query, reported, s"${describe(steps.size - 1)}, at the end")
    } finally cancel(sqId)
  }

  private def sequenceCase(name: String, standingQuery: String, steps: Step*): Unit =
    test(name)(runSequence(standingQuery, steps, i => s"after step ${i + 1} of ${steps.size}: ${steps(i)}"))

  // Taking away the last edge that matches cancels the far node's part of the pattern, and putting it back
  // subscribes to it again. The part is named by its constraints, so the second subscription has the same name as
  // the first, and anything the first left behind can make the second look like a duplicate to be skipped. The match
  // would then come back only if the far node changed on its own account, which in an ordinary graph may be never.
  // What is left behind depends on what the far node's part subscribes to, so each shape of far side is a case.

  /** Match each named node by an id made from its name, as `nodes("a", "b")` matches `a` and `b`. */
  private def nodes(names: String*): String =
    names.map(n => s"($n) WHERE id($n) = idFrom('${n}_X')").mkString("MATCH ", " MATCH ", "")

  /** Three ways to take away an edge from `from` to `to` and put it back, each a test in its own corner of the
    * graph. `_X` in every argument stands for a suffix unique to the test, made from `corner` and the variant, as in
    * [[oracleCase]].
    */
  private def takeAwayAndPutBack(
    name: String,
    corner: Int,
    standingQuery: String,
    setup: String,
    from: String,
    edge: String,
    to: String,
    sleepBetween: Boolean = false,
  ): Unit = {
    val ends = nodes(from, to)
    val remove = s"MATCH ($from)-[e:$edge]->($to) WHERE id($from) = idFrom('${from}_X') AND " +
      s"id($to) = idFrom('${to}_X') DELETE e"
    val add = s"$ends CREATE ($from)-[:$edge]->($to)"
    val sleep =
      Seq(SleepNodes(s"$ends RETURN id($from) AS id UNION $ends RETURN id($to) AS id")).filter(_ => sleepBetween)

    def variant(label: String, variant: String, steps: Step*): Unit = {
      def scoped(text: String) = text.replace("_X", s"_$corner$variant")
      sequenceCase(
        s"$name: $label",
        scoped(standingQuery),
        steps.map {
          case Write(text, settle) => Write(scoped(text), settle)
          case SleepNodes(text) => SleepNodes(scoped(text))
        }: _*,
      )
    }

    variant(
      "an edge taken away and put back is matched again",
      "a",
      Seq(Write(setup), Write(remove)) ++ sleep :+ Write(add): _*,
    )
    variant(
      "an edge taken away and put back before the far node has heard it was gone is matched again",
      "b",
      Write(setup),
      Write(remove, settle = false),
      Write(add),
    )
    variant(
      "an edge taken away and put back in one query is matched again",
      "c",
      Write(setup),
      Write(s"$remove WITH $from, $to CREATE ($from)-[:$edge]->($to)"),
    )
  }

  takeAwayAndPutBack(
    "a far node matched on one property",
    corner = 11,
    standingQuery = "MATCH (n)-[:e11_X]->(m) WHERE n.p11_X IS NOT NULL AND m.q11_X IS NOT NULL RETURN n.p11_X, m.q11_X",
    setup = s"${nodes("a", "b")} SET a.p11_X = 'a', b.q11_X = 'b' CREATE (a)-[:e11_X]->(b)",
    from = "a",
    edge = "e11_X",
    to = "b",
  )

  takeAwayAndPutBack(
    "a far node matched on a label and a property",
    corner = 12,
    standingQuery =
      "MATCH (n)-[:e12_X]->(m:L12_X) WHERE n.p12_X IS NOT NULL AND m.q12_X IS NOT NULL RETURN n.p12_X, m.q12_X",
    setup = s"${nodes("a", "b")} SET a.p12_X = 'a', b.q12_X = 'b', b:L12_X CREATE (a)-[:e12_X]->(b)",
    from = "a",
    edge = "e12_X",
    to = "b",
  )

  takeAwayAndPutBack(
    "a far node matched on a label and returned by id",
    corner = 13,
    standingQuery = "MATCH (n)-[:e13_X]->(m:L13_X) RETURN strId(n), strId(m)",
    setup = s"${nodes("a", "b")} SET b:L13_X CREATE (a)-[:e13_X]->(b)",
    from = "a",
    edge = "e13_X",
    to = "b",
  )

  takeAwayAndPutBack(
    "a far node matched by id",
    corner = 14,
    standingQuery = "MATCH (n)-[:e14_X]->(m) WHERE n.p14_X IS NOT NULL AND id(m) = idFrom('b_X') RETURN n.p14_X",
    setup = s"${nodes("a", "b")} SET a.p14_X = 'a' CREATE (a)-[:e14_X]->(b)",
    from = "a",
    edge = "e14_X",
    to = "b",
  )

  takeAwayAndPutBack(
    "the first edge of a chain of two",
    corner = 15,
    standingQuery = """MATCH (n)-[:e15_X]->(m)-[:f15_X]->(o)
                      |WHERE n.p15_X IS NOT NULL AND m.q15_X IS NOT NULL AND o.r15_X IS NOT NULL
                      |RETURN n.p15_X, o.r15_X""".stripMargin,
    setup = s"${nodes("a", "b", "c")} SET a.p15_X = 'a', b.q15_X = 'b', c.r15_X = 'c' " +
      "CREATE (a)-[:e15_X]->(b)-[:f15_X]->(c)",
    from = "a",
    edge = "e15_X",
    to = "b",
  )

  takeAwayAndPutBack(
    "the second edge of a chain of two",
    corner = 16,
    standingQuery = """MATCH (n)-[:e16_X]->(m)-[:f16_X]->(o)
                      |WHERE n.p16_X IS NOT NULL AND m.q16_X IS NOT NULL AND o.r16_X IS NOT NULL
                      |RETURN n.p16_X, o.r16_X""".stripMargin,
    setup = s"${nodes("a", "b", "c")} SET a.p16_X = 'a', b.q16_X = 'b', c.r16_X = 'c' " +
      "CREATE (a)-[:e16_X]->(b)-[:f16_X]->(c)",
    from = "b",
    edge = "f16_X",
    to = "c",
  )

  takeAwayAndPutBack(
    "a far node matched on a label and a property, both ends put to sleep while the edge is gone",
    corner = 17,
    standingQuery =
      "MATCH (n)-[:e17_X]->(m:L17_X) WHERE n.p17_X IS NOT NULL AND m.q17_X IS NOT NULL RETURN n.p17_X, m.q17_X",
    setup = s"${nodes("a", "b")} SET a.p17_X = 'a', b.q17_X = 'b', b:L17_X CREATE (a)-[:e17_X]->(b)",
    from = "a",
    edge = "e17_X",
    to = "b",
    sleepBetween = true,
  )

  sequenceCase(
    "a far node's label taken away and put back is matched again",
    "MATCH (n)-[:e18_r]->(m:L18_r) WHERE n.p18_r IS NOT NULL AND m.q18_r IS NOT NULL RETURN n.p18_r, m.q18_r",
    Write(s"${nodes("a", "b")} SET a.p18_X = 'a', b.q18_X = 'b', b:L18_X CREATE (a)-[:e18_X]->(b)".replace("_X", "_r")),
    Write(s"${nodes("b")} REMOVE b:L18_X".replace("_X", "_r")),
    Write(s"${nodes("b")} SET b:L18_X".replace("_X", "_r")),
  )

  /** An edge taken away, a node still holding a state for it changed, and the edge put back, over and over with no
    * pause for the standing query to catch up.
    *
    * The change makes the leftover state report to a part that is gone, and the node answering that report cancels
    * the leftover's subscription. The re-added edge recreates the part, which subscribes again under the same
    * identity, so each cycle sends that cancellation and that subscription to the same node at nearly the same time.
    * Whichever order they arrive in, the query must end up matching the edge.
    */
  private def churnCase(
    name: String,
    corner: Int,
    standingQuery: String,
    setup: String,
    from: String,
    edge: String,
    to: String,
    change: Int => Seq[String],
  ): Unit = {
    def scoped(text: String) = text.replace("_X", s"_${corner}r")
    val remove = s"MATCH ($from)-[e:$edge]->($to) WHERE id($from) = idFrom('${from}_X') AND " +
      s"id($to) = idFrom('${to}_X') DELETE e"
    val add = s"${nodes(from, to)} CREATE ($from)-[:$edge]->($to)"
    val cycles = 25
    val separate = (1 to cycles).flatMap(i =>
      Write(remove, settle = false) +: change(i).map(Write(_, settle = false)) :+ Write(add, settle = false),
    )
    val together = (1 to cycles).map(i =>
      Write(
        s"$remove WITH $from, $to ${change(i).mkString(" WITH * ")} CREATE ($from)-[:$edge]->($to)",
        settle = false,
      ),
    )
    for ((label, steps) <- Seq("in separate queries" -> separate, "in one query each time" -> together))
      sequenceCase(
        s"$name: taken away, changed and put back $cycles times without settling, $label, is matched at the end",
        scoped(standingQuery),
        (Write(setup) +: steps).map {
          case Write(text, settle) => Write(scoped(text), settle)
          case other => other
        }: _*,
      )
  }

  churnCase(
    "a far node matched on a label and a property",
    corner = 19,
    standingQuery =
      "MATCH (n)-[:e19_X]->(m:L19_X) WHERE n.p19_X IS NOT NULL AND m.q19_X IS NOT NULL RETURN n.p19_X, m.q19_X",
    setup = s"${nodes("a", "b")} SET a.p19_X = 'a', b.q19_X = 'b', b:L19_X CREATE (a)-[:e19_X]->(b)",
    from = "a",
    edge = "e19_X",
    to = "b",
    change = i => Seq(s"${nodes("b")} SET b.q19_X = 'b$i'"),
  )

  churnCase(
    "the first edge of a chain of two, changing the far end twice",
    corner = 20,
    standingQuery = """MATCH (n)-[:e20_X]->(m)-[:f20_X]->(o)
                      |WHERE n.p20_X IS NOT NULL AND m.q20_X IS NOT NULL AND o.r20_X IS NOT NULL
                      |RETURN n.p20_X, o.r20_X""".stripMargin,
    setup = s"${nodes("a", "b", "c")} SET a.p20_X = 'a', b.q20_X = 'b', c.r20_X = 'c' " +
      "CREATE (a)-[:e20_X]->(b)-[:f20_X]->(c)",
    from = "a",
    edge = "e20_X",
    to = "b",
    // The first change reaches the leftover edge part on `b`, which finds its own parent gone; the second finds
    // that edge part gone too, and is what cancels the state on `c`.
    change = i => Seq(s"${nodes("c")} SET c.r20_X = 'c${i}a'", s"${nodes("c")} SET c.r20_X = 'c${i}b'"),
  )

  /** Random writes over a handful of nodes, checked against the ad-hoc query as they go. Each run has its own corner
    * of the graph and its own seed, and a failure names both along with the step, which is enough to replay it.
    *
    * Every node starts out matching every node constraint, so most edges complete a match. Removals pick edges that
    * exist and re-additions pick edges recently removed: drawn uniformly, a removal mostly misses, and an edge taken
    * away is rarely put back, which is the change this is here to exercise.
    */
  private def randomCase(seed: Long, patternIndex: Int, patternName: String, pattern: String => String): Unit = {
    val suffix = s"r${seed}p$patternIndex"
    val random = new scala.util.Random(seed)
    val nodeCount = 4
    def node(i: Int) = s"idFrom('r$i$suffix')"
    def edgeWrite(edge: (String, Int, Int), create: Boolean): String = {
      val (label, from, to) = edge
      if (create)
        s"MATCH (x), (y) WHERE id(x) = ${node(from)} AND id(y) = ${node(to)} CREATE (x)-[:${label}_$suffix]->(y)"
      else s"MATCH (x)-[r:${label}_$suffix]->(y) WHERE id(x) = ${node(from)} AND id(y) = ${node(to)} DELETE r"
    }
    def one(f: String => String): String = s"MATCH (x) WHERE id(x) = ${node(random.nextInt(nodeCount))} ${f("x")}"
    var present = Set.empty[(String, Int, Int)]
    var gone = Vector.empty[(String, Int, Int)]
    def pick[A](from: Seq[A]): A = from(random.nextInt(from.size))
    def write(): Step = {
      val text = random.nextInt(10) match {
        case 0 | 1 | 2 if present.nonEmpty =>
          val edge = pick(present.toVector.sorted)
          present -= edge
          gone = (edge +: gone).take(3)
          edgeWrite(edge, create = false)
        case 3 | 4 | 5 if gone.nonEmpty =>
          val edge = pick(gone)
          gone = gone.filterNot(_ == edge)
          present += edge
          edgeWrite(edge, create = true)
        case 0 | 1 | 2 | 3 | 4 | 5 | 6 =>
          val from = random.nextInt(nodeCount)
          val edge = (pick(Seq("e", "f")), from, (from + 1 + random.nextInt(nodeCount - 1)) % nodeCount)
          present += edge
          gone = gone.filterNot(_ == edge)
          edgeWrite(edge, create = true)
        case 7 => one(x => if (random.nextBoolean()) s"SET $x:L_$suffix" else s"REMOVE $x:L_$suffix")
        case 8 => one(x => if (random.nextBoolean()) s"SET $x.p_$suffix = 'x'" else s"REMOVE $x.p_$suffix")
        case _ => one(x => if (random.nextBoolean()) s"SET $x.q_$suffix = 'q'" else s"REMOVE $x.q_$suffix")
      }
      Write(text, settle = random.nextInt(4) != 0)
    }
    val everyNode =
      (0 until nodeCount).map(i => s"MATCH (x) WHERE id(x) = ${node(i)} RETURN id(x) AS id").mkString(" UNION ")
    val start = (0 until nodeCount).map(i =>
      Write(s"MATCH (x) WHERE id(x) = ${node(i)} SET x:L_$suffix, x.p_$suffix = 'x', x.q_$suffix = 'q'"),
    )
    val steps = start ++ Vector.fill(60)(if (random.nextInt(20) == 0) SleepNodes(everyNode) else write())
    test(s"random writes, seed $seed, $patternName") {
      runSequence(pattern(suffix), steps, i => s"seed $seed, $patternName, after step ${i + 1}: ${steps(i)}")
    }
  }

  private val randomPatterns: Seq[(String, String => String)] = Seq(
    "label on the far node" -> (s => s"MATCH (n)-[:e_$s]->(m:L_$s) WHERE n.p_$s IS NOT NULL RETURN n.p_$s, strId(m)"),
    "property on the far node" ->
    (s => s"MATCH (n)-[:e_$s]->(m) WHERE n.p_$s IS NOT NULL AND m.q_$s IS NOT NULL RETURN n.p_$s, m.q_$s"),
    "chain of two" ->
    (s => s"MATCH (n)-[:e_$s]->(m)-[:f_$s]->(o:L_$s) WHERE m.q_$s IS NOT NULL RETURN strId(n), strId(o)"),
  )

  for {
    seed <- 1L to 4L
    ((patternName, pattern), i) <- randomPatterns.zipWithIndex
  } randomCase(seed, i, patternName, pattern)
}

object StandingQueryConvergenceOracle {

  /** One row of an answer, in the one shape both sides can be read into. */
  private type Row = Map[String, QuineValue]

  /** What a standing query settled on, and how it got there. */
  final private case class Settled(rows: Vector[Row], matches: Int, withdrawals: Int)

  /** One change to the graph in a sequence case. */
  sealed abstract private class Step

  /** A write. When `settle`, the standing query must agree with the ad-hoc one before the next step runs; without
    * it the next step can overtake whatever this one set moving.
    */
  final private case class Write(cypher: String, settle: Boolean = true) extends Step

  /** Put to sleep every node whose id `idsQuery` returns, so the next step finds them restored from storage. */
  final private case class SleepNodes(idsQuery: String) extends Step
}
