package com.thatdot.quine.compiler.cypher

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should

import com.thatdot.common.logging.Log.LogConfig
import com.thatdot.quine.graph.QuineIdLongProvider
import com.thatdot.quine.graph.cypher.{CypherException, Expr, Value}

/** [[compileExpression]]: an expression that needs no graph compiles to one that evaluates on its own, and one that
  * does need the graph is refused.
  */
class CompileExpressionTest extends AnyFunSuite with should.Matchers {

  implicit private val idProvider: QuineIdLongProvider = QuineIdLongProvider()
  implicit private val logConfig: LogConfig = LogConfig.permissive

  private def evaluate(expression: String, parameters: Map[String, Value] = Map.empty): Value =
    compileExpression(expression, parameters.keys.toSeq, cache = false).evaluate(parameters)

  test("a literal list") {
    evaluate("""["a", "b"]""") shouldBe Expr.List(Vector(Expr.Str("a"), Expr.Str("b")))
  }

  test("arithmetic") {
    evaluate("1 + 2") shouldBe Expr.Integer(3)
  }

  test("a function of a parameter") {
    evaluate("[toString($that)]", Map("that" -> Expr.Integer(7))) shouldBe Expr.List(Vector(Expr.Str("7")))
  }

  test("an expression that reads the graph is refused") {
    a[CypherException.Compile] should be thrownBy compileExpression("[(n)-->() | n]", cache = false)
  }
}
