package com.thatdot.quine.app.v2api.definitions.query.standing

import cats.data.NonEmptyList
import io.circe.generic.extras.semiauto.{deriveConfiguredDecoder, deriveConfiguredEncoder}
import io.circe.{Decoder, Encoder}
import sttp.tapir.Schema
import sttp.tapir.Schema.annotations.{description, title}

import com.thatdot.api.v2.ResourceName
import com.thatdot.api.v2.TypeDiscriminatorConfig.instances.{circeConfig, tapirConfig}
import com.thatdot.api.v2.schema.ThirdPartySchemas.cats._
import com.thatdot.common.security.Secret
import com.thatdot.quine.app.v2api.definitions.outputs.QuineDestinationSteps
import com.thatdot.quine.app.v2api.definitions.outputs.QuineDestinationSteps.CypherQuery
import com.thatdot.quine.app.v2api.definitions.query.standing.Predicate.OnlyPositiveMatch
import com.thatdot.quine.app.v2api.definitions.query.standing.StandingQueryResultTransformation.InlineData

@title(StandingQueryResultWorkflow.apiTitle)
@description(StandingQueryResultWorkflow.apiDescription)
case class StandingQueryResultWorkflow(
  @description("Name of this output Workflow, unique within the Standing Query.")
  name: ResourceName,
  @description("A `StandingQueryResult` filter (one of any built-in options), which runs before any enrichment query.")
  filter: Option[Predicate] = None,
  @description("A transformation function to apply to each result.")
  preEnrichmentTransformation: Option[StandingQueryResultTransformation] = None,
  @description("A `CypherQuery` that returns data.")
  resultEnrichment: Option[CypherQuery] = None,
  @description("The destinations to which the latest data passed through the workflow steps shall be delivered.")
  destinations: NonEmptyList[QuineDestinationSteps],
)

object StandingQueryResultWorkflow {
  implicit val encoder: Encoder[StandingQueryResultWorkflow] = deriveConfiguredEncoder
  implicit val decoder: Decoder[StandingQueryResultWorkflow] = deriveConfiguredDecoder
  implicit lazy val schema: Schema[StandingQueryResultWorkflow] = Schema.derived

  /** Encoder that preserves credential values for persistence.
    * Requires witness (`import Secret.Unsafe._`) to call.
    */
  def preservingEncoder(implicit ev: Secret.UnsafeAccess): Encoder[StandingQueryResultWorkflow] = {
    // Use preserving encoder for destinations that may contain secrets
    implicit val quineDestinationStepsEncoder: Encoder[QuineDestinationSteps] =
      QuineDestinationSteps.preservingEncoder
    deriveConfiguredEncoder
  }

  val exampleToStandardOut: StandingQueryResultWorkflow = StandingQueryResultWorkflow(
    name = ResourceName.unsafeFromString("stdout-example"),
    filter = Some(OnlyPositiveMatch),
    preEnrichmentTransformation = Some(InlineData),
    resultEnrichment = Some(CypherQuery(CypherQuery.exampleQuery)),
    destinations = NonEmptyList.one(QuineDestinationSteps.StandardOut),
  )
  val examples: Seq[StandingQueryResultWorkflow] = Seq(exampleToStandardOut)

  val apiTitle: String = "Standing Query Result Workflow"
  val apiDescription: String =
    """A workflow that modifies the stream of standing query results and sends them to destinations. Each workflow
      |comprises four steps, three of which are optional, that run sequentially in the following order:
      |
      | 1. `filter` (optional) – Filters the results based on some predefined predicate.
      | 2. `preEnrichmentTransformation` (optional) – Transforms each result using some predefined function.
      | 3. `resultEnrichment` (optional) – Transforms each result by running a Cypher query on the result and the
      |    current state of the graph. Commonly, this Cypher query gathers other information from the graph to
      |    package with the result to make the output more complete (a process called *enrichment*).
      | 4. `destinations` – Passes the result of the previous steps to each specified destination.
      |
      |""".stripMargin
}
