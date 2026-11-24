package com.thatdot.quine.app.v2api.definitions

import java.util.{Properties, UUID}

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.CollectionHasAsScala
import scala.util.Either

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.{Materializer, StreamDetachedException}
import org.apache.pekko.util.{ByteString, Timeout}

import cats.data.{EitherT, NonEmptyList}
import cats.implicits._
import shapeless.{:+:, CNil, Coproduct}

import com.thatdot.api.v2.ErrorResponse.{BadRequest, NotFound, ServerError}
import com.thatdot.api.v2.outputs.{Format, OutputFormat}
import com.thatdot.api.v2.{ErrorDetail, ProductVersion}
import com.thatdot.common.logging.Log._
import com.thatdot.common.quineid.QuineId
import com.thatdot.quine.app.config.BaseConfig
import com.thatdot.quine.app.model.ingest.util.KafkaSettingsValidator
import com.thatdot.quine.app.model.ingest.util.KafkaSettingsValidator.ErrorString
import com.thatdot.quine.app.model.ingest2.V2IngestEntities.{QuineIngestConfiguration => V2IngestConfiguration}
import com.thatdot.quine.app.model.ingest2.source.QuineValueIngestQuery
import com.thatdot.quine.app.model.ingest2.{KafkaIngest, QuineIngest, ReactiveStreamIngest, V2IngestEntities}
import com.thatdot.quine.app.model.outputs2.destination.NoveltyEndpoints
import com.thatdot.quine.app.model.outputs2.query.{AllNodeScanException, CypherQuery => CypherQueryModel}
import com.thatdot.quine.app.routes._
import com.thatdot.quine.app.v2api.converters._
import com.thatdot.quine.app.v2api.definitions.ApiUiStyling.{GraphFeed, SampleQuery, UiNodeAppearance, UiNodeQuickQuery}
import com.thatdot.quine.app.v2api.definitions.ingest2.{ApiIngest, DeadLetterQueueOutput}
import com.thatdot.quine.app.v2api.definitions.outputs.QuineDestinationSteps
import com.thatdot.quine.app.v2api.definitions.query.{standing => ApiStanding}
import com.thatdot.quine.app.v2api.endpoints.V2AdministrationEndpointEntities
import com.thatdot.quine.app.v2api.endpoints.V2AdministrationEndpointEntities.{TGraphHashCode, TQuineInfo}
import com.thatdot.quine.app.{BaseApp, QuineBuildInfo, SchemaCache}
import com.thatdot.quine.compiler.cypher
import com.thatdot.quine.exceptions.NamespaceNotFoundException
import com.thatdot.quine.graph.cypher.CypherException
import com.thatdot.quine.graph.{
  AlgorithmGraph,
  BaseGraph,
  CypherOpsGraph,
  InMemoryNodeLimit,
  InvalidQueryPattern,
  LiteralOpsGraph,
  MemberIdx,
  NamespaceId,
  StandingQueryOpsGraph,
}
import com.thatdot.quine.model.Milliseconds
import com.thatdot.quine.persistor.PersistenceAgent
import com.thatdot.quine.util.StringInput.filenameOrUrl
import com.thatdot.quine.{QuineCoreBuildInfo, routes => V1}

object ApplicationApiMethods {

  /** How a caller enumerates every ingest running on this host, in every namespace, for the snapshot.
    *
    * The caller enumerates rather than the snapshot walking `graph.getNamespaces`: a hot spare runs
    * cluster-ingest partitions in namespaces its namespace cache never learns.
    *
    * IMPORTANT: implementations must enumerate the LOCAL host's ingests only. QuineEnterpriseApp's
    * `getV2IngestStreams` override routes through the cluster interface, so passing it here from the
    * per-member backpressure callback would nest a cluster-wide broadcast inside the broadcast and
    * attribute every member's ingests to every host's snapshot.
    */
  type LocalIngestEnumeration = () => Future[Seq[LocalIngest]]

  /** One ingest running on this host, as the backpressure snapshot needs to see it.
    *
    * Two names, because they answer different questions. `displayName` is the logical stream the
    * dashboard groups by, so a cluster ingest's partitions roll up into the one stream they are.
    * `metricsName` is the per-worker identity the pressure gauges were registered under
    * ([[com.thatdot.quine.app.model.ingest2.source.DecodedSource]] keys them by the source's own
    * name), so a partition's stage states are still findable. For a local ingest the two are equal.
    *
    * `sourceType` is empty when the host knows the ingest only as a partition it is not running.
    */
  final case class LocalIngest(
    namespace: NamespaceId,
    displayName: String,
    metricsName: String,
    sourceType: String,
    status: V2AdministrationEndpointEntities.IngestSnapshotStatus,
    rateLimit: Option[Int],
    rate: Double,
    totalCount: Long,
    partition: Option[Int],
  )
  object LocalIngest {
    def sourceTypeOf(info: V2IngestEntities.IngestStreamInfo): String =
      info.settings.source.getClass.getSimpleName.stripSuffix("$")

    def of(namespace: NamespaceId, name: String, info: V2IngestEntities.IngestStreamInfo): LocalIngest =
      LocalIngest(
        namespace = namespace,
        displayName = name,
        metricsName = name,
        sourceType = sourceTypeOf(info),
        status = info.status match {
          case V2IngestEntities.IngestStreamStatus.Running =>
            V2AdministrationEndpointEntities.IngestSnapshotStatus.Running
          case V2IngestEntities.IngestStreamStatus.Paused =>
            V2AdministrationEndpointEntities.IngestSnapshotStatus.Paused
          case V2IngestEntities.IngestStreamStatus.Restored =>
            V2AdministrationEndpointEntities.IngestSnapshotStatus.Restored
          case V2IngestEntities.IngestStreamStatus.Completed =>
            V2AdministrationEndpointEntities.IngestSnapshotStatus.Completed
          case V2IngestEntities.IngestStreamStatus.Terminated =>
            V2AdministrationEndpointEntities.IngestSnapshotStatus.Terminated
          case V2IngestEntities.IngestStreamStatus.Failed =>
            V2AdministrationEndpointEntities.IngestSnapshotStatus.Failed
        },
        rateLimit = info.settings.maxPerSecond,
        rate = info.stats.rates.oneMinute,
        totalCount = info.stats.ingestedCount,
        partition = None,
      )
  }

  /** Build a [[V2AdministrationEndpointEntities.BackpressureSnapshot]] for the local host from `graph`
    * alone, given a caller-supplied `hostInfo`/`persistorType` (these differ between a config-backed
    * caller like [[QuineApiMethods]] and a config-free caller like `QuineEnterpriseApp`, which builds
    * `hostInfo` from `graph.clusterFormationConfig` instead) and a caller-supplied local ingest
    * enumeration (see [[LocalIngestEnumeration]]).
    */
  def buildBackpressureSnapshot(
    graph: BaseGraph with StandingQueryOpsGraph,
    listLocalIngests: Option[LocalIngestEnumeration],
    hostInfo: V2AdministrationEndpointEntities.HostInfo,
    persistorType: String,
  ): Future[V2AdministrationEndpointEntities.BackpressureSnapshot] = {
    import V2AdministrationEndpointEntities._
    import com.thatdot.quine.util.BackpressureLevel
    val gaugeSnapshot = graph.pressureGaugeRegistry.snapshot()
    val closedCount = graph.ingestValve.getClosedCount

    def bpState(level: BackpressureLevel): String = level match {
      case BackpressureLevel.Flowing => "FLOWING"
      case BackpressureLevel.Constrained => "CONSTRAINED"
      case BackpressureLevel.Backpressured => "BACKPRESSURED"
    }

    // ── Persistor ──
    val metricsReport = GenerateMetrics.metricsReport(graph)
    val persistor = PersistorSnapshot(
      `type` = persistorType,
      writeLatencyMs = metricsReport.timers.find(_.name == "persistor.persist-event").map(_.mean).getOrElse(0.0),
      readLatencyMs = metricsReport.timers.find(_.name == "persistor.get-latest-snapshot").map(_.mean).getOrElse(0.0),
    )

    // ── Global valve ──
    val globalValve = GlobalValve(
      isOpen = closedCount == 0,
      closedCount = closedCount,
      oneMinuteClosures = graph.ingestValve.recentClosureCount,
    )

    // ── Ingests ──
    val gaugesByPipeline = gaugeSnapshot.groupBy { case (k, _) => (k.pipelineType, k.namespace, k.streamName) }

    // Per-stage gauge states for an ingest — present only while it is actively running.
    def ingestStages(ns: String, name: String): IngestStages = {
      val stageMap = gaugesByPipeline
        .getOrElse(("ingest", ns, name), Seq.empty)
        .map { case (k, v) => k.stagePosition -> bpState(v) }
        .toMap
      IngestStages(
        source = stageMap.getOrElse("source", "FLOWING"),
        preGraphWrite = stageMap.getOrElse("pre-graph-write", "FLOWING"),
        postGraphWrite = stageMap.get("post-graph-write"),
      )
    }

    // Enumerate ingests from the authoritative ingest manager, not the gauge registry, so that failed /
    // restored / terminal ingests stay visible with their real (live) status. A terminated ingest has
    // already deregistered its gauges, so a gauge-driven list would silently drop it.
    val ingestsF: Future[Seq[IngestSnapshot]] = listLocalIngests match {
      case None => Future.successful(Seq.empty)
      case Some(listIngests) =>
        listIngests().map(_.map { entry =>
          val ns = entry.namespace.name
          IngestSnapshot(
            name = entry.displayName,
            namespace = ns,
            sourceType = entry.sourceType,
            status = entry.status,
            rateLimit = entry.rateLimit,
            rate = entry.rate,
            totalCount = entry.totalCount,
            stages = ingestStages(ns, entry.metricsName),
            partition = entry.partition,
          )
        })(graph.nodeDispatcherEC)
    }

    // ── Standing queries ──
    // Group SQ output gauges by (ns, sqName) → outputs
    import scala.jdk.CollectionConverters._
    val allMeters = graph.metrics.metricRegistry.getMeters.asScala

    val sqOutputPipelines: Seq[((String, String), SqOutputSnapshot)] = gaugesByPipeline.toSeq.collect {
      case (("sq-output", ns, streamName), stages) =>
        val parts = streamName.split('/')
        val sqName = parts.head
        val outputName = if (parts.length > 1) parts.tail.mkString("/") else streamName

        // Destinations from gauge keys. `stages` is a Map, so its iteration order is arbitrary —
        // sort by the destination's own index to give every host the same order. Without that, two
        // members' destination lists cannot be zipped together to attribute backpressure to a
        // cluster position, and even a single host's icons could reshuffle between polls.
        val destinations = stages.toSeq
          .collect {
            case (k, v) if k.stagePosition.startsWith("destination-") =>
              // stagePosition is "destination-<index>-<type-slug>" (see StandingQueryResultWorkflow).
              // The index disambiguates multiple destinations of the same type and is carried through
              // to the API; the slug that follows it names the type. The slug itself contains hyphens
              // ("standard-out"), so split on the FIRST hyphen only.
              val rest = k.stagePosition.stripPrefix("destination-")
              val index = rest.takeWhile(_.isDigit).toIntOption.getOrElse(0)
              val slug = rest.dropWhile(_ != '-').stripPrefix("-")
              // Capitalize slug to match API class naming: "standard-out" → "StandardOut", "drop" → "Drop"
              val destType = slug.split('-').map(_.capitalize).mkString
              DestinationSnapshot(index = index, `type` = destType, state = bpState(v))
          }
          .sortBy(_.index)

        // Enrichment detection
        val hasPreWorkflow = stages.keys.exists(_.stagePosition == "pre-workflow")
        val hasPostEnrichMeter = allMeters.contains(s"sq.output.$ns.$streamName.post-enrichment")
        val hasEnrichment = hasPreWorkflow || hasPostEnrichMeter
        val enrichmentState =
          if (hasEnrichment)
            stages
              .collectFirst { case (k, v) if k.stagePosition == "pre-workflow" => bpState(v) }
              .orElse(Some("FLOWING"))
          else None

        // Throughput meter
        val meterSuffix = if (hasEnrichment) "post-enrichment" else "throughput"
        val throughputMeter = graph.metrics.metricRegistry.meter(s"sq.output.$ns.$streamName.$meterSuffix")

        (ns, sqName) -> SqOutputSnapshot(
          name = outputName,
          rate = throughputMeter.getOneMinuteRate,
          totalCount = throughputMeter.getCount,
          hasEnrichment = hasEnrichment,
          enrichmentState = enrichmentState,
          destinations = destinations,
        )
    }

    // Outputs grouped by (ns, sqName). Only outputs register gauges, so an SQ with no outputs has no
    // entry here — which is why the SQ list below is driven by the authoritative running-SQ list.
    val outputsBySq: Map[(String, String), Seq[SqOutputSnapshot]] =
      sqOutputPipelines.groupBy(_._1).map { case (key, entries) => key -> entries.map(_._2) }

    // Enumerate standing queries from the LOCAL running-SQ list (this member only — not the cluster
    // interface), so SQs with no outputs still appear. Queue metrics come from the local running SQ;
    // outputs (with their gauges) are attached where present.
    val standingQueries: Seq[StandingQuerySnapshot] = for {
      nsId <- graph.getNamespaces.toSeq
      nsSqs <- graph.standingQueries(nsId).toSeq
      (_, runningSq) <- nsSqs.runningStandingQueries
    } yield {
      val sqInfo = runningSq.query
      val ns = nsId.name
      val threshold = sqInfo.queueBackpressureThreshold
      val maxSize = sqInfo.queueMaxSize
      val bufferCount = runningSq.bufferCount
      val sqMetrics = runningSq.metrics
      val queue = SqQueue(
        bufferCount = bufferCount,
        backpressureThreshold = threshold,
        maxSize = maxSize,
        thresholdRatio = if (threshold > 0) math.min(bufferCount.toDouble / threshold, 1.0) else 0.0,
        capacityRatio = if (maxSize > 0) math.min(bufferCount.toDouble / maxSize, 1.0) else 0.0,
        totalProduced = sqMetrics.resultMeter.getCount,
        totalCancellations = sqMetrics.cancellationMeter.getCount,
        totalDropped = sqMetrics.droppedCounter.getCount,
        totalConsumed = sqMetrics.consumptionMeter.getCount,
        productionRate = sqMetrics.resultMeter.getOneMinuteRate,
        consumptionRate = sqMetrics.consumptionMeter.getOneMinuteRate,
      )
      StandingQuerySnapshot(
        name = sqInfo.name,
        namespace = ns,
        queue = queue,
        outputs = outputsBySq.getOrElse((ns, sqInfo.name), Seq.empty),
      )
    }

    // Authoritative graph list — the same source and naming the standing-query enumeration above uses,
    // so idle graphs (no ingests, no standing queries) still reach the diagram rather than being
    // implied only by the pipelines that happen to be running in them. A hot spare's cache lacks the
    // graphs its partitions run in, so those come from the ingests themselves.
    ingestsF.map { ingests =>
      val namespaces: Seq[String] = (graph.getNamespaces.map(_.name) ++ ingests.map(_.namespace)).toSeq.distinct.sorted
      BackpressureSnapshot(
        timestamp = java.time.Instant.now(),
        host = hostInfo,
        cluster = None, // Overridden by enterprise
        namespaces = namespaces,
        globalValve = globalValve,
        ingests = ingests,
        standingQueries = standingQueries,
        persistor = persistor,
      )
    }(ExecutionContext.parasitic)
  }
}

trait ApplicationApiMethods {
  val graph: BaseGraph with LiteralOpsGraph with CypherOpsGraph with StandingQueryOpsGraph
  val app: BaseApp with SchemaCache with QueryUiConfigurationState
  def productVersion: ProductVersion

  /** Version of the product these methods serve. */
  protected def version: String

  implicit def timeout: Timeout
  implicit val logConfig: LogConfig
  implicit def materializer: Materializer = graph.materializer
  val config: BaseConfig

  def emptyConfigExample: BaseConfig

  def isReady: Boolean = graph.isReady

  def isLive = true

  // --------------------- Admin Endpoints ------------------------
  def performShutdown(): Future[Unit] = {
    graph.system.terminate()
    Future.successful(())
  }

  def graphHashCode(atTime: Option[Milliseconds], namespace: NamespaceId): Future[TGraphHashCode] =
    graph.requiredGraphIsReadyFuture {
      val at = atTime.getOrElse(Milliseconds.currentTime())
      graph
        .getGraphHashCode(namespace, Some(at))
        .map(elt => TGraphHashCode(elt.toString, java.time.Instant.ofEpochMilli(at.millis)))(ExecutionContext.parasitic)
    }

  def buildInfo: TQuineInfo = {
    val gitCommit: Option[String] = QuineCoreBuildInfo.gitHeadCommit
      .map(_ + (if (QuineCoreBuildInfo.gitUncommittedChanges) "-DIRTY" else ""))
    TQuineInfo(
      version,
      gitCommit,
      QuineCoreBuildInfo.gitHeadCommitDate,
      QuineCoreBuildInfo.javaVmName + " " + QuineCoreBuildInfo.javaVersion + " (" + QuineCoreBuildInfo.javaVendor + ")",
      javaRuntimeVersion = Runtime.version().toString,
      javaAvailableProcessors = sys.runtime.availableProcessors(),
      javaMaxMemory = sys.runtime.maxMemory(),
      PersistenceAgent.CurrentVersion.shortString,
      quineType = productVersion.toString,
    )
  }

  def metaData(implicit ec: ExecutionContext): Future[Map[String, String]] =
    graph.namespacePersistor.getAllMetaData().flatMap { m =>
      Future.successful(m.view.mapValues(new String(_)).toMap)
    }

  def metrics(memberIdx: Option[MemberIdx]): Future[V1.MetricsReport] =
    Future.successful(GenerateMetrics.metricsReport(graph))

  def backpressureSnapshot(): Future[Seq[V2AdministrationEndpointEntities.BackpressureSnapshot]] = {
    import V2AdministrationEndpointEntities._

    // ── Host info ──
    val webserverConfig = config.systemConfigSummary.webserver
    val hostInfo = HostInfo(
      version = version,
      address = webserverConfig.map(_.address).getOrElse("unknown"),
      port = webserverConfig.map(_.port).getOrElse(0),
      pid = ProcessHandle.current.pid(),
      // Single-host products have no cluster position. Enterprise overrides this whole method and
      // supplies each member's own index (see QuineEnterpriseApp.buildLocalBackpressureSnapshot).
      memberIdx = None,
    )
    // The loaded persistor's slug, not config's store.type: the slug reflects what actually
    // loaded, and the enterprise per-member path (which has no config reference) reports the
    // same slug, keeping the persistor type string identical across products.
    val persistorType = graph.namespacePersistor.slug

    // Local enumeration is correct here: this base implementation serves single-host products
    // (OSS/Novelty), whose IngestStreamState reads local state. Enterprise overrides this whole
    // method with a cluster broadcast and supplies its own local enumeration per member.
    val listLocalIngests: Option[ApplicationApiMethods.LocalIngestEnumeration] = app match {
      case iss: IngestStreamState =>
        Some { () =>
          implicit val ec: ExecutionContext = graph.nodeDispatcherEC
          Future
            .traverse(graph.getNamespaces.toSeq) { ns =>
              iss
                .getV2IngestStreams(ns, None)
                .map(_.map { case (_, name, info) => ApplicationApiMethods.LocalIngest.of(ns, name, info) })
            }
            .map(_.flatten)
        }
      case _ => None
    }

    ApplicationApiMethods
      .buildBackpressureSnapshot(graph, listLocalIngests, hostInfo, persistorType)
      .map(Seq(_))(ExecutionContext.parasitic)
  }

  /** @param memberIdx cluster position whose shards to report; ignored here (the local graph
    *   is the only member), overridden where member targeting is meaningful.
    */
  def shardSizes(
    resizes: Map[Int, V1.ShardInMemoryLimit],
    memberIdx: Option[MemberIdx],
  ): Future[Map[Int, V1.ShardInMemoryLimit]] =
    graph
      .shardInMemoryLimits(resizes.fmap(l => InMemoryNodeLimit(l.softLimit, l.hardLimit)))
      .map(_.collect { case (shardIdx, Some(InMemoryNodeLimit(soft, hard))) =>
        shardIdx -> V1.ShardInMemoryLimit(soft, hard)
      })(ExecutionContext.parasitic)

  def requestNodeSleep(quineId: QuineId, namespaceId: NamespaceId): Future[Unit] =
    graph.requiredGraphIsReadyFuture(
      graph.requestNodeSleep(namespaceId, quineId),
    )

  def getSamplesQueries(implicit ctx: ExecutionContext): Future[Vector[SampleQuery]] =
    graph.requiredGraphIsReadyFuture(app.getSampleQueries).map(_.map(UiStylingToApi.apply))
  def getNodeAppearances(implicit ctx: ExecutionContext): Future[Vector[UiNodeAppearance]] =
    graph.requiredGraphIsReadyFuture(app.getNodeAppearances.map(_.map(UiStylingToApi.apply)))
  def getQuickQueries(implicit ctx: ExecutionContext): Future[Vector[UiNodeQuickQuery]] =
    graph.requiredGraphIsReadyFuture(app.getQuickQueries.map(_.map(UiStylingToApi.apply)))

  def analyze(queryText: String, parameters: Seq[String]): QueryEffects = {
    val compiled = cypher.compile(queryText, parameters)
    QueryEffects(
      isReadOnly = compiled.isReadOnly,
      canContainAllNodeScan = compiled.canContainAllNodeScan,
      canCallLlm = compiled.canCallLlm,
    )
  }

//  def isReadOnly(queryText: String, parameters: Seq[String]): Boolean = analyze(queryText, parameters).isReadOnly //cypher.compile(queryText, parameters).isReadOnly
}
// --------------------- End Admin Endpoints ------------------------

// retained functionality methods from in v1 route definitions
import com.thatdot.quine.app.routes.{AlgorithmMethods => V1AlgorithmMethods}

/** Encapsulates access to the running components of quine for individual endpoints. */
trait QuineApiMethods
    extends ApplicationApiMethods
    with V1AlgorithmMethods
    with CypherApiMethods
    with JobApiMethods
    with DebugApiMethods
    with AlgorithmApiMethods {

  override val graph: BaseGraph with LiteralOpsGraph with StandingQueryOpsGraph with CypherOpsGraph with AlgorithmGraph
  override val app: BaseApp
    with StandingQueryStoreV1
    with StandingQueryInterfaceV2
    with IngestStreamState
    with QueryUiConfigurationState
    with SchemaCache

  /** Cluster position to target when a request doesn't specify one; `None` when this node
    * has no cluster positions to target (single node). Not necessarily the serving host's
    * own position — implementations may choose another member (e.g. to route requests
    * served by a host that holds no position).
    */
  def defaultTargetMemberIdx: Option[Int]

  override protected def version: String = QuineBuildInfo.version

  def tapBus: com.thatdot.quine.app.model.outputs2.query.standing.TapBus

  private def mkPauseOperationError(
    operation: String,
  ): PartialFunction[Throwable, Either[BadRequest, Nothing]] = {
    case _: StreamDetachedException =>
      // A StreamDetachedException always occurs when the ingest has failed
      Left(BadRequest.apply(s"Cannot $operation a failed ingest."))
    case e: IngestApiEntities.PauseOperationException =>
      Left(BadRequest.apply(s"Cannot $operation a ${e.statusMsg} ingest."))
  }

  //  endpoint business logic functionality.
  def getProperties: Future[Map[String, String]] = {
    val props: Properties = System.getProperties
    Future.successful(props.keySet.asScala.map(s => s.toString -> props.get(s).toString).toMap[String, String])
  }

  def getNamespaces: Future[List[String]] = Future.apply {
    graph.requiredGraphIsReady()
    app.getNamespaces.map(_.name).toList
  }(ExecutionContext.parasitic)

  def createNamespace(namespace: String): Future[Boolean] =
    app.createNamespace(NamespaceId(namespace))

  def deleteNamespace(namespace: String): Future[Boolean] =
    app.deleteNamespace(NamespaceId(namespace))

  def listAllStandingQueries: Future[List[ApiStanding.StandingQuery.RegisteredStandingQuery]] = {
    implicit val executor: ExecutionContext = ExecutionContext.parasitic
    Future
      .sequence(app.getNamespaces.map(app.getStandingQueriesV2))
      .map(_.toList.flatten)
  }

  // --------------------- Standing Query Endpoints ------------------------
  def listStandingQueries(
    namespaceId: NamespaceId,
  ): Future[Either[NotFound, List[ApiStanding.StandingQuery.RegisteredStandingQuery]]] =
    // Readiness is the App's concern: implementations serving from local state guard
    // internally, and those that route the request elsewhere need no ready local graph.
    app
      .getStandingQueriesV2(namespaceId)
      .map(Right(_): Either[NotFound, List[ApiStanding.StandingQuery.RegisteredStandingQuery]])(
        ExecutionContext.parasitic,
      )
      .recoverWith { case _: NamespaceNotFoundException =>
        Future.successful(Left(NotFound(s"Graph ${namespaceId.name} not found")))
      }(ExecutionContext.parasitic)

  def propagateStandingQuery(
    includeSleeping: Boolean,
    namespaceId: NamespaceId,
    wakeUpParallelism: Int,
  ): Future[Either[NotFound, Unit]] =
    if (!graph.getNamespaces.contains(namespaceId))
      Future.successful(Left(NotFound(s"Graph ${namespaceId.name} not found")))
    else
      graph
        .standingQueries(namespaceId)
        .fold(Future.successful[Either[NotFound, Unit]](Right(()))) {
          _.propagateStandingQueries(Some(wakeUpParallelism).filter(_ => includeSleeping))
            .map(_ => Right(()))(ExecutionContext.parasitic)
        }

  /** Default timeout for Kafka bootstrap server connectivity checks */
  private val KafkaConnectivityTimeout: FiniteDuration = 5.seconds

  private def validateCypherQuery(queryText: String, parameter: String, allowAllNodeScan: Boolean): Option[String] =
    try {
      CypherQueryModel.validateAndCompile(queryText, parameter, allowAllNodeScan)
      None
    } catch {
      case e: CypherException => Some(e.pretty)
      case e: AllNodeScanException => Some(e.getMessage)
    }

  private def validateProtobufSchema(
    format: OutputFormat,
  )(implicit ec: ExecutionContext): Future[Option[NonEmptyList[ErrorString]]] =
    format match {
      case OutputFormat.Protobuf(schemaUrl, typeName) =>
        app.protobufSchemaCache
          .getMessageDescriptor(filenameOrUrl(schemaUrl), typeName, flushOnFail = true)
          .map(_ => Option.empty[NonEmptyList[ErrorString]])
          .recover { case e: IllegalArgumentException =>
            Some(NonEmptyList.one(e.getMessage))
          }
      case _ => Future.successful(None)
    }

  private def validateDestinationSteps(
    destinationSteps: QuineDestinationSteps,
  )(implicit ec: ExecutionContext): Future[Option[NonEmptyList[ErrorString]]] =
    destinationSteps match {
      case k: QuineDestinationSteps.Kafka =>
        val kafkaErrors = KafkaSettingsValidator.validatePropertiesWithConnectivity(
          properties = k.kafkaProperties.view.mapValues(_.toString).toMap,
          bootstrapServers = k.bootstrapServers,
          timeout = KafkaConnectivityTimeout,
        )
        val protobufErrors = validateProtobufSchema(k.format)
        Future
          .sequence(List(kafkaErrors, protobufErrors))
          .map(_.foldLeft(Option.empty[NonEmptyList[ErrorString]])(_ |+| _))
      case cq: QuineDestinationSteps.CypherQuery =>
        Future.successful(
          validateCypherQuery(cq.query, cq.parameter, cq.allowAllNodeScan).map(NonEmptyList.one),
        )
      case n: QuineDestinationSteps.Novelty =>
        Future.successful(
          NonEmptyList.fromList(
            validateNoveltyConnection(n) ++ validateNoveltyScoreGraph(n) ++ validateNoveltyTransformation(n),
          ),
        )
      case f: Format =>
        validateProtobufSchema(f.format)
      case _ => Future.successful(None)
    }

  /** Give every Novelty destination in `workflow` a fresh owner id, replacing any supplied in the
    * request. Done once, here where the output is created, before the workflow is sent to every
    * host and persisted, so all hosts share the id and it survives restarts.
    */
  private def assignNoveltyOwnerIds(
    workflow: ApiStanding.StandingQueryResultWorkflow,
  ): ApiStanding.StandingQueryResultWorkflow =
    workflow.copy(destinations = workflow.destinations.map {
      case novelty: QuineDestinationSteps.Novelty => novelty.copy(ownerId = Some(UUID.randomUUID().toString))
      case other => other
    })

  /** What the destination needs to reach Novelty at all: at least one endpoint, each an http(s)
    * URL, and a model to score against. Checked here as well as in the API schema, since recipes
    * reach this point without the schema's checks.
    */
  private def validateNoveltyConnection(novelty: QuineDestinationSteps.Novelty): List[ErrorString] =
    Option.when(novelty.endpoints.isEmpty)("`endpoints` must list at least one Novelty URL.").toList ++
    novelty.endpoints.flatMap(NoveltyEndpoints.invalidBaseUrl).map(e => s"`endpoints`: $e") ++
    NoveltyEndpoints.invalidModel(novelty.model).toList

  /** The edge label names every edge the destination writes, so it may not be blank; score writes
    * need a positive parallelism.
    */
  private def validateNoveltyScoreGraph(novelty: QuineDestinationSteps.Novelty): List[ErrorString] =
    Option.when(novelty.scoreEdgeLabel.trim.isEmpty)("`scoreEdgeLabel` must not be empty.").toList ++
    Option.when(novelty.parallelism <= 0)("`parallelism` must be positive.").toList

  /** An inline transformation must declare its record format, since the function's output cannot
    * be interpreted without it; a record format describes only an inline transformation.
    */
  private def validateNoveltyTransformation(novelty: QuineDestinationSteps.Novelty): List[ErrorString] =
    (novelty.transformationFunction, novelty.transformationFormat) match {
      case (Some(_), None) => List("`transformationFormat` is required when `transformationFunction` is set.")
      case (None, Some(_)) => List("`transformationFormat` is only allowed when `transformationFunction` is set.")
      case _ => Nil
    }

  private def validateEnrichmentQuery(
    workflow: ApiStanding.StandingQueryResultWorkflow,
  ): Option[NonEmptyList[ErrorString]] =
    workflow.resultEnrichment.flatMap { cq =>
      validateCypherQuery(cq.query, cq.parameter, cq.allowAllNodeScan).map(e =>
        NonEmptyList.one(s"Enrichment query: $e"),
      )
    }

  private def validateWorkflow(
    workflow: ApiStanding.StandingQueryResultWorkflow,
  )(implicit ec: ExecutionContext): Future[Option[NonEmptyList[ErrorString]]] = {
    // The Novelty output destination is Quine Enterprise only. It lives in the shared (sealed)
    // `QuineDestinationSteps` ADT, so it's rejected here on non-Enterprise products rather than being
    // absent from the type.
    val enterpriseOnlyErrors: Option[NonEmptyList[ErrorString]] =
      if (productVersion == ProductVersion.Enterprise) None
      else
        NonEmptyList.fromList(
          workflow.destinations.toList.collect { case _: QuineDestinationSteps.Novelty =>
            "The Novelty output destination is only available in Quine Enterprise."
          }.distinct,
        )
    Future
      .sequence(workflow.destinations.toList.map(validateDestinationSteps))
      .map { destinationErrors =>
        val allErrors = destinationErrors.foldLeft(Option.empty[NonEmptyList[ErrorString]])(_ |+| _)
        allErrors |+| validateEnrichmentQuery(workflow) |+| enterpriseOnlyErrors
      }
  }

  /** Validate DLQ Kafka destinations for an ingest configuration.
    * Checks connectivity to bootstrap servers for any Kafka DLQ destinations.
    */
  private def validateDlqDestinations(
    ingestConfig: V2IngestConfiguration,
  )(implicit ec: ExecutionContext): Future[Option[NonEmptyList[ErrorString]]] = {
    val kafkaDestinations = ingestConfig.onRecordError.deadLetterQueueSettings.destinations.collect {
      case k: DeadLetterQueueOutput.Kafka => k
    }
    if (kafkaDestinations.isEmpty) {
      Future.successful(None)
    } else {
      Future
        .sequence(kafkaDestinations.map { k =>
          KafkaSettingsValidator
            .checkBootstrapConnectivity(k.bootstrapServers, KafkaConnectivityTimeout)
            .map(_.map(errors => errors.map(e => s"DLQ Kafka destination: $e")))
        })
        .map(_.foldLeft(Option.empty[NonEmptyList[ErrorString]])(_ |+| _))
    }
  }

  /** Validate Kafka ingest source connectivity.
    * Checks connectivity to bootstrap servers for Kafka ingest sources.
    */
  /** Errors that refuse creating an ingest with this source through this API, or `None` to accept it.
    * Runs only when an ingest is created, never when one is restored.
    */
  protected def validateIngestSource(
    ingestConfig: V2IngestConfiguration,
  )(implicit ec: ExecutionContext): Future[Option[NonEmptyList[ErrorString]]] =
    ingestConfig.source match {
      case k: KafkaIngest =>
        KafkaSettingsValidator
          .checkBootstrapConnectivity(k.bootstrapServers, KafkaConnectivityTimeout)
          .map(_.map(errors => errors.map(e => s"Kafka ingest source: $e")))
      case _: QuineIngest =>
        Future.successful(Some(NonEmptyList.one("The Quine ingest source is only available on Novelty.")))
      case _ => Future.successful(None)
    }

  private type ErrSq = BadRequest :+: NotFound :+: CNil
  private def asBadRequest(msg: String): ErrSq = Coproduct[ErrSq](BadRequest(msg))
  private def asBadRequest(br: BadRequest): ErrSq = Coproduct[ErrSq](br)
  private def asNotFound(msg: String): ErrSq = Coproduct[ErrSq](NotFound(msg))

  def addSQOutput(
    name: String,
    outputName: String,
    namespaceId: NamespaceId,
    workflow: ApiStanding.StandingQueryResultWorkflow,
  ): Future[Either[ErrSq, Unit]] =
    graph
      .requiredGraphIsReadyFuture {
        implicit val ec: ExecutionContext = graph.shardDispatcherEC
        validateWorkflow(workflow).flatMap {
          case Some(errors) =>
            Future.successful(Left(asBadRequest(BadRequest.ofErrorStrings(errors.toList))))

          case None =>
            app
              .addStandingQueryOutputV2(name, outputName, namespaceId, assignNoveltyOwnerIds(workflow))
              .map {
                case StandingQueryInterfaceV2.Result.Success =>
                  Right(())
                case StandingQueryInterfaceV2.Result.AlreadyExists(name) =>
                  Left(asBadRequest(s"There is already a Standing Query output named '$name'"))
                case StandingQueryInterfaceV2.Result.NotFound(queryName) =>
                  Left(asBadRequest(s"No Standing Query named '$queryName' can be found."))
              }
              .recover {
                case e: IllegalArgumentException =>
                  Left(asBadRequest(s"Cannot create output `$outputName`: ${e.getMessage}"))
                case cypherException: CypherException =>
                  Left(asBadRequest(BadRequest(cypherException.pretty, List(ErrorDetail.cypherError))))
                case e: AllNodeScanException =>
                  Left(asBadRequest(s"Cannot create output `$outputName`: ${e.getMessage}"))
              }
        }
      }
      .recoverWith { case _: NamespaceNotFoundException =>
        Future.successful(Left(asNotFound(s"Graph ${namespaceId.name} not found")))
      }(ExecutionContext.parasitic)

  def setSampleQueries(newSampleQueries: Vector[SampleQuery]): Future[Unit] =
    graph.requiredGraphIsReadyFuture(app.setSampleQueries(newSampleQueries.map(ApiToUiStyling.apply)))

  def setQuickQueries(newQuickQueries: Vector[UiNodeQuickQuery]): Future[Unit] =
    graph.requiredGraphIsReadyFuture(app.setQuickQueries(newQuickQueries.map(ApiToUiStyling.apply)))

  def setNodeAppearances(newNodeAppearances: Vector[UiNodeAppearance]): Future[Unit] =
    graph.requiredGraphIsReadyFuture(app.setNodeAppearances(newNodeAppearances.map(ApiToUiStyling.apply)))

  def getGraphFeeds(namespace: NamespaceId): Future[Vector[GraphFeed]] =
    graph.requiredGraphIsReadyFuture(app.getGraphFeeds(namespace))

  /** Every `$name` a projection query references. A projection reads its incoming standing-query
    * result through parameters (the wiretap envelope's `$data`, `$meta`, ...), so those must be
    * declared when we compile the query to check it — otherwise compilation fails on the
    * parameter reference and tells us nothing about write effects. (That gap is how a mutating
    * `CALL purgeNode(...)` reading `$data` slipped through an earlier version of this check, while
    * a parameter-less `CREATE` was correctly rejected.) Over-declaring is harmless, so we take
    * every `$`-reference in the text.
    */
  private val GraphFeedParamRef = """\$(\w+)""".r

  /** Validate a projection query at save time. `Right(())` for a compilable, read-only query;
    * `Left(reason)` when the query has write effects or fails to compile — in both cases we
    * refuse to save it (a graph projection only observes and draws, and there is no point
    * persisting a query that cannot run). Declaring the referenced parameters means a remaining
    * compile failure is a genuine syntax/semantic error the projection would hit at run time.
    */
  private def validateReadOnlyGraphFeed(feed: GraphFeed): Either[String, Unit] = {
    val declaredParams = GraphFeedParamRef.findAllMatchIn(feed.query).map(_.group(1)).toSeq.distinct
    scala.util.Try(analyze(feed.query, declaredParams)) match {
      case scala.util.Failure(e) =>
        val detail = Option(e.getMessage).filter(_.nonEmpty).getOrElse(e.toString)
        Left(s"""Projection "${feed.name}" has an invalid query: $detail""")
      case scala.util.Success(effects) if !effects.isReadOnly =>
        Left(
          s"""Projection "${feed.name}" would modify the graph. Graph projections are read-only — remove any """ +
          "write clauses (CREATE, MERGE, SET, DELETE, DETACH DELETE, REMOVE) from the query.",
        )
      case scala.util.Success(_) => Right(())
    }
  }

  /** Validate every projection query (read-only + compilable) and, only if all pass, replace all
    * graph feeds for the namespace. `Left` carries one message per invalid feed and nothing is
    * saved. Shared by the V2 API and the recipe interpreter so both enforce the same rules.
    */
  def replaceGraphFeeds(
    namespace: NamespaceId,
    feeds: Vector[GraphFeed],
  ): Future[Either[Seq[String], Unit]] = {
    val problems: Seq[String] = feeds.iterator.flatMap(f => validateReadOnlyGraphFeed(f).left.toOption).toSeq
    if (problems.nonEmpty) Future.successful(Left(problems))
    else
      graph
        .requiredGraphIsReadyFuture(app.setGraphFeeds(namespace, feeds))
        .map(Right(_))(ExecutionContext.parasitic)
  }

  def deleteSQOutput(
    name: String,
    outputName: String,
    namespaceId: NamespaceId,
  ): Future[Either[NotFound, ApiStanding.StandingQueryResultWorkflow]] =
    graph
      .requiredGraphIsReadyFuture {
        implicit val exc = ExecutionContext.parasitic
        app
          .removeStandingQueryOutputV2(name, outputName, namespaceId)
          .map(
            _.toRight(NotFound(s"Standing Query, $name, does not exist")),
          )
      }
      .recoverWith { case _: NamespaceNotFoundException =>
        Future.successful(Left(NotFound(s"Graph ${namespaceId.name} not found")))
      }(ExecutionContext.parasitic)

  private def validateOutputWorkflows(
    workflows: Seq[ApiStanding.StandingQueryResultWorkflow],
  )(implicit ec: ExecutionContext): Future[Option[NonEmptyList[ErrorString]]] =
    Future
      .sequence(workflows.map(validateWorkflow))
      .map(_.foldLeft(Option.empty[NonEmptyList[ErrorString]])(_ |+| _))

  def createSQ(
    name: String,
    namespaceId: NamespaceId,
    shouldCalculateResultHashCode: Boolean = false,
    sq: ApiStanding.StandingQuery.StandingQueryDefinition,
    propagateTo: ApiStanding.PropagateTo = ApiStanding.PropagateTo.ExcludeSleeping,
  ): Future[Either[ErrSq, ApiStanding.StandingQuery.RegisteredStandingQuery]] = {
    implicit val ctx: ExecutionContext = graph.nodeDispatcherEC
    graph
      .requiredGraphIsReadyFuture {
        for {
          validationErrors <- validateOutputWorkflows(sq.outputs)
          result <- validationErrors match {
            case Some(errors) =>
              Future.successful(Left(asBadRequest(BadRequest.ofErrorStrings(errors.toList))))
            case None =>
              app
                .addStandingQueryV2(name, namespaceId, sq.copy(outputs = sq.outputs.map(assignNoveltyOwnerIds)))
                .flatMap {
                  case StandingQueryInterfaceV2.Result.AlreadyExists(_) =>
                    Future.successful(Left(asBadRequest(s"There is already a Standing Query named '$name'")))
                  case StandingQueryInterfaceV2.Result.NotFound(_) =>
                    Future.successful(Left(asBadRequest(s"Graph not found: $namespaceId")))
                  case StandingQueryInterfaceV2.Result.Success =>
                    propagateTo match {
                      case ApiStanding.PropagateTo.None => ()
                      case ApiStanding.PropagateTo.ExcludeSleeping =>
                        propagateStandingQuery(includeSleeping = false, namespaceId, wakeUpParallelism = 4)
                      case ApiStanding.PropagateTo.IncludeSleeping(wakeupParallelism) =>
                        propagateStandingQuery(includeSleeping = true, namespaceId, wakeupParallelism)
                    }
                    app.getStandingQueryV2(name, namespaceId).map {
                      case Some(value) => Right(value)
                      case None => sys.error("Standing Query not found after adding, this should not happen.")
                    }
                }
                .recover {
                  case iqp: InvalidQueryPattern => Left(asBadRequest(iqp.message))
                  case cypherException: CypherException =>
                    Left(asBadRequest(BadRequest(cypherException.pretty, List(ErrorDetail.cypherError))))
                }
          }
        } yield result
      }
      .recoverWith { case _: NamespaceNotFoundException =>
        Future.successful(Left(asNotFound(s"Graph, $namespaceId, Not Found")))
      }
  }

  def deleteSQ(
    name: String,
    namespaceId: NamespaceId,
  ): Future[Either[NotFound, ApiStanding.StandingQuery.RegisteredStandingQuery]] =
    app
      .cancelStandingQueryV2(name, namespaceId)
      .map(
        _.toRight(NotFound(s"Standing Query, $name, does not exist")),
      )(ExecutionContext.parasitic)
      .recoverWith { case _: NamespaceNotFoundException =>
        Future.successful(Left(NotFound(s"Graph ${namespaceId.name} not found")))
      }(ExecutionContext.parasitic)

  def getSQ(
    name: String,
    namespaceId: NamespaceId,
  ): Future[Either[NotFound, ApiStanding.StandingQuery.RegisteredStandingQuery]] =
    app
      .getStandingQueryV2(name, namespaceId)
      .map(
        _.toRight(NotFound(s"Standing Query, $name, does not exist")),
      )(ExecutionContext.parasitic)
      .recoverWith { case _: NamespaceNotFoundException =>
        Future.successful(Left(NotFound(s"Graph ${namespaceId.name} not found")))
      }(ExecutionContext.parasitic)

  // --------------------- Ingest Endpoints ------------------------

  protected type ErrC = ServerError :+: BadRequest :+: CNil
  protected type Warnings = Set[String]

  def createIngestStream[Conf](
    ingestStreamName: String,
    ns: NamespaceId,
    ingestStreamConfig: Conf,
    memberIdx: Option[Int],
  )(implicit
    ec: ExecutionContext,
    configOf: ApiToIngest.OfApiMethod[V2IngestConfiguration, Conf],
  ): Future[Either[ErrC, (ApiIngest.IngestStreamInfoWithName, Warnings)]] = {
    val ingestConfig = configOf(ingestStreamConfig)
    // Behind a load balancer a request without an explicit position resolves to whichever
    // member served it; resolve once so the response reports where the ingest actually ran.
    val resolvedMemberIdx = memberIdx.orElse(defaultTargetMemberIdx)

    def asBadRequest(errors: Seq[String]): ErrC =
      Coproduct[ErrC](BadRequest.ofErrorStrings(errors.toList))
    def asServerError(msg: String): ErrC =
      Coproduct[ErrC](ServerError(msg))

    val result = for {
      _ <- EitherT(validateIngestSource(ingestConfig).map {
        case Some(errors) => Left(asBadRequest(errors.toList))
        case None => Right(())
      })
      _ <- EitherT(validateDlqDestinations(ingestConfig).map {
        case Some(errors) => Left(asBadRequest(errors.toList))
        case None => Right(())
      })
      warnings <- EitherT(
        app
          .addV2IngestStream(
            name = ingestStreamName,
            settings = ingestConfig,
            intoNamespace = ns,
            timeout = timeout,
            memberIdx = resolvedMemberIdx,
          )
          .map(_.leftMap(asBadRequest))
          .map(_.map(_ => QuineValueIngestQuery.getQueryWarnings(ingestConfig.query, ingestConfig.parameter))),
      )
      stream <- EitherT.fromOptionF(
        ingestStreamStatus(ingestStreamName, ns, resolvedMemberIdx),
        asServerError("Ingest was not found after creation"),
      )
    } yield (stream, warnings)

    result.value
  }

  def deleteIngestStream(
    ingestName: String,
    namespaceId: NamespaceId,
    memberIdx: Option[Int],
  ): Future[Option[ApiIngest.IngestStreamInfoWithName]] = {
    val resolvedMemberIdx = memberIdx.orElse(defaultTargetMemberIdx)
    app
      .removeV2IngestStream(ingestName, namespaceId, resolvedMemberIdx)
      .map { maybeIngest =>
        maybeIngest.map(IngestToApi.apply(_, resolvedMemberIdx))
      }(ExecutionContext.parasitic)
  }

  def pauseIngestStream(
    ingestName: String,
    namespaceId: NamespaceId,
    memberIdx: Option[Int],
  ): Future[Either[BadRequest, Option[ApiIngest.IngestStreamInfoWithName]]] = {
    val resolvedMemberIdx = memberIdx.orElse(defaultTargetMemberIdx)
    app
      .pauseV2IngestStream(ingestName, namespaceId, resolvedMemberIdx)
      .map {
        case None => Right(None)
        case Some(ingest) =>
          Right(Some(IngestToApi(ingest, resolvedMemberIdx)))
      }(ExecutionContext.parasitic)
      .recover(mkPauseOperationError("pause"))(ExecutionContext.parasitic)
  }

  def unpauseIngestStream(
    ingestName: String,
    namespaceId: NamespaceId,
    memberIdx: Option[Int],
  ): Future[Either[BadRequest, Option[ApiIngest.IngestStreamInfoWithName]]] = {
    val resolvedMemberIdx = memberIdx.orElse(defaultTargetMemberIdx)
    app
      .unpauseV2IngestStream(ingestName, namespaceId, resolvedMemberIdx)
      .map {
        case None => Right(None)
        case Some(ingest) =>
          Right(Some(IngestToApi(ingest, resolvedMemberIdx)))
      }(ExecutionContext.parasitic)
      .recover(mkPauseOperationError("resume"))(ExecutionContext.parasitic)
  }

  def ingestStreamStatus(
    ingestName: String,
    namespaceId: NamespaceId,
    memberIdx: Option[Int],
  ): Future[Option[ApiIngest.IngestStreamInfoWithName]] = {
    val resolvedMemberIdx = memberIdx.orElse(defaultTargetMemberIdx)
    app
      .getV2IngestStream(ingestName, namespaceId, resolvedMemberIdx)
      .map(maybeIngestInfo => maybeIngestInfo.map(IngestToApi.apply(_, resolvedMemberIdx)))(
        graph.nodeDispatcherEC,
      )
  }

  /** Where a producer connected to this node pushes its bytes for the reactive-stream ingest named
    * `ingestName`, or `None` if there is no such running ingest to push into (including when the
    * ingest by that name is of another type).
    *
    * The sink takes the raw bytes a reactive-stream output sends (length-prefixed frames, in
    * whatever chunks the connection delivers them) and does its own de-framing, so each
    * materialization must serve exactly one connection. Here the ingest has to be running on this
    * node; a clustered product overrides this to reach an ingest running elsewhere.
    */
  def reactiveStreamIngestSink(
    ingestName: String,
    namespaceId: NamespaceId,
  ): Future[Option[Sink[ByteString, NotUsed]]] =
    Future.successful(
      app
        .getIngestStreamFromState(ingestName, namespaceId)
        // A WebSocket file upload stashes its hub in the same place; it is not a producer's target.
        .filter(_.settings.config.left.exists(_.source.isInstanceOf[ReactiveStreamIngest]))
        .flatMap(_.optWsV2)
        .map(hub => hub.decodingFlow.to(hub.sink)),
    )

  def listIngestStreams(
    namespaceId: NamespaceId,
    memberIdx: Option[MemberIdx],
  ): Future[Either[NotFound, Seq[ApiIngest.IngestStreamInfoWithName]]] =
    if (!graph.getNamespaces.contains(namespaceId))
      Future.successful(Left(NotFound(s"Graph ${namespaceId.name} not found")))
    else
      app
        .getV2IngestStreams(namespaceId, memberIdx)
        .map(streams =>
          // Default order: by ingest name, then member position. Same-named ingests on different
          // members are independent today (there are no managed cluster ingests yet), but ordering
          // by name keeps them adjacent, matching how users tend to reason about them.
          // Deterministic behind a load balancer.
          Right(
            streams
              .sortBy { case (idx, name, _) => (name, idx.getOrElse(Int.MaxValue)) }
              .map { case (idx, name, ingest) => IngestToApi.apply(ingest.withName(name), idx) },
          ): Either[NotFound, Seq[ApiIngest.IngestStreamInfoWithName]],
        )(ExecutionContext.parasitic)

}
