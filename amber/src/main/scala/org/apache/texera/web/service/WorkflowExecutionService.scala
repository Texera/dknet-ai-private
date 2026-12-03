/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.web.service

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.storage.FileResolver
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.engine.architecture.coordinator.{CoordinatorConfig, Workflow}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.EmptyRequest
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.engine.common.executionruntimestate.ExecutionMetadataStore
import org.apache.texera.amber.core.workflow.{CachedOutput, GlobalPortIdentity}
import org.apache.texera.amber.core.workflow.cache.FingerprintUtil
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.web.model.websocket.event.{
  CacheUsageUpdateEvent,
  CachedPortUsage,
  TexeraWebSocketEvent,
  WorkflowErrorEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.model.websocket.request.WorkflowExecuteRequest
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.storage.{ExecutionCacheUsageStore, ExecutionStateStore}
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.apache.texera.web.{ComputingUnitMaster, SubscriptionManager, WebsocketInput}
import org.apache.texera.common.compiler.{CompilationErrorHandling, WorkflowCompiler}

import java.net.URI
import scala.collection.mutable

object WorkflowExecutionService {
  def getLatestExecutionId(
      workflowId: WorkflowIdentity,
      computingUnitId: Int
  ): Option[ExecutionIdentity] = {
    WorkflowExecutionsResource
      .getLatestExecutionID(workflowId.id.toInt, computingUnitId)
      .map(eid => new ExecutionIdentity(eid.longValue()))
  }

  /**
    * Retrieve all execution IDs for a workflow and computing unit.
    *
    * @param workflowId workflow identity
    * @param computingUnitId computing unit id
    * @return execution IDs ordered by newest first
    */
  def getExecutionIds(
      workflowId: WorkflowIdentity,
      computingUnitId: Int
  ): Seq[ExecutionIdentity] = {
    WorkflowExecutionsResource
      .getExecutionIDs(workflowId.id.toInt, computingUnitId)
      .map(eid => new ExecutionIdentity(eid.longValue()))
  }
}

class WorkflowExecutionService(
    coordinatorConfig: CoordinatorConfig,
    val workflowContext: WorkflowContext,
    resultService: ExecutionResultService,
    cacheService: OperatorPortCacheService,
    request: WorkflowExecuteRequest,
    val executionStateStore: ExecutionStateStore,
    errorHandler: Throwable => Unit,
    uid: Integer,
    userEmailOpt: Option[String],
    sessionUri: URI
) extends SubscriptionManager
    with LazyLogging {

  // Wire error/state reporting first, before any other construction work, so a
  // fatalErrors update (recorded by errorHandler) always has an emitter.
  // Construction itself does no external work and cannot throw; the throwing
  // work lives in executeWorkflow(), whose failures reach the UI through this
  // same handler.
  addSubscription(
    executionStateStore.metadataStore.registerDiffHandler((oldState, newState) => {
      val outputEvents = new mutable.ArrayBuffer[TexeraWebSocketEvent]()

      if (newState.state != oldState.state || newState.isRecovering != oldState.isRecovering) {
        outputEvents.append(createStateEvent(newState))
      }

      if (newState.fatalErrors != oldState.fatalErrors) {
        outputEvents.append(WorkflowErrorEvent(newState.fatalErrors))
      }

      outputEvents
    })
  )
  addSubscription(
    executionStateStore.cacheUsageStore.registerDiffHandler((_, newState) => {
      Iterable(CacheUsageUpdateEvent(newState.cachedOutputs))
    })
  )
  addSubscription(
    executionStateStore.cacheEntryUpdateStore.registerDiffHandler((_, newState) => {
      newState.lastUpdate.toList
    })
  )

  workflowContext.workflowSettings = request.workflowSettings
  val wsInput = new WebsocketInput(errorHandler)

  private def createStateEvent(state: ExecutionMetadataStore): WorkflowStateEvent = {
    if (state.isRecovering && state.state != COMPLETED) {
      WorkflowStateEvent("Recovering")
    } else {
      WorkflowStateEvent(Utils.aggregatedStateToString(state.state))
    }
  }

  var workflow: Workflow = _

  // Runtime starts from here:
  logger.info("Initialing an AmberClient, runtime starting...")
  var client: AmberClient = _
  var executionReconfigurationService: ExecutionReconfigurationService = _
  var executionStatsService: ExecutionStatsService = _
  var executionRuntimeService: ExecutionRuntimeService = _
  var executionConsoleService: ExecutionConsoleService = _
  var executionCacheService: ExecutionCacheService = _

  /**
    * Lookup cached outputs for the physical plan and return them keyed by GlobalPortIdentity.
    *
    * This is used both for workflow settings (serialized key map) and for cache
    * metadata updates sent to the UI.
    */
  private def computeCachedOutputs(
      physicalPlan: org.apache.texera.amber.core.workflow.PhysicalPlan
  ): Map[GlobalPortIdentity, CachedOutput] = {
    cacheService.lookupCachedOutputs(workflowContext.workflowId, physicalPlan)
  }

  /**
    * Build cache usage metadata for the current execution from matched cached outputs.
    */
  private def buildCacheUsageEntries(
      physicalPlan: org.apache.texera.amber.core.workflow.PhysicalPlan,
      cachedOutputs: Map[GlobalPortIdentity, CachedOutput]
  ): List[CachedPortUsage] = {
    cachedOutputs.toList
      .map {
        case (gpid, cached) =>
          val fingerprint = FingerprintUtil.computeSubdagFingerprint(physicalPlan, gpid)
          CachedPortUsage(
            globalPortId = gpid.serializeAsString,
            logicalOpId = gpid.opId.logicalOpId.id,
            layerName = gpid.opId.layerName,
            portId = gpid.portId.id,
            internal = gpid.portId.internal,
            subdagHash = fingerprint.subdagHash,
            tupleCount = cached.tupleCount,
            sourceExecutionId = cached.sourceExecutionId.map(_.id)
          )
      }
      .sortBy(entry => (entry.logicalOpId, entry.layerName, entry.portId))
  }

  /**
    * Compiles the workflow, prepares cache metadata, initializes execution services, and starts execution.
    *
    * Returns Some(err) when setup fails synchronously (e.g. compilation) after the
    * failure has already been surfaced to the UI via errorHandler, so the caller can
    * mark its still-open setup span; None once the run has started, after which
    * runtime failures arrive asynchronously through errorHandler and belong to later
    * execution work rather than this setup.
    */
  def executeWorkflow(): Option[Throwable] = {
    try {
      val compilationResult = new WorkflowCompiler(workflowContext, FileResolver.forUser(uid))
        .compile(request.logicalPlan, CompilationErrorHandling.Strict)
      workflow = Workflow.fromCompilationResult(workflowContext, compilationResult)
      val cachedOutputsByPort = computeCachedOutputs(workflow.physicalPlan)
      val cachedOutputs = cachedOutputsByPort.map {
        case (gpid, cached) =>
          gpid.serializeAsString -> cached
      }
      workflowContext.workflowSettings =
        workflowContext.workflowSettings.copy(cachedOutputs = cachedOutputs)
      val cacheUsageEntries =
        buildCacheUsageEntries(workflow.physicalPlan, cachedOutputsByPort)
      executionStateStore.cacheUsageStore.updateState(_ =>
        ExecutionCacheUsageStore(cacheUsageEntries)
      )
    } catch {
      case err: Throwable =>
        // stop here: `workflow` is still null, so falling through would NPE
        // below and mask the reported compilation error
        errorHandler(err)
        return Some(err)
    }

    client = ComputingUnitMaster.createAmberRuntime(
      workflow.context,
      workflow.physicalPlan,
      coordinatorConfig,
      errorHandler
    )
    executionReconfigurationService =
      new ExecutionReconfigurationService(client, executionStateStore, workflow)
    executionStatsService = new ExecutionStatsService(client, executionStateStore, workflow.context)
    executionCacheService = new ExecutionCacheService(
      client,
      cacheService,
      workflow.context,
      workflow.physicalPlan,
      executionStateStore
    )
    executionRuntimeService = new ExecutionRuntimeService(
      client,
      executionStateStore,
      wsInput,
      executionReconfigurationService,
      coordinatorConfig.faultToleranceConfOpt,
      workflowContext.workflowId.id,
      request.emailNotificationEnabled,
      userEmailOpt,
      sessionUri
    )
    executionConsoleService =
      new ExecutionConsoleService(client, executionStateStore, wsInput, workflow.context)

    logger.info("Starting the workflow execution.")
    resultService.attachToExecution(
      workflow.context.executionId,
      executionStateStore,
      workflow.physicalPlan,
      client
    )
    executionStateStore.metadataStore.updateState(metadataStore =>
      updateWorkflowState(READY, metadataStore)
        .withFatalErrors(Seq.empty)
    )
    executionStateStore.statsStore.updateState(stats =>
      stats.withStartTimeStamp(System.currentTimeMillis())
    )
    client.coordinatorInterface
      .startWorkflow(EmptyRequest(), ())
      .onFailure(err => {
        errorHandler(err)
      })
      .onSuccess(resp =>
        executionStateStore.metadataStore.updateState(metadataStore =>
          if (metadataStore.state != FAILED && metadataStore.state != COMPLETED) {
            updateWorkflowState(resp.workflowState, metadataStore)
          } else {
            metadataStore
          }
        )
      )
    None
  }

  override def unsubscribeAll(): Unit = {
    super.unsubscribeAll()
    if (client != null) {
      // runtime created
      client.shutdown()
      executionRuntimeService.unsubscribeAll()
      executionConsoleService.unsubscribeAll()
      executionStatsService.unsubscribeAll()
      // Null-checked separately: `client != null` no longer implies this one exists. It is
      // assigned after the client, so a failure in between -- or a caller that built the
      // runtime services itself -- leaves it unset, and a teardown that throws here would
      // skip the reconfiguration service below and leak its subscriptions.
      if (executionCacheService != null) {
        executionCacheService.unsubscribeAll()
      }
      executionReconfigurationService.unsubscribeAll()
    }

  }

}
