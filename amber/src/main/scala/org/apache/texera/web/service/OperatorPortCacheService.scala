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

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.cache.FingerprintUtil
import org.apache.texera.amber.core.workflow.{CachedOutput, GlobalPortIdentity, PhysicalPlan}
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.OPERATOR_PORT_EXECUTIONS
import org.apache.texera.web.dao.{OperatorPortCacheDao, OperatorPortCacheRecord}
import org.apache.texera.amber.core.storage.DocumentFactory
import org.apache.texera.amber.core.tuple.AttributeType
import com.typesafe.scalalogging.LazyLogging

import java.net.URI
import scala.jdk.CollectionConverters._
import scala.util.Try

/**
  * Service for operator port result caching.
  * Provides high-level cache operations with business logic for workflow execution.
  *
  * Key responsibilities:
  * - Batch lookup of cached outputs at workflow submission time
  * - Cache entry creation when output ports complete
  * - Fingerprint computation and serialization
  * - Cache invalidation and lifecycle management
  * - Manual eviction by logical operator and compile-time mismatch cleanup
  *
  * @param dao OperatorPortCacheDao for database access
  */
class OperatorPortCacheService(
    dao: OperatorPortCacheDao,
    resultHasLargeBinary: URI => Boolean = OperatorPortCacheService.storedResultHasLargeBinary
) extends LazyLogging {
  private val context = SqlServer.getInstance().createDSLContext()

  /**
    * Result of cache invalidation by source executions.
    *
    * @param deletedRows number of rows removed from operator_port_cache
    * @param deletedResultUris cached result URIs deleted/cleared during invalidation
    */
  case class SourceExecutionInvalidationResult(
      deletedRows: Int,
      deletedResultUris: Set[URI]
  )

  /**
    * Lookup cached outputs for all materializable ports in the physical plan.
    * Called at workflow submission time by WorkflowExecutionService.
    *
    * For each output port in the plan:
    * 1. Compute fingerprint of upstream subDAG
    * 2. Query cache by (workflow_id, port_id, fingerprint_hash)
    * 3. Collect all cache hits
    *
    * @param workflowId Workflow ID to lookup cache for
    * @param physicalPlan Physical plan containing operators and ports
    * @return Map from GlobalPortIdentity to CachedOutput for all cache hits
    */
  def lookupCachedOutputs(
      workflowId: WorkflowIdentity,
      physicalPlan: PhysicalPlan
  ): Map[GlobalPortIdentity, CachedOutput] = {
    physicalPlan.operators
      .flatMap(op => op.outputPorts.keys.map(pid => GlobalPortIdentity(op.id, pid)))
      .flatMap { gpid =>
        val fingerprint = FingerprintUtil.computeSubdagFingerprint(physicalPlan, gpid)
        dao.get(workflowId.id, gpid.serializeAsString, fingerprint.subdagHash).map { record =>
          gpid -> CachedOutput(
            resultUri = record.resultUri,
            fingerprintJson = record.fingerprintJson,
            tupleCount = record.tupleCount,
            sourceExecutionId = record.sourceExecutionId.map(ExecutionIdentity(_))
          )
        }
      }
      .toMap
  }

  /**
    * Upsert cache entry when an output port completes.
    * Called by PortCompletedHandler at runtime when a materialized output is produced.
    *
    * Steps:
    * 1. Compute fingerprint of upstream subDAG
    * 2. Upsert to operator_port_cache table with fingerprint, URI, metadata
    *
    * @param workflowId Workflow ID
    * @param executionId Execution ID that produced this output
    * @param portId GlobalPortIdentity of the completed port
    * @param physicalPlan Physical plan (needed for fingerprint computation)
    * @param resultUri URI where the materialized output is stored
    * @param tupleCount Number of tuples in the output (optional, best-effort)
    */
  def upsertCachedOutput(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity,
      portId: GlobalPortIdentity,
      physicalPlan: PhysicalPlan,
      resultUri: URI,
      tupleCount: Option[Long]
  ): Unit = {
    val fingerprint = FingerprintUtil.computeSubdagFingerprint(physicalPlan, portId)

    dao.upsert(
      OperatorPortCacheRecord(
        workflowId = workflowId.id,
        globalPortId = portId.serializeAsString,
        subdagHash = fingerprint.subdagHash,
        fingerprintJson = fingerprint.fingerprintJson,
        resultUri = resultUri,
        tupleCount = tupleCount,
        sourceExecutionId = Some(executionId.id)
      )
    )
  }

  /**
    * Invalidate all cache entries for a workflow and remove associated result artifacts.
    * This is used for manual cache clearing, workflow deletion, and testing.
    *
    * Steps:
    * 1. Collect cached result URIs
    * 2. Remove operator_port_executions rows referencing those URIs
    * 3. Delete cache entries
    * 4. Clear stored result documents (best-effort)
    *
    * @param workflowId Workflow ID whose cache entries should be deleted
    */
  def invalidateWorkflowCache(workflowId: WorkflowIdentity): Unit = {
    val cacheEntries = dao.listByWorkflow(workflowId.id, Int.MaxValue, 0)
    deleteCacheEntriesByPorts(workflowId, cacheEntries)
  }

  /**
    * Invalidate cache entries produced by the specified executions.
    *
    * This removes cache metadata as well as cache-linked storage artifacts:
    * - operator_port_executions rows referencing cached URIs
    * - cached result documents
    *
    * @param executionIds Execution IDs whose produced cache entries should be deleted
    * @return Number of cache rows deleted
    */
  def invalidateCacheBySourceExecutions(executionIds: Seq[ExecutionIdentity]): Int = {
    invalidateCacheBySourceExecutionsWithArtifacts(executionIds).deletedRows
  }

  /**
    * Invalidate cache entries produced by the specified executions and return deleted URI artifacts.
    *
    * This helper is used by lifecycle cleanup to avoid re-clearing cached documents.
    *
    * @param executionIds Execution IDs whose produced cache entries should be deleted
    * @return deleted rows and deleted result URIs
    */
  def invalidateCacheBySourceExecutionsWithArtifacts(
      executionIds: Seq[ExecutionIdentity]
  ): SourceExecutionInvalidationResult = {
    val sourceExecutionIds = executionIds.map(_.id)
    // Resolved before anything is deleted: callers remove the execution rows afterwards.
    val dependentDeleted = invalidateLargeBinaryDependents(sourceExecutionIds)
    val cacheEntries = dao.listBySourceExecutionIds(sourceExecutionIds)
    if (cacheEntries.isEmpty) {
      return SourceExecutionInvalidationResult(dependentDeleted, Set.empty)
    }
    val resultUris = cacheEntries.map(_.resultUri).distinct
    deleteOperatorPortResultsByUris(resultUris)
    val deleted = dao.deleteBySourceExecutionIds(sourceExecutionIds)
    clearCachedResultDocuments(resultUris)
    SourceExecutionInvalidationResult(deleted + dependentDeleted, resultUris.toSet)
  }

  /**
    * Drop cache rows that may reference the large binaries of executions about to be deleted.
    *
    * A LARGE_BINARY value is only a pointer into objects/{executionId}/; the bytes are deleted
    * together with that execution. When a later execution reuses a cached large-binary output,
    * its own outputs can carry those pointers on (an operator that keeps its input columns
    * passes them through), so its cache rows would dangle once the earlier execution is gone.
    * Only a later execution can have reused the earlier one's cache, and execution ids are
    * increasing, so the rows at risk are the large-binary rows of the same workflow produced by
    * an execution with a larger id. Those are dropped; their result documents stay, because
    * they still belong to executions that are not being deleted.
    *
    * @param deletedExecutionIds executions whose large binaries are about to be deleted
    * @return number of cache rows dropped
    */
  private def invalidateLargeBinaryDependents(deletedExecutionIds: Seq[Long]): Int = {
    val deletedSet = deletedExecutionIds.toSet
    dao
      .workflowIdsOfExecutions(deletedExecutionIds)
      .groupBy(_._2)
      .map {
        case (workflowId, executionsOfWorkflow) =>
          val earliestDeleted = executionsOfWorkflow.keys.min
          val atRisk = dao
            .listByWorkflow(workflowId, Int.MaxValue, 0)
            .filter { entry =>
              // A row without a source execution cannot be ordered, so it is treated as later.
              val laterExecution = entry.sourceExecutionId
                .forall(eid => eid > earliestDeleted && !deletedSet.contains(eid))
              laterExecution && resultHasLargeBinary(entry.resultUri)
            }
          if (atRisk.isEmpty) 0
          else {
            logger.info(
              s"Dropping ${atRisk.size} large-binary cache row(s) of workflow $workflowId that " +
                s"may reference binaries of deleted execution(s) ${executionsOfWorkflow.keys.toSeq.sorted
                  .mkString(", ")}"
            )
            dao.deleteByGlobalPortAndHashes(
              workflowId,
              atRisk.map(entry => (entry.globalPortId, entry.subdagHash))
            )
          }
      }
      .sum
  }

  /**
    * Invalidate cache entries for outputs owned by the provided logical operators.
    * This is used by editor actions that evict cache for selected operators.
    *
    * @param workflowId Workflow ID whose cache entries should be deleted
    * @param logicalOpIds Logical operator IDs whose output caches should be removed
    * @return Number of cache entries invalidated
    */
  def invalidateCacheForLogicalOperators(
      workflowId: WorkflowIdentity,
      logicalOpIds: Seq[String]
  ): Int = {
    val normalizedIds = logicalOpIds.map(_.trim).filter(_.nonEmpty).toSet
    if (normalizedIds.isEmpty) {
      return 0
    }
    val cacheEntries = dao.listByWorkflow(workflowId.id, Int.MaxValue, 0)
    val entriesToDelete = cacheEntries.filter { entry =>
      val logicalOpIdOpt =
        Try(GlobalPortIdentitySerde.deserializeFromString(entry.globalPortId)).toOption
          .map(_.opId.logicalOpId.id)
      logicalOpIdOpt.exists(normalizedIds.contains)
    }
    deleteCacheEntriesByPorts(workflowId, entriesToDelete)
    entriesToDelete.size
  }

  /**
    * Invalidate cache entries whose fingerprints no longer match the current plan.
    * This supports compile-time invalidation after workflow edits.
    *
    * @param workflowId Workflow ID whose cache entries should be checked
    * @param physicalPlan Latest compiled physical plan
    * @return Number of cache entries invalidated
    */
  def invalidateMismatchedCacheEntries(
      workflowId: WorkflowIdentity,
      physicalPlan: PhysicalPlan
  ): Int = {
    val cacheEntries = dao.listByWorkflow(workflowId.id, Int.MaxValue, 0)
    val entriesToDelete = cacheEntries.filter { entry =>
      val fingerprintHashOpt = Try {
        val portId = GlobalPortIdentitySerde.deserializeFromString(entry.globalPortId)
        FingerprintUtil.computeSubdagFingerprint(physicalPlan, portId).subdagHash
      }.toOption
      fingerprintHashOpt.forall(_ != entry.subdagHash)
    }
    deleteCacheEntriesByKeys(workflowId, entriesToDelete)
    entriesToDelete.size
  }

  /**
    * Deletes operator_port_executions rows that reference the provided result URIs.
    */
  private def deleteOperatorPortResultsByUris(resultUris: Seq[URI]): Unit = {
    if (resultUris.isEmpty) {
      return
    }
    val uriStrings = resultUris.map(_.toString).distinct.asJava
    context
      .deleteFrom(OPERATOR_PORT_EXECUTIONS)
      .where(OPERATOR_PORT_EXECUTIONS.RESULT_URI.in(uriStrings))
      .execute()
  }

  /**
    * Best-effort deletion of stored result documents referenced by cache entries.
    */
  private def clearCachedResultDocuments(resultUris: Seq[URI]): Unit = {
    resultUris.foreach { uri =>
      try {
        DocumentFactory.openDocument(uri)._1.clear()
      } catch {
        case _: Throwable =>
        // Document already deleted or unavailable - safe to ignore.
      }
    }
  }

  /**
    * Deletes cache entries by port ID, and removes associated result artifacts.
    */
  private def deleteCacheEntriesByPorts(
      workflowId: WorkflowIdentity,
      entries: Seq[OperatorPortCacheRecord]
  ): Unit = {
    if (entries.isEmpty) {
      return
    }
    val resultUris = entries.map(_.resultUri).distinct
    deleteOperatorPortResultsByUris(resultUris)
    dao.deleteByGlobalPortIds(workflowId.id, entries.map(_.globalPortId).distinct)
    clearCachedResultDocuments(resultUris)
  }

  /**
    * Deletes cache entries by (port ID, subDAG hash) pair, and removes associated result artifacts.
    */
  private def deleteCacheEntriesByKeys(
      workflowId: WorkflowIdentity,
      entries: Seq[OperatorPortCacheRecord]
  ): Unit = {
    if (entries.isEmpty) {
      return
    }
    val resultUris = entries.map(_.resultUri).distinct
    deleteOperatorPortResultsByUris(resultUris)
    dao.deleteByGlobalPortAndHashes(
      workflowId.id,
      entries.map(entry => (entry.globalPortId, entry.subdagHash))
    )
    clearCachedResultDocuments(resultUris)
  }

  /**
    * Future: Cost-aware eviction when storage quota is exceeded.
    * Phase 3: Lifecycle management research.
    *
    * Proposed approach:
    * - Calculate recompute_cost / storage_cost ratio for each cache entry
    * - Evict entries with lowest ratio first
    * - Use runtime_statistics table for cost estimation
    *
    * @param quotaBytes Storage quota in bytes
    */
  def evictLowValueEntries(quotaBytes: Long): Unit = {
    throw new UnsupportedOperationException(
      "Cost-aware eviction not yet implemented (Phase 3: Lifecycle management)"
    )
  }
}

object OperatorPortCacheService {

  /**
    * True if the stored result at `resultUri` has a LARGE_BINARY column. When the schema cannot
    * be read, this answers true: treating an unknown entry as large-binary only costs a
    * recomputation, while the opposite could leave a dangling reference in the cache.
    */
  def storedResultHasLargeBinary(resultUri: URI): Boolean =
    Try(DocumentFactory.openDocument(resultUri)._2).toOption.flatten match {
      case Some(schema) => schema.getAttributes.exists(_.getType == AttributeType.LARGE_BINARY)
      case None         => true
    }
}
