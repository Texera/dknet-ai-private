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

package org.apache.texera.service.util

import org.apache.texera.dao.jooq.generated.Tables.OPERATOR_PORT_CACHE
import org.apache.texera.dao.jooq.generated.tables.daos.{
  WorkflowDao,
  WorkflowExecutionsDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  Workflow,
  WorkflowExecutions,
  WorkflowVersion
}
import org.jooq.DSLContext

import java.sql.Timestamp

/**
  * Seeds operator_port_cache rows produced by executions that ran on given computing units, so
  * the termination tests can check which rows survive. The owner user and the computing units
  * must already exist.
  */
object ResultCacheFixture {

  /** Inserts a workflow owned by `uid` with one execution per (eid -> cuid), one cache row each. */
  def seed(ctx: DSLContext, wid: Int, uid: Int, executionsOnUnits: Map[Int, Int]): Unit = {
    val cfg = ctx.configuration()
    val now = new Timestamp(System.currentTimeMillis())

    val workflow = new Workflow
    workflow.setWid(wid)
    workflow.setName(s"cache-fixture-$wid")
    workflow.setContent("{}")
    workflow.setDescription("")
    workflow.setCreationTime(now)
    workflow.setLastModifiedTime(now)
    new WorkflowDao(cfg).insert(workflow)

    val version = new WorkflowVersion
    version.setWid(wid)
    version.setContent("{}")
    version.setCreationTime(now)
    new WorkflowVersionDao(cfg).insert(version)

    executionsOnUnits.foreach {
      case (eid, cuid) =>
        val execution = new WorkflowExecutions
        execution.setEid(eid)
        execution.setVid(version.getVid)
        execution.setUid(uid)
        execution.setCuid(cuid)
        execution.setStatus(0.toByte)
        execution.setStartingTime(now)
        execution.setBookmarked(false)
        execution.setName(s"cache-fixture-$eid")
        execution.setEnvironmentVersion("test-env")
        new WorkflowExecutionsDao(cfg).insert(execution)

        ctx
          .insertInto(OPERATOR_PORT_CACHE)
          .set(OPERATOR_PORT_CACHE.WORKFLOW_ID, Int.box(wid))
          .set(OPERATOR_PORT_CACHE.GLOBAL_PORT_ID, s"port-$eid")
          .set(OPERATOR_PORT_CACHE.SUBDAG_HASH, f"$eid%064d")
          .set(OPERATOR_PORT_CACHE.FINGERPRINT_JSON, "{}")
          .set(OPERATOR_PORT_CACHE.RESULT_URI, s"vfs:///wid/$wid/eid/$eid/result")
          .set(OPERATOR_PORT_CACHE.SOURCE_EXECUTION_ID, Long.box(eid.toLong))
          .execute()
    }
  }

  /** Source execution ids of the cache rows left in `wid`. */
  def cachedSourceExecutions(ctx: DSLContext, wid: Int): Set[Long] =
    ctx
      .select(OPERATOR_PORT_CACHE.SOURCE_EXECUTION_ID)
      .from(OPERATOR_PORT_CACHE)
      .where(OPERATOR_PORT_CACHE.WORKFLOW_ID.eq(wid))
      .fetch(OPERATOR_PORT_CACHE.SOURCE_EXECUTION_ID)
      .toArray
      .map(_.asInstanceOf[java.lang.Long].longValue())
      .toSet
}
