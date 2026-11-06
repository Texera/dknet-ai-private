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

import org.apache.texera.amber.core.executor.OpExecInitInfo
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  GlobalPortIdentity,
  OutputPort,
  PhysicalOp,
  PhysicalPlan,
  PortIdentity
}
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.dao.{MockTexeraDB, SqlServer}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  UserDao,
  WorkflowDao,
  WorkflowExecutionsDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  User,
  Workflow,
  WorkflowExecutions,
  WorkflowVersion
}
import org.apache.texera.web.dao.{OperatorPortCacheDao, OperatorPortCacheRecord}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.sql.Timestamp

/**
  * Result caching for ports whose output carries LARGE_BINARY columns.
  *
  * A LARGE_BINARY value is only a pointer into objects/{executionId}/ in S3. Once an execution
  * reuses a cached output, its own outputs can carry pointers into the *earlier* execution's
  * prefix. The service must therefore (1) cache such ports at all, and (2) when an execution's
  * binaries are deleted, also drop large-binary cache rows of later executions in the same
  * workflow, which may point into the deleted prefix.
  *
  * Ids are suite-private (9300-range) so they do not collide with other MockTexeraDB suites.
  */
class OperatorPortCacheServiceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB {

  private val uid: Integer = 9300
  private val wid: Integer = 9300
  private val otherWid: Integer = 9301
  private val eidBefore = 9300L // ran before the deleted execution
  private val eidDeleted = 9301L
  private val eidAfter = 9302L // ran after it, may have reused its cached binaries
  private val eidOtherWorkflow = 9303L // later, but in a different workflow

  private lazy val dao = new OperatorPortCacheDao(SqlServer.getInstance())

  /** Large-binary-ness is decided from the result URI in this suite (no Iceberg needed). */
  private lazy val service =
    new OperatorPortCacheService(dao, resultHasLargeBinary = _.toString.contains("/lb-"))

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    val cfg = getDSLContext.configuration()

    val user = new User
    user.setUid(uid)
    user.setName("port-cache-test-user")
    user.setEmail(s"u$uid@example.com")
    new UserDao(cfg).insert(user)

    def insertWorkflow(w: Integer, eids: Seq[Long]): Unit = {
      val workflow = new Workflow
      workflow.setWid(w)
      workflow.setName(s"port-cache-test-$w")
      workflow.setContent("{}")
      workflow.setDescription("")
      workflow.setCreationTime(new Timestamp(System.currentTimeMillis()))
      workflow.setLastModifiedTime(new Timestamp(System.currentTimeMillis()))
      new WorkflowDao(cfg).insert(workflow)

      val version = new WorkflowVersion
      version.setWid(w)
      version.setContent("{}")
      version.setCreationTime(new Timestamp(System.currentTimeMillis()))
      new WorkflowVersionDao(cfg).insert(version)

      eids.foreach { eid =>
        val execution = new WorkflowExecutions
        execution.setEid(Int.box(eid.toInt))
        execution.setVid(version.getVid)
        execution.setUid(uid)
        execution.setStatus(0.toByte)
        execution.setStartingTime(new Timestamp(System.currentTimeMillis()))
        execution.setBookmarked(false)
        execution.setName(s"port-cache-test-$eid")
        execution.setEnvironmentVersion("test-env")
        new WorkflowExecutionsDao(cfg).insert(execution)
      }
    }

    insertWorkflow(wid, Seq(eidBefore, eidDeleted, eidAfter))
    insertWorkflow(otherWid, Seq(eidOtherWorkflow))
  }

  override protected def afterAll(): Unit =
    try closeConnectionPool()
    finally super.afterAll()

  private def row(w: Integer, port: String, eid: Long, largeBinary: Boolean) =
    OperatorPortCacheRecord(
      workflowId = w.longValue(),
      globalPortId = port,
      subdagHash = f"$eid%064d",
      fingerprintJson = "{}",
      resultUri = URI.create(
        s"vfs:///wid/$w/eid/$eid/${if (largeBinary) "lb-" else "plain-"}$port/result"
      ),
      tupleCount = Some(1L),
      sourceExecutionId = Some(eid)
    )

  private def portsOf(w: Integer): Set[String] =
    dao.listByWorkflow(w.longValue(), Int.MaxValue, 0).map(_.globalPortId).toSet

  "invalidateCacheBySourceExecutions" should
    "also drop later large-binary rows of the same workflow, and nothing else" in {
    dao.upsert(row(wid, "before-lb", eidBefore, largeBinary = true))
    dao.upsert(row(wid, "deleted-lb", eidDeleted, largeBinary = true))
    dao.upsert(row(wid, "after-lb", eidAfter, largeBinary = true))
    dao.upsert(row(wid, "after-plain", eidAfter, largeBinary = false))
    dao.upsert(row(otherWid, "other-lb", eidOtherWorkflow, largeBinary = true))

    val deleted = service.invalidateCacheBySourceExecutions(Seq(ExecutionIdentity(eidDeleted)))

    // deleted-lb: produced by the deleted execution.
    // after-lb:   later execution, large binary -> may point into objects/{eidDeleted}/.
    deleted shouldBe 2
    portsOf(wid) shouldBe Set("before-lb", "after-plain")
    portsOf(otherWid) shouldBe Set("other-lb")
  }

  "lookupCachedOutputs / upsertCachedOutput" should "cache a port whose output has LARGE_BINARY" in {
    val opId = PhysicalOpIdentity(OperatorIdentity("lb-source"), "main")
    val schema = Schema().add("object", AttributeType.LARGE_BINARY)
    val baseOp = PhysicalOp
      .sourcePhysicalOp(
        opId,
        WorkflowIdentity(wid.longValue()),
        ExecutionIdentity(eidAfter),
        OpExecInitInfo.Empty
      )
      .withOutputPorts(List(OutputPort(PortIdentity(0))))
    val op = baseOp.copy(outputPorts = baseOp.outputPorts.map {
      case (pid, (port, links, _)) => pid -> (port, links, Right(schema))
    })
    val plan = PhysicalPlan(Set(op), Set.empty)
    val port = GlobalPortIdentity(opId, PortIdentity(0))
    val resultUri = URI.create(s"vfs:///wid/$wid/eid/$eidAfter/lb-source/result")

    service.upsertCachedOutput(
      WorkflowIdentity(wid.longValue()),
      ExecutionIdentity(eidAfter),
      port,
      plan,
      resultUri,
      Some(3L)
    )

    val hits = service.lookupCachedOutputs(WorkflowIdentity(wid.longValue()), plan)
    hits.keySet shouldBe Set(port)
    hits(port).resultUri shouldBe resultUri
    portsOf(wid) should contain(port.serializeAsString)
  }
}
