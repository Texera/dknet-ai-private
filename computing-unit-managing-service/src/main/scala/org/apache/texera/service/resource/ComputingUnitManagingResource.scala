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

package org.apache.texera.service.resource

import io.dropwizard.auth.Auth
import io.fabric8.kubernetes.api.model.Quantity
import io.fabric8.kubernetes.client.KubernetesClientException
import jakarta.annotation.security.RolesAllowed
import jakarta.ws.rs._
import jakarta.ws.rs.core.{MediaType, Response}
import org.apache.commons.lang3.StringUtils
import org.apache.texera.auth.JwtAuth.jwtClaims
import org.apache.texera.auth.util.ComputingUnitAccess
import org.apache.texera.auth.{JwtAuth, SessionUser}
import org.apache.texera.common.config.KubernetesConfig.{
  cpuLimitOptions,
  gpuLimitOptions,
  maxNumOfRunningComputingUnitsPerUser,
  memoryLimitOptions
}
import org.apache.texera.common.config.{
  AuthConfig,
  ComputingUnitConfig,
  EnvironmentalVariable,
  KubernetesConfig,
  StorageConfig
}
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.SqlServer.withTransaction
import org.apache.texera.dao.jooq.generated.Tables.WORKFLOW_COMPUTING_UNIT
import org.apache.texera.dao.jooq.generated.enums.{
  ComputingUnitAccessScopeEnum,
  PrivilegeEnum,
  UserRoleEnum,
  WorkflowComputingUnitTypeEnum
}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  ComputingUnitUserAccessDao,
  UserDao,
  WorkflowComputingUnitDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.WorkflowComputingUnit
import org.apache.texera.service.resource.ComputingUnitManagingResource._
import org.apache.texera.service.util.{
  ComputingUnitHelpers,
  ComputingUnitManagingServiceException,
  InsufficientComputingUnitQuota,
  KubernetesClient
}
import org.jooq.{DSLContext, EnumType}
import play.api.libs.json._

import java.sql.Timestamp
import scala.annotation.unused
import scala.jdk.CollectionConverters.CollectionHasAsScala

object ComputingUnitManagingResource {
  private def context: DSLContext =
    SqlServer
      .getInstance()
      .createDSLContext()

  // JDK 17 module-opens the computing-unit JVM needs (Kryo serialization, Apache
  // Arrow off-heap memory, Pekko). The CU image's launcher reads JAVA_OPTS and
  // passes it straight to `java`, but the dist's conf/application.ini (which would
  // otherwise carry these) is stripped in computing-unit-master.dockerfile, so they
  // must be injected here. Without --add-opens=java.base/java.nio, the ArrowSource
  // result-read path throws InaccessibleObjectException and crashes the CU JVM.
  // Keep in sync with .jvmopts at the repo root.
  private val jdk17AddOpens: String = Seq(
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED"
  ).mkString(" ")

  private def icebergEnvironmentVariables: Map[String, Any] = {
    val base = Map[String, Any](
      EnvironmentalVariable.ENV_ICEBERG_CATALOG_TYPE -> StorageConfig.icebergCatalogType
    )
    StorageConfig.icebergCatalogType match {
      case "rest" =>
        base ++ Map(
          EnvironmentalVariable.ENV_ICEBERG_CATALOG_REST_URI -> StorageConfig.icebergRESTCatalogUri,
          EnvironmentalVariable.ENV_ICEBERG_CATALOG_REST_WAREHOUSE_NAME -> StorageConfig.icebergRESTCatalogWarehouseName
        )
      case "postgres" =>
        base ++ Map(
          EnvironmentalVariable.ENV_ICEBERG_CATALOG_POSTGRES_URI_WITHOUT_SCHEME -> StorageConfig.icebergPostgresCatalogUriWithoutScheme,
          EnvironmentalVariable.ENV_ICEBERG_CATALOG_POSTGRES_USERNAME -> StorageConfig.icebergPostgresCatalogUsername,
          EnvironmentalVariable.ENV_ICEBERG_CATALOG_POSTGRES_PASSWORD -> StorageConfig.icebergPostgresCatalogPassword
        )
      case _ => base
    }
  }

  // Required: the endpoints default to localhost:9092 (LakeFSFileDocument,
  // ResultExportService) and the secret to a published literal (auth.conf), none of which
  // suits a real deployment. Forwarded raw -- the endpoints are trimmed by their own readers,
  // and trimming the secret would leave the unit and this service verifying the token against
  // different keys, since AuthConfig does not trim.
  private val requiredComputingUnitEnvNames: Seq[String] = Seq(
    EnvironmentalVariable.ENV_FILE_SERVICE_GET_DATASET_PRESIGNED_URL_ENDPOINT,
    EnvironmentalVariable.ENV_FILE_SERVICE_UPLOAD_ONE_FILE_TO_DATASET_ENDPOINT
    // ENV_AUTH_JWT_SECRET is intentionally absent: this fork supplies it from AuthConfig.
  )

  // Overrides, forwarded only when set: application.conf defaults every one of these, so
  // their absence is not an error. The two cleanup settings decide how long a unit keeps a
  // run's results -- the web-server one is how soon after its last viewer leaves a workflow's
  // state and results are deleted -- and a unit only honours them if they reach it here. USER_SYS_ENABLED and
  // SCHEDULE_GENERATOR_ENABLE_COST_BASED_SCHEDULE_GENERATOR are absent from both lists --
  // their conf keys went away with #3831 and #3542, so nothing reads them.
  // TODO: use AmberConfig here; it is only accessible in workflow-executing-service
  private val optionalComputingUnitEnvNames: Seq[String] = Seq(
    EnvironmentalVariable.ENV_MAX_WORKFLOW_WEBSOCKET_REQUEST_PAYLOAD_SIZE_KB,
    EnvironmentalVariable.ENV_WEB_SERVER_WORKFLOW_STATE_CLEANUP_IN_SECONDS,
    EnvironmentalVariable.ENV_RESULT_CLEANUP_TTL_IN_SECONDS,
    // A unit decides for itself whether to queue a run, so the feature flag and the watchdog
    // have to reach the unit's own pod. Without the flag the unit reads it as off and runs
    // everything straight away, which on a public unit is the bug this feature exists to fix.
    EnvironmentalVariable.ENV_COMPUTING_UNIT_PUBLIC_ENABLED,
    EnvironmentalVariable.ENV_COMPUTING_UNIT_PUBLIC_MAX_RUN_SECONDS
  )

  /**
    * Returns the variables, or fails with a 503 listing every one that is unset or blank.
    *
    * A WebApplicationException so the message survives: dropwizard replaces a plain 500's
    * with generic text. 503 because the deployment is not ready, not the request wrong.
    */
  private[resource] def requiredComputingUnitEnv(
      lookup: String => Option[String]
  ): Map[String, String] = {
    // Blank counts as missing: the chart renders every value as "{{ .value }}", so an unset
    // one arrives as "" rather than absent.
    val looked =
      requiredComputingUnitEnvNames.map(name => name -> lookup(name).filter(_.trim.nonEmpty))
    val missing = looked.collect { case (name, None) => name }
    if (missing.nonEmpty) {
      throw new ServiceUnavailableException(
        "This deployment cannot create a computing unit. Unset or blank environment " +
          s"variable(s): ${missing.mkString(", ")}."
      )
    }
    looked.collect { case (name, Some(value)) => name -> value }.toMap
  }

  /**
    * The overrides that are set, trimmed. A blank one is dropped rather than forwarded, and
    * a padded one is trimmed, because HOCON reads " 1024" as a string and refuses it as an
    * int -- the unit then dies at startup naming nothing.
    */
  private[resource] def optionalComputingUnitEnv(
      lookup: String => Option[String]
  ): Map[String, String] =
    optionalComputingUnitEnvNames.flatMap { name =>
      lookup(name).map(_.trim).filter(_.nonEmpty).map(name -> _)
    }.toMap

  // Environment variables passed to the created computing unit(pod)
  private lazy val computingUnitEnvironmentVariables: Map[String, Any] =
    icebergEnvironmentVariables ++ Map(
      // Variables for saving the metadata of the results, i.e. URIs of results/stats
      EnvironmentalVariable.ENV_JDBC_URL -> StorageConfig.jdbcUrl,
      EnvironmentalVariable.ENV_JDBC_USERNAME -> StorageConfig.jdbcUsername,
      EnvironmentalVariable.ENV_JDBC_PASSWORD -> StorageConfig.jdbcPassword,
      // Variables for reading files & exporting results
      // LakeFS endpoint is passed to CU to make CU work in dev mode(using localhost & using default LakeFS credentials)
      // LakeFS credentials should NOT be passed to CU
      EnvironmentalVariable.ENV_LAKEFS_ENDPOINT -> StorageConfig.lakefsEndpoint,
      // S3 variables are passed to CU for R UDF large binary support
      EnvironmentalVariable.ENV_S3_ENDPOINT -> StorageConfig.s3Endpoint,
      EnvironmentalVariable.ENV_S3_REGION -> StorageConfig.s3Region,
      EnvironmentalVariable.ENV_S3_AUTH_USERNAME -> StorageConfig.s3Username,
      EnvironmentalVariable.ENV_S3_AUTH_PASSWORD -> StorageConfig.s3Password
    ) ++ requiredComputingUnitEnv(EnvironmentalVariable.get) ++
      optionalComputingUnitEnv(EnvironmentalVariable.get) ++
      // Fork: source the CU's JWT secret from AuthConfig (deployment config) rather than
      // re-reading the ENV_AUTH_JWT_SECRET environment variable, which this deployment
      // does not set on the manager. Appended last so it wins over any looked-up value.
      Map(EnvironmentalVariable.ENV_AUTH_JWT_SECRET -> AuthConfig.jwtSecretKey)

  case class WorkflowComputingUnitCreationParams(
      name: String,
      unitType: String,
      cpuLimit: String,
      memoryLimit: String,
      gpuLimit: String,
      jvmMemorySize: String,
      shmSize: String,
      uri: Option[String] = None,
      gpuModel: Option[String] = None,
      /** A curated image to start this unit from, instead of the deployment's own. */
      iid: Option[Int] = None
  )

  case class WorkflowComputingUnitResourceLimit(
      cpuLimit: String,
      memoryLimit: String,
      gpuLimit: String
  )

  case class WorkflowComputingUnitMetrics(
      cpuUsage: String,
      memoryUsage: String
  )

  case class DashboardWorkflowComputingUnit(
      computingUnit: WorkflowComputingUnit,
      status: String,
      metrics: WorkflowComputingUnitMetrics,
      isOwner: Boolean,
      accessPrivilege: EnumType,
      ownerAvatar: String,
      ownerName: String
  )

  case class ComputingUnitLimitOptionsResponse(
      cpuLimitOptions: List[String],
      memoryLimitOptions: List[String],
      gpuLimitOptions: List[String]
  )

  case class ComputingUnitTypesResponse(
      typeOptions: List[String]
  )
}

@Produces(Array(MediaType.APPLICATION_JSON))
@Path("/computing-unit")
class ComputingUnitManagingResource {

  private def getComputingUnitByCuid(ctx: DSLContext, cuid: Int): WorkflowComputingUnit = {
    val wcDao = new WorkflowComputingUnitDao(ctx.configuration())
    val unit = wcDao.fetchOneByCuid(cuid)

    if (unit == null) {
      throw new NotFoundException(s"Computing unit with cuid=$cuid does not exist.")
    }
    unit
  }

  private def userOwnComputingUnit(ctx: DSLContext, cuid: Integer, uid: Integer): Boolean = {
    getComputingUnitByCuid(ctx, cuid).getUid == uid
  }

  private def isPublicComputingUnit(ctx: DSLContext, cuid: Integer): Boolean =
    getComputingUnitByCuid(ctx, cuid).getAccessScope == ComputingUnitAccessScopeEnum.PUBLIC

  private def getSupportedComputingUnitTypes: List[String] = {
    val allTypes = WorkflowComputingUnitTypeEnum.values().map(_.getLiteral).toList
    allTypes.filter {
      case "local"      => ComputingUnitConfig.localComputingUnitEnabled
      case "kubernetes" => KubernetesConfig.kubernetesComputingUnitEnabled
      case _            => false // Any unknown types are disabled by default
    }
  }

  private def getComputingUnitResourceLimit(
      unit: WorkflowComputingUnit
  ): WorkflowComputingUnitResourceLimit = {
    unit.getType match {
      case WorkflowComputingUnitTypeEnum.local =>
        WorkflowComputingUnitResourceLimit("NaN", "NaN", "NaN")
      case WorkflowComputingUnitTypeEnum.kubernetes =>
        val podLimits: Map[String, String] = KubernetesClient.getPodLimits(unit.getCuid)

        // A unit may have been scheduled through a per-model GPU resource, so report
        // whichever GPU resource the pod actually carries rather than the flat key alone.
        val gpuValue = podLimits
          .collectFirst { case (key, value) if KubernetesConfig.isGpuResourceKey(key) => value }
          .getOrElse("0")

        WorkflowComputingUnitResourceLimit(
          podLimits("cpu"),
          podLimits("memory"),
          gpuValue
        )
    }
  }

  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/limits")
  def getComputingUnitLimitOptions(
      @Auth @unused user: SessionUser
  ): ComputingUnitLimitOptionsResponse = {
    ComputingUnitLimitOptionsResponse(cpuLimitOptions, memoryLimitOptions, gpuLimitOptions)
  }

  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/types")
  def getComputingUnitTypes(
      @Auth @unused user: SessionUser
  ): ComputingUnitTypesResponse = ComputingUnitTypesResponse(getSupportedComputingUnitTypes)

  /**
    * Returns GPU model labels for nodes that currently have enough free GPU capacity.
    *
    * The list is recomputed on every call by querying live K8s node state and running pod
    * GPU resource usage, so it reflects real-time availability. Only models that can be
    * satisfied right now are listed, so an empty array means no GPU is free.
    *
    * @param gpuCount number of GPUs the user intends to request (default 1)
    * @return JSON array of available GPU model strings, e.g. ["A40","H100","H200"]
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/available-gpu-models")
  def getAvailableGpuModels(
      @QueryParam("gpuCount") @DefaultValue("1") gpuCount: Int,
      @Auth @unused user: SessionUser
  ): List[String] = {
    if (!KubernetesConfig.kubernetesComputingUnitEnabled) return List("Any")
    try {
      KubernetesClient.getAvailableGpuModels(gpuCount)
    } catch {
      case _: Throwable => List("Any")
    }
  }

  /**
    * Create a new pod for the given user ID.
    *
    * @param param The parameters containing the user ID.
    * @return The created pod or an error response.
    */
  @POST
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/create")
  def createWorkflowComputingUnit(
      param: WorkflowComputingUnitCreationParams,
      @Auth user: SessionUser
  ): DashboardWorkflowComputingUnit =
    createComputingUnit(param, user, ComputingUnitAccessScopeEnum.PRIVATE)

  /**
    * Creates a unit at the given access scope. The scope is a parameter rather than a field on
    * [[ComputingUnitManagingResource.WorkflowComputingUnitCreationParams]] so that a REGULAR user
    * cannot ask for a public unit through /create: the only way to reach `public` is
    * AdminComputingUnitResource's ADMIN-only endpoint.
    */
  private[resource] def createComputingUnit(
      param: WorkflowComputingUnitCreationParams,
      user: SessionUser,
      accessScope: ComputingUnitAccessScopeEnum
  ): DashboardWorkflowComputingUnit = {
    if (param.name.trim.isEmpty) {
      throw new ForbiddenException("Computing unit name cannot be empty.")
    }

    // Validate the unit type
    val cuType: WorkflowComputingUnitTypeEnum =
      WorkflowComputingUnitTypeEnum.lookupLiteral(param.unitType)

    // Validate that the type itself is supported
    if (!getSupportedComputingUnitTypes.contains(param.unitType))
      throw new ForbiddenException(
        s"Unit type '${param.unitType}' is not allowed. Valid options: " +
          getSupportedComputingUnitTypes.mkString(", ")
      )

    // For Kubernetes computing units, validate resource limits
    cuType match {

      // Kubernetes-specific checks
      case WorkflowComputingUnitTypeEnum.kubernetes =>
        if (!cpuLimitOptions.contains(param.cpuLimit))
          throw new ForbiddenException(
            s"CPU quantity '${param.cpuLimit}' is not allowed. " +
              s"Valid options: ${cpuLimitOptions.mkString(", ")}"
          )
        if (!memoryLimitOptions.contains(param.memoryLimit))
          throw new ForbiddenException(
            s"Memory quantity '${param.memoryLimit}' is not allowed. " +
              s"Valid options: ${memoryLimitOptions.mkString(", ")}"
          )
        if (!gpuLimitOptions.contains(param.gpuLimit))
          throw new ForbiddenException(
            s"GPU quantity '${param.gpuLimit}' is not allowed. " +
              s"Valid options: ${gpuLimitOptions.mkString(", ")}"
          )

        // Check if the shared-memory size is the valid size representation
        val shmQuantity =
          try {
            Quantity.parse(param.shmSize)
          } catch {
            case _: IllegalArgumentException =>
              throw new ForbiddenException(
                s"Shared-memory size '${param.shmSize}' is not a valid Kubernetes quantity " +
                  s"(examples: 64Mi, 2Gi)."
              )
          }

        val memQuantity = Quantity.parse(param.memoryLimit)

        // ensure /dev/shm upper bound ≤ container memory limit
        if (shmQuantity.compareTo(memQuantity) > 0)
          throw new ForbiddenException(
            s"Shared-memory size (${param.shmSize}) cannot exceed the total memory limit " +
              s"(${param.memoryLimit})."
          )

        // JVM heap ≤ total memory
        val jvmGB = param.jvmMemorySize.replaceAll("[^0-9]", "").toInt
        val memGB =
          if (param.memoryLimit.endsWith("Gi")) param.memoryLimit.replaceAll("[^0-9]", "").toInt
          else if (param.memoryLimit.endsWith("Mi"))
            param.memoryLimit.replaceAll("[^0-9]", "").toInt / 1024
          else param.memoryLimit.replaceAll("[^0-9]", "").toInt

        if (jvmGB > memGB)
          throw new ForbiddenException(
            s"JVM memory size (${param.jvmMemorySize}) cannot exceed the " +
              s"total memory limit (${param.memoryLimit})."
          )

      // Local-specific checks
      case WorkflowComputingUnitTypeEnum.local =>
        if (param.uri.forall(_.trim.isEmpty))
          throw new ForbiddenException("URI is required for local computing units")

      // Anything else (shouldn't happen if you keep supported types in sync)
      case _ =>
        throw new ForbiddenException(s"Unsupported computing-unit type: ${param.unitType}")
    }

    // Resolved before anything is written. Starting from an image that is not ready would
    // leave a computing-unit row behind that can never run.
    val curatedImage: Option[String] = param.iid.map { iid =>
      CuratedImageResource
        .readyImageFor(iid)
        .getOrElse(
          throw new ForbiddenException(
            s"Image $iid is not available. It must exist and have passed its check."
          )
        )
    }

    withTransaction(context) { ctx =>
      val wcDao = new WorkflowComputingUnitDao(ctx.configuration())

      // A public unit is a deployment-wide resource an administrator provisions, not personal
      // capacity: it neither consumes the creator's quota nor counts towards it.
      val units = wcDao
        .fetchByUid(user.getUid)
        .asScala
        .filter(_.getTerminateTime == null) // Filter out terminated units
        .filter(_.getAccessScope != ComputingUnitAccessScopeEnum.PUBLIC)

      if (
        accessScope != ComputingUnitAccessScopeEnum.PUBLIC &&
        units.size >= maxNumOfRunningComputingUnitsPerUser && cuType == WorkflowComputingUnitTypeEnum.kubernetes
      ) {
        throw InsufficientComputingUnitQuota(maxNumOfRunningComputingUnitsPerUser)
      }

      val resourceJson: String = cuType match {
        // ── Kubernetes CU ───────────────────────────────────────
        case WorkflowComputingUnitTypeEnum.kubernetes =>
          Json.stringify(
            Json.obj(
              "cpuLimit" -> param.cpuLimit,
              "memoryLimit" -> param.memoryLimit,
              "gpuLimit" -> param.gpuLimit,
              // Kept with the unit because the pod records only the resource it requested,
              // and "which model is this running on?" should still have an answer.
              "gpuModel" -> param.gpuModel,
              "jvmMemorySize" -> param.jvmMemorySize,
              "shmSize" -> param.shmSize,
              // The name is stored with the id because a curated image can be removed
              // while a unit started from it is still up, and "what is this running?"
              // should still have an answer then.
              "iid" -> param.iid,
              "imageName" -> param.iid.flatMap(CuratedImageResource.nameOf),
              "curatedImage" -> curatedImage,
              "nodeAddresses" -> Json.arr() // filled in later
            )
          )

        // ── Local CU ─────────────────────────────────────────────
        case WorkflowComputingUnitTypeEnum.local =>
          Json.stringify(
            Json.obj(
              "cpuLimit" -> "NaN",
              "memoryLimit" -> "NaN",
              "gpuLimit" -> "NaN",
              "jvmMemorySize" -> "NaN",
              "shmSize" -> "NaN",
              // user-supplied URI goes straight in
              "nodeAddresses" -> Json.arr(param.uri.get)
            )
          )
        case _ => "{}"
      }

      val computingUnit = new WorkflowComputingUnit()

      // A private unit belongs to one user, so it carries that user's token and every run on it
      // reads files as them. A public unit belongs to nobody: baking the creating administrator's
      // token into the pod would make every user's run read datasets with the administrator's
      // access. It is left out entirely, and each run supplies its own identity instead
      // (RunIdentity / UserTokenProvider in the unit) -- absent rather than blank, so a unit that
      // somehow misses the per-run identity fails to read rather than silently reading as an admin.
      val userIdentityEnv: Map[String, Any] =
        if (accessScope == ComputingUnitAccessScopeEnum.PUBLIC) Map.empty
        else Map(EnvironmentalVariable.ENV_USER_JWT_TOKEN -> JwtAuth.jwtToken(jwtClaims(user.user)))

      // Fork: this deployment hands a private unit the LakeFS admin credentials so that a CU can
      // read files in dev mode. That must not reach a public unit for the same reason the creating
      // administrator's token must not: every user's run on it would read every dataset as the
      // administrator, which is precisely what the per-run identity above exists to prevent.
      def lakefsAdminEnv(scope: ComputingUnitAccessScopeEnum): Map[String, Any] =
        if (scope == ComputingUnitAccessScopeEnum.PUBLIC) Map.empty
        else
          Map(
            EnvironmentalVariable.ENV_LAKEFS_AUTH_USERNAME -> StorageConfig.lakefsUsername,
            EnvironmentalVariable.ENV_LAKEFS_AUTH_PASSWORD -> StorageConfig.lakefsPassword
          )
      computingUnit.setUid(user.getUid)
      computingUnit.setName(param.name)
      computingUnit.setCreationTime(new Timestamp(System.currentTimeMillis()))
      computingUnit.setType(WorkflowComputingUnitTypeEnum.lookupLiteral(param.unitType))
      computingUnit.setAccessScope(accessScope)
      computingUnit.setResource(resourceJson)

      // Set URI during initial insert for local only
      if (cuType == WorkflowComputingUnitTypeEnum.local) {
        computingUnit.setUri(param.uri.get)
      } else {
        computingUnit.setUri("") // placeholder for kubernetes
      }

      wcDao.insert(computingUnit)

      val userDao = new UserDao(ctx.configuration())
      val ownerUser = Option(userDao.fetchOneByUid(user.getUid))
      val ownerAvatar: String =
        ownerUser.flatMap(u => Option(u.getAvatar).filter(_.nonEmpty)).orNull
      val ownerUsername: String =
        ownerUser.flatMap(u => Option(u.getName).filter(_.nonEmpty)).orNull

      // Retrieve generated cuid
      val cuid = ctx.lastID().intValue()
      val insertedUnit = wcDao.fetchOneByCuid(cuid)

      if (cuType == WorkflowComputingUnitTypeEnum.kubernetes && insertedUnit != null) {
        // 1. Update the DB with the URI
        insertedUnit.setUri(KubernetesClient.generatePodURI(cuid))

        val updatedResource: JsObject =
          Json
            .parse(insertedUnit.getResource)
            .as[JsObject] ++
            Json.obj("nodeAddresses" -> Json.arr(insertedUnit.getUri))

        insertedUnit.setResource(Json.stringify(updatedResource))
        wcDao.update(insertedUnit)

        // 2. Launch the pod as CU
        try {
          KubernetesClient.createPod(
            cuid,
            user.getUid,
            param.cpuLimit,
            param.memoryLimit,
            param.gpuLimit,
            computingUnitEnvironmentVariables ++ userIdentityEnv ++ Map(
              EnvironmentalVariable.ENV_JAVA_OPTS -> s"-Xmx${param.jvmMemorySize} $jdk17AddOpens"
            ) ++ lakefsAdminEnv(accessScope),
            Some(param.shmSize),
            param.gpuModel,
            curatedImage
          )

        } catch {
          case e: KubernetesClientException =>
            throw ComputingUnitManagingServiceException.fromKubernetes(e)

          case t: Throwable =>
            throw t
        }
      }

      DashboardWorkflowComputingUnit(
        insertedUnit,
        ComputingUnitHelpers.getComputingUnitStatus(insertedUnit).toString,
        ComputingUnitHelpers.getComputingUnitMetrics(insertedUnit),
        isOwner = true,
        accessPrivilege = PrivilegeEnum.WRITE,
        ownerAvatar,
        ownerUsername
      )
    }
  }

  /**
    * List all computing units created by the current user.
    *
    * @return A list of computing units that are not terminated.
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("")
  def listComputingUnits(
      @Auth user: SessionUser
  ): List[DashboardWorkflowComputingUnit] = {
    withTransaction(context) { ctx =>
      val computingUnitDao = new WorkflowComputingUnitDao(ctx.configuration())
      val uid = user.getUid

      // Always fetch units owned by the user
      val ownedUnits = computingUnitDao.fetchByUid(uid).asScala.toList

      // Conditionally fetch shared units based on the config flag
      val (sharedUnits, sharedUnitInfo) =
        if (ComputingUnitConfig.sharingComputingUnitEnabled) {
          val computingUnitUserAccessDao = new ComputingUnitUserAccessDao(ctx.configuration())
          val info = computingUnitUserAccessDao
            .fetchByUid(uid)
            .asScala
            .map(access => access.getCuid -> access.getPrivilege)
            .toMap
          val sharedCuids = info.keys.toList.map(Integer.valueOf(_))

          val units = if (sharedCuids.isEmpty) {
            List()
          } else {
            computingUnitDao.fetchByCuid(sharedCuids: _*).asScala.toList
          }
          (units, info)
        } else {
          // If sharing is disabled, return empty collections
          (List.empty[WorkflowComputingUnit], Map.empty[Integer, PrivilegeEnum])
        }

      // Public units are offered to everybody, so they are listed for every caller without an
      // access row. Fetched in SQL rather than through the DAO: fetchByAccessScope would pull
      // terminated ones too, and this list is rendered on every poll.
      val publicUnits =
        if (ComputingUnitConfig.publicComputingUnitEnabled) {
          ctx
            .selectFrom(WORKFLOW_COMPUTING_UNIT)
            .where(
              WORKFLOW_COMPUTING_UNIT.ACCESS_SCOPE
                .eq(ComputingUnitAccessScopeEnum.PUBLIC)
                .and(WORKFLOW_COMPUTING_UNIT.TERMINATE_TIME.isNull)
            )
            .fetchInto(classOf[WorkflowComputingUnit])
            .asScala
            .toList
        } else {
          List.empty[WorkflowComputingUnit]
        }

      val userDao = new UserDao(ctx.configuration())

      // Pair each unit with the caller's privilege (owned default to WRITE), one row per cuid, so
      // a unit that is both owned and shared is reconciled/rendered exactly once. Public units
      // come last so that an administrator's own public unit keeps its owned entry.
      val unitsWithPrivilege =
        (ownedUnits.map(u => (u, PrivilegeEnum.WRITE)) ++
          sharedUnits.map(u => (u, sharedUnitInfo(u.getCuid))) ++
          publicUnits.map(u => (u, PrivilegeEnum.WRITE)))
          .distinctBy { case (unit, _) => unit.getCuid }
          .filter { case (unit, _) => unit.getTerminateTime == null }
      val privilegeByCuid = unitsWithPrivilege.map {
        case (unit, privilege) => unit.getCuid -> privilege
      }.toMap
      val candidateUnits = unitsWithPrivilege.map { case (unit, _) => unit }

      // Pod phases decide which Kubernetes units are still alive.
      val podPhases = ComputingUnitHelpers.podPhasesFor(candidateUnits)

      val liveUnits =
        ComputingUnitHelpers.reconcileVanishedKubernetesUnits(
          computingUnitDao,
          candidateUnits,
          podPhases
        )

      // Metrics only for survivors, so fetch after reconciliation.
      val podMetrics = ComputingUnitHelpers.podMetricsFor(liveUnits)

      val ownerInfoMap =
        ComputingUnitHelpers.resolveOwnerInfo(userDao, liveUnits.map(_.getUid).distinct)

      liveUnits.map { unit =>
        ComputingUnitHelpers.buildDashboardUnit(
          unit,
          isOwner = unit.getUid.equals(uid),
          accessPrivilege = privilegeByCuid(unit.getCuid),
          ownerInfo = ownerInfoMap,
          podPhases = podPhases,
          podMetrics = podMetrics
        )
      }
    }
  }

  /**
    * Return a fully populated [[org.apache.texera.service.resource.ComputingUnitManagingResource.DashboardWorkflowComputingUnit]] for the
    * specified `cuid`, identical to one row produced by /list.
    *
    * @param cuid the ID of the computing-unit to fetch
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{cuid}")
  def getComputingUnitInfo(
      @PathParam("cuid") cuid: Integer,
      @Auth user: SessionUser
  ): DashboardWorkflowComputingUnit = {

    val unit = getComputingUnitByCuid(context, cuid)
    val userDao = new UserDao(context.configuration())
    val ownerUser = Option(userDao.fetchOneByUid(unit.getUid))
    val ownerAvatar: String =
      ownerUser.flatMap(u => Option(u.getAvatar).filter(_.nonEmpty)).orNull
    val ownerUsername: String =
      ownerUser.flatMap(u => Option(u.getName).filter(_.nonEmpty)).orNull

    DashboardWorkflowComputingUnit(
      computingUnit = unit,
      status = ComputingUnitHelpers.getComputingUnitStatus(unit).toString,
      metrics = ComputingUnitHelpers.getComputingUnitMetrics(unit),
      isOwner = unit.getUid.equals(user.getUid),
      // Asked of ComputingUnitAccess rather than worked out again here. This endpoint is polled
      // every couple of seconds for the selected unit while /list refreshes on the same timer, so
      // any disagreement between the two shows up as a run button flickering between its states
      // and settling on whichever replied last. A second copy of the rules had already drifted:
      // it answered NONE for a public unit, which every user may in fact run on.
      accessPrivilege = ComputingUnitAccess.getComputingUnitAccess(cuid, user.getUid),
      ownerAvatar,
      ownerUsername
    )
  }

  /**
    * Terminate the computing unit's pod based on the pod URI.
    *
    * @return A response indicating success or failure.
    */
  @DELETE
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{cuid}/terminate")
  def terminateComputingUnit(
      @PathParam("cuid") cuid: Integer,
      @Auth user: SessionUser
  ): Response = {
    // ADMINs may terminate any unit; everyone else must own it. A public unit is never
    // "owned" in the sense that matters here -- every user holds WRITE on it -- so it takes
    // ADMIN even from the administrator who created it.
    val isPublic = isPublicComputingUnit(context, cuid)
    if (
      !user.isRoleOf(UserRoleEnum.ADMIN) &&
      (isPublic || !userOwnComputingUnit(context, cuid, user.getUid))
    ) {
      return Response
        .status(Response.Status.BAD_REQUEST)
        .entity(
          if (isPublic) "Only an administrator can terminate a public computing unit"
          else "User has no access to the computing unit"
        )
        .build()
    }

    // If successful, update the database
    withTransaction(context) { ctx =>
      val cuDao = new WorkflowComputingUnitDao(ctx.configuration())
      val unit = getComputingUnitByCuid(ctx, cuid)

      // if the computing unit is kubernetes pod, then kill the pod
      if (unit.getType == WorkflowComputingUnitTypeEnum.kubernetes) {
        KubernetesClient.deletePod(cuid)
      }

      unit.setTerminateTime(new Timestamp(System.currentTimeMillis()))
      cuDao.update(unit)
      // A recreated unit should start from a clean result cache.
      ComputingUnitHelpers.dropResultCacheOfComputingUnits(ctx, Seq(cuid.intValue()))
    }
    Response.ok().build()
  }

  /**
    * Rename a computing unit.
    *
    * @param cuid The computing unit ID.
    * @param name The new name for the computing unit.
    * @param user The authenticated user.
    * @return A response indicating success or failure.
    */
  @PUT
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{cuid}/rename/{name}")
  def renameComputingUnit(
      @PathParam("cuid") cuid: Integer,
      @PathParam("name") name: String,
      @Auth user: SessionUser
  ): Response = {
    // Verify ownership or write access. A public unit grants WRITE to everyone, which is
    // permission to *run* on it, not to rename it for every other user; that takes ADMIN.
    if (isPublicComputingUnit(context, cuid)) {
      if (!user.isRoleOf(UserRoleEnum.ADMIN)) {
        return Response
          .status(Response.Status.FORBIDDEN)
          .entity("Only an administrator can rename a public computing unit")
          .build()
      }
    } else if (
      !userOwnComputingUnit(context, cuid, user.getUid) &&
      !ComputingUnitAccessResource.hasWriteAccess(cuid, user.getUid)
    ) {
      return Response
        .status(Response.Status.FORBIDDEN)
        .entity("User does not have permission to rename this computing unit")
        .build()
    }

    // Validate name
    if (StringUtils.isBlank(name)) {
      return Response
        .status(Response.Status.BAD_REQUEST)
        .entity("Computing unit name cannot be empty or blank")
        .build()
    }

    withTransaction(context) { ctx =>
      val cuDao = new WorkflowComputingUnitDao(ctx.configuration())
      val unit = getComputingUnitByCuid(ctx, cuid)

      try {
        unit.setName(name)
        cuDao.update(unit)
      } catch {
        case e: Exception =>
          return Response
            .status(Response.Status.INTERNAL_SERVER_ERROR)
            .entity(e.getMessage)
            .build()
      }
    }

    Response.ok().build()
  }

  /**
    * Retrieves the CPU and memory metrics for a computing unit identified by its `cuid`.
    *
    * @param cuid The computing unit ID.
    * @return A `WorkflowComputingUnitMetrics` object with CPU and memory usage data.
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{cuid}/metrics")
  def getComputingUnitMetricsEndpoint(
      @PathParam("cuid") cuid: String,
      @Auth user: SessionUser
  ): WorkflowComputingUnitMetrics = {
    if (!userOwnComputingUnit(context, cuid.toInt, user.getUid)) {
      throw new BadRequestException("User has no access to the computing unit")
    }
    val computingUnit = getComputingUnitByCuid(context, cuid.toInt)
    ComputingUnitHelpers.getComputingUnitMetrics(computingUnit)
  }

  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{cuid}/limits")
  def getComputingUnitResourceLimit(
      @PathParam("cuid") cuid: String,
      @Auth user: SessionUser
  ): WorkflowComputingUnitResourceLimit = {
    if (!userOwnComputingUnit(context, cuid.toInt, user.getUid)) {
      throw new BadRequestException("User has no access to the computing unit")
    }
    val computingUnit = getComputingUnitByCuid(context, cuid.toInt)
    getComputingUnitResourceLimit(computingUnit)
  }
}
