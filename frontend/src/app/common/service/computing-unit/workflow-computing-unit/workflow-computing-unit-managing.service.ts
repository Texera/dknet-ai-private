/**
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

import { Injectable } from "@angular/core";
import { HttpClient } from "@angular/common/http";
import { Observable } from "rxjs";
import { AppSettings } from "../../../app-setting";
import {
  ClusterCapacity,
  DashboardWorkflowComputingUnit,
  WorkflowComputingUnit,
  WorkflowComputingUnitResourceLimit,
  WorkflowComputingUnitType,
} from "../../../type/workflow-computing-unit";
import { map } from "rxjs/operators";

export const COMPUTING_UNIT_BASE_URL = "computing-unit";
export const COMPUTING_UNIT_CREATE_URL = `${COMPUTING_UNIT_BASE_URL}/create`;
export const COMPUTING_UNIT_LIST_URL = `${COMPUTING_UNIT_BASE_URL}`;
export const COMPUTING_UNIT_TYPES_URL = `${COMPUTING_UNIT_BASE_URL}/types`;
// ADMIN-only. Separate from /create so a regular user has no route to a public unit at all.
export const COMPUTING_UNIT_CREATE_PUBLIC_URL = `${COMPUTING_UNIT_BASE_URL}/admin/public`;
export const COMPUTING_UNIT_ADMIN_LIST_URL = `${COMPUTING_UNIT_BASE_URL}/admin/list`;
export const COMPUTING_UNIT_ADMIN_CLUSTER_CAPACITY_URL = `${COMPUTING_UNIT_BASE_URL}/admin/cluster-capacity`;

@Injectable({
  providedIn: "root",
})
export class WorkflowComputingUnitManagingService {
  constructor(private http: HttpClient) {}

  /** Ensure the `resource` field is parsed into an object. */
  private parseDashboardUnit = (raw: DashboardWorkflowComputingUnit): DashboardWorkflowComputingUnit => {
    const cu = raw.computingUnit as WorkflowComputingUnit & {
      resource: string | WorkflowComputingUnitResourceLimit;
    };

    let resource: WorkflowComputingUnitResourceLimit | null = null;
    if (typeof cu.resource === "string") {
      try {
        resource = JSON.parse(cu.resource) as WorkflowComputingUnitResourceLimit | null;
      } catch {
        // Falls back to the placeholder below.
      }
    } else {
      resource = cu.resource;
    }
    // A `NULL` resource (only a hand-edited row has one) and the string `"null"` get the placeholder too,
    // since readers use its fields unguarded.
    cu.resource = resource ?? {
      cpuLimit: "NaN",
      memoryLimit: "NaN",
      gpuLimit: "NaN",
      jvmMemorySize: "NaN",
      shmSize: "NaN",
      nodeAddresses: [],
    };
    return { ...raw, computingUnit: cu };
  };

  /**
   * Create a new workflow computing unit (pod).
   * @param name The name for the computing unit.
   * @param cpuLimit The cpu resource limit for the computing unit.
   * @param memoryLimit The memory resource limit for the computing unit.
   * @param gpuLimit The gpu resource limit for the computing unit.
   * @param jvmMemorySize The JVM memory size (e.g. "1G", "2G")
   * @param unitType The type of computing unit (e.g. "local", "kubernetes")
   * @param shmSize The shared memory size
   * @param uri The URI of the local computing unit; for kubernetes-based computing units, this is not used in the backend.
   * @returns An Observable of the created WorkflowComputingUnit.
   */
  private createComputingUnit(
    name: string,
    cpuLimit: string,
    memoryLimit: string,
    gpuLimit: string,
    jvmMemorySize: string,
    shmSize: string,
    uri: string,
    unitType: "kubernetes" | "local",
    gpuModel?: string,
    iid?: number,
    isPublic = false
  ): Observable<DashboardWorkflowComputingUnit> {
    // iid is left out when no curated image was chosen, so the unit runs the deployment's
    // own image exactly as before.
    const body = { name, cpuLimit, memoryLimit, gpuLimit, jvmMemorySize, shmSize, uri, unitType, gpuModel, iid };
    // The scope is the endpoint, not a field in the body: the backend refuses to read a scope
    // from /create at all, so a forged body cannot produce a public unit.
    const url = isPublic ? COMPUTING_UNIT_CREATE_PUBLIC_URL : COMPUTING_UNIT_CREATE_URL;

    return this.http
      .post<DashboardWorkflowComputingUnit>(`${AppSettings.getApiEndpoint()}/${url}`, body)
      .pipe(map(raw => this.parseDashboardUnit(raw)));
  }

  /**
   * Create a new Kubernetes-based workflow computing unit.
   *
   * @param name The name for the computing unit.
   * @param cpuLimit The cpu resource limit for the computing unit.
   * @param memoryLimit The memory resource limit for the computing unit.
   * @param gpuLimit The gpu resource limit for the computing unit.
   * @param jvmMemorySize The JVM memory size (e.g. "1G", "2G")
   * @param shmSize The shared memory size
   * @param gpuModel Optional GPU model to pin the pod to a specific node label (e.g. "H200", "A40").
   *                 Pass "Any" or omit to let the scheduler decide.
   * @param iid Optional curated image to start the unit from; omit to use the deployment's own image.
   * @param isPublic Whether to create a public (shared, queued) unit. ADMIN-only on the backend.
   * @returns An Observable of the created WorkflowComputingUnit.
   */
  public createKubernetesBasedComputingUnit(
    name: string,
    cpuLimit: string,
    memoryLimit: string,
    gpuLimit: string,
    jvmMemorySize: string,
    shmSize: string,
    gpuModel?: string,
    iid?: number,
    isPublic = false
  ): Observable<DashboardWorkflowComputingUnit> {
    return this.createComputingUnit(
      name,
      cpuLimit,
      memoryLimit,
      gpuLimit,
      jvmMemorySize,
      shmSize,
      "",
      "kubernetes",
      gpuModel,
      iid,
      isPublic
    );
  }

  /**
   * Fetch GPU model options that currently have enough free capacity for the requested count.
   *
   * The list is computed from live K8s node state on every call, so it reflects
   * which GPU models are actually available right now.  "Any" is always the first
   * entry and means free scheduling (no node selector applied).
   *
   * @param gpuCount number of GPUs the user intends to request
   * @returns Observable of available GPU model strings, e.g. ["Any", "H200", "A40"]
   */
  public getAvailableGpuModels(gpuCount: number): Observable<string[]> {
    return this.http.get<string[]>(
      `${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_BASE_URL}/available-gpu-models`,
      { params: { gpuCount: gpuCount.toString() } }
    );
  }

  /**
   * Create a new local workflow computing unit.
   *
   * @param name The name of the computing unit.
   * @param uri The URI of the local computing unit.
   * @returns An Observable of the created WorkflowComputingUnit.
   */
  public createLocalComputingUnit(
    name: string,
    uri: string,
    isPublic = false
  ): Observable<DashboardWorkflowComputingUnit> {
    // gpuModel and iid are both undefined for a local unit; isPublic is the last argument.
    return this.createComputingUnit(
      name,
      "NaN",
      "NaN",
      "NaN",
      "NaN",
      "NaN",
      uri,
      "local",
      undefined,
      undefined,
      isPublic
    );
  }

  /**
   * Terminate a computing unit (pod) by its URI.
   * @returns An Observable of the server response.
   * @param cuid
   */
  public terminateComputingUnit(cuid: number): Observable<Response> {
    return this.http.delete<Response>(`${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_BASE_URL}/${cuid}/terminate`);
  }

  /**
   * Fetch the list of available CPU and memory limit options.
   * @returns An Observable containing both CPU and memory limit options.
   */
  public getComputingUnitLimitOptions(): Observable<{
    cpuLimitOptions: string[];
    memoryLimitOptions: string[];
    gpuLimitOptions: string[];
  }> {
    return this.http.get<{
      cpuLimitOptions: string[];
      memoryLimitOptions: string[];
      gpuLimitOptions: string[];
    }>(`${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_BASE_URL}/limits`);
  }

  /**
   * Fetch the list of supported computing unit types.
   * @returns An Observable containing the available computing unit types.
   */
  public getComputingUnitTypes(): Observable<{
    typeOptions: WorkflowComputingUnitType[];
  }> {
    return this.http.get<{
      typeOptions: WorkflowComputingUnitType[];
    }>(`${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_TYPES_URL}`);
  }

  /**
   * List all active computing units.
   * @returns An Observable of a list of DashboardWorkflowComputingUnit.
   */
  public listComputingUnits(): Observable<DashboardWorkflowComputingUnit[]> {
    return this.http
      .get<DashboardWorkflowComputingUnit[]>(`${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_LIST_URL}`)
      .pipe(map(arr => arr.map(unit => this.parseDashboardUnit(unit))));
  }

  /** Lists every active computing unit across all users. Admin only. */
  public listAllComputingUnits(): Observable<DashboardWorkflowComputingUnit[]> {
    return this.http
      .get<DashboardWorkflowComputingUnit[]>(`${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_ADMIN_LIST_URL}`)
      .pipe(map(arr => arr.map(unit => this.parseDashboardUnit(unit))));
  }

  /** The cluster's CPU, memory and GPU capacity. Admin only, and 404 when units do not run on Kubernetes. */
  public getClusterCapacity(): Observable<ClusterCapacity> {
    return this.http.get<ClusterCapacity>(
      `${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_ADMIN_CLUSTER_CAPACITY_URL}`
    );
  }

  public getComputingUnit(cuid: number): Observable<DashboardWorkflowComputingUnit> {
    return this.http
      .get<DashboardWorkflowComputingUnit>(`${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_BASE_URL}/${cuid}`)
      .pipe(map(raw => this.parseDashboardUnit(raw)));
  }

  /**
   * Rename a computing unit.
   * @param cuid The ID of the computing unit to rename.
   * @param name The new name for the computing unit.
   * @returns An Observable of the server response.
   */
  public renameComputingUnit(cuid: number, name: string): Observable<Response> {
    return this.http.put<Response>(
      `${AppSettings.getApiEndpoint()}/${COMPUTING_UNIT_BASE_URL}/${cuid}/rename/${encodeURIComponent(name)}`,
      {}
    );
  }
}
