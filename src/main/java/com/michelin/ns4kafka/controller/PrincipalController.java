/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.michelin.ns4kafka.controller;

import com.michelin.ns4kafka.model.UnmanagedPrincipal;
import com.michelin.ns4kafka.security.ResourceBasedSecurityRule;
import com.michelin.ns4kafka.service.PrincipalService;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.security.RolesAllowed;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/** Controller to manage principals. */
@Tag(name = "Principals", description = "Manage the principals.")
@Controller("/api/principals")
@ExecuteOn(TaskExecutors.IO)
@RolesAllowed(ResourceBasedSecurityRule.IS_ADMIN)
public class PrincipalController {
    private final PrincipalService principalService;

    /**
     * Constructor.
     *
     * @param principalService The principal service
     */
    public PrincipalController(PrincipalService principalService) {
        this.principalService = principalService;
    }

    /**
     * List the principals having access to the clusters without being managed by Ns4Kafka.
     *
     * @param cluster The cluster to report, or empty for all the managed clusters
     * @return The unmanaged principals by cluster
     * @throws ExecutionException Any execution exception during ACLs description
     * @throws InterruptedException Any interrupted exception during ACLs description
     * @throws TimeoutException Any timeout exception during ACLs description
     */
    @Get("/unmanaged")
    public List<UnmanagedPrincipal> listUnmanagedPrincipals(@QueryValue Optional<String> cluster)
            throws ExecutionException, InterruptedException, TimeoutException {
        return principalService.listUnmanagedPrincipals(cluster);
    }
}
