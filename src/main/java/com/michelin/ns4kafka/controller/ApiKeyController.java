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

import com.michelin.ns4kafka.controller.generic.NamespacedResourceController;
import com.michelin.ns4kafka.model.AuditLog;
import com.michelin.ns4kafka.service.ApiKeyService;
import com.michelin.ns4kafka.service.NamespaceService;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.utils.SecurityService;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.List;
import reactor.core.publisher.Mono;

/** Controller to manage Confluent API keys. */
@Tag(name = "Confluent API Keys", description = "Manage the Confluent API keys.")
@Controller(value = "/api/namespaces/{namespace}/api-keys")
@ExecuteOn(TaskExecutors.IO)
public class ApiKeyController extends NamespacedResourceController {
    private final ApiKeyService apiKeyService;

    /**
     * Constructor.
     *
     * @param apiKeyService The Confluent API key service
     * @param namespaceService The namespace service
     * @param securityService The security service
     * @param applicationEventPublisher The application event publisher
     */
    protected ApiKeyController(
            ApiKeyService apiKeyService,
            NamespaceService namespaceService,
            SecurityService securityService,
            ApplicationEventPublisher<AuditLog> applicationEventPublisher) {
        super(namespaceService, securityService, applicationEventPublisher);
        this.apiKeyService = apiKeyService;
    }

    /**
     * List Confluent API keys by namespace, filtered by name parameter.
     *
     * @param namespace The namespace
     * @param name The name parameter, matched against the API key id
     * @return The list of Confluent API keys
     */
    @Get
    public Mono<List<ApiKeyResponse>> list(String namespace, @QueryValue(defaultValue = "*") String name) {
        return apiKeyService.findByWildcardName(getNamespace(namespace), name).collectList();
    }
}
