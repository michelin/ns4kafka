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

import static com.michelin.ns4kafka.util.enumation.Kind.API_KEY;
import static io.micronaut.core.util.StringUtils.EMPTY_STRING;

import com.michelin.ns4kafka.controller.generic.NamespacedResourceController;
import com.michelin.ns4kafka.model.AuditLog;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.apikey.ApiKey;
import com.michelin.ns4kafka.model.apikey.ApiKeyCreation;
import com.michelin.ns4kafka.service.ApiKeyService;
import com.michelin.ns4kafka.service.NamespaceService;
import com.michelin.ns4kafka.util.enumation.ApplyStatus;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.utils.SecurityService;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import java.util.List;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Controller to manage Confluent API keys. */
@Tag(name = "Confluent API Keys", description = "Manage the Confluent API keys.")
@Controller(value = "/api/namespaces/{namespace}/api-keys")
@ExecuteOn(TaskExecutors.IO)
public class ApiKeyController extends NamespacedResourceController {
    private static final String NOT_GENERATED_PLACEHOLDER = "not generated yet";

    private final ApiKeyService apiKeyService;

    /**
     * Constructor.
     *
     * @param apiKeyService The API key service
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
     * List API keys by namespace, filtered by name parameter.
     *
     * @param namespace The namespace
     * @param name The name parameter, matching the API key id
     * @return A list of API keys
     */
    @Get
    public Mono<List<ApiKey>> list(String namespace, @QueryValue(defaultValue = "*") String name) {
        return apiKeyService.findByWildcardName(getNamespace(namespace), name).collectList();
    }

    /**
     * Create an API key owned by the Kafka user of the namespace.
     *
     * @param namespace The namespace
     * @param apiKey The API key creation request
     * @param dryrun Is dry run mode or not?
     * @return The created API key
     */
    @Post
    public Mono<HttpResponse<ApiKey>> create(
            String namespace, @Valid @Body ApiKeyCreation apiKey, @QueryValue(defaultValue = "false") boolean dryrun) {
        Namespace ns = getNamespace(namespace);

        List<String> validationErrors = apiKeyService.validate(ns, apiKey);
        if (!validationErrors.isEmpty()) {
            return Mono.error(new ResourceValidationException(API_KEY, apiKey.getDisplayName(), validationErrors));
        }

        if (dryrun) {
            ApiKey dryRunApiKey = ApiKey.builder()
                    .metadata(Resource.Metadata.builder()
                            .name(NOT_GENERATED_PLACEHOLDER)
                            .namespace(ns.getMetadata().getName())
                            .cluster(ns.getMetadata().getCluster())
                            .build())
                    .spec(ApiKey.ApiKeySpec.builder()
                            .displayName(apiKey.getDisplayName())
                            .description(apiKey.getDescription())
                            .expiresAt(apiKey.getExpiresAt())
                            .owner(ApiKey.Reference.builder()
                                    .id(ns.getSpec().getKafkaUser())
                                    .build())
                            .resource(apiKeyService
                                    .findResourceId(ns, apiKey.getScope())
                                    .map(id -> ApiKey.Reference.builder().id(id).build())
                                    .orElse(null))
                            .secret(NOT_GENERATED_PLACEHOLDER)
                            .build())
                    .build();

            return Mono.just(formatHttpResponse(dryRunApiKey, ApplyStatus.CREATED));
        }

        return apiKeyService.create(ns, apiKey).map(createdApiKey -> {
            sendEventLog(
                    createdApiKey,
                    ApplyStatus.CREATED,
                    null,
                    createdApiKey.getSpec().toBuilder().secret(null).build(),
                    EMPTY_STRING);

            return formatHttpResponse(createdApiKey, ApplyStatus.CREATED);
        });
    }

    /**
     * Delete the API keys owned by the Kafka user of the namespace, filtered by name parameter.
     *
     * @param namespace The namespace
     * @param name The name parameter, matching the API key id
     * @param dryrun Is dry run mode or not?
     * @return The deleted API keys
     */
    @Delete
    public Mono<HttpResponse<List<ApiKey>>> delete(
            String namespace,
            @QueryValue @NotBlank(message = "The API key name parameter is required for deletion.") String name,
            @QueryValue(defaultValue = "false") boolean dryrun) {
        return apiKeyService
                .findByWildcardName(getNamespace(namespace), name)
                .collectList()
                .flatMap(apiKeys -> {
                    if (apiKeys.isEmpty()) {
                        return Mono.just(HttpResponse.notFound());
                    }

                    if (dryrun) {
                        return Mono.just(HttpResponse.ok(apiKeys));
                    }

                    return Flux.fromIterable(apiKeys)
                            .concatMap(apiKey -> apiKeyService
                                    .delete(apiKey)
                                    .doOnSuccess(_ -> sendEventLog(
                                            apiKey, ApplyStatus.DELETED, apiKey.getSpec(), null, EMPTY_STRING)))
                            .then(Mono.just(HttpResponse.ok(apiKeys)));
                });
    }
}
