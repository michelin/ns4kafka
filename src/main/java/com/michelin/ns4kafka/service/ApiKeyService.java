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
package com.michelin.ns4kafka.service;

import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidApiKeyScopeNotConfigured;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidFieldValidationOneOf;

import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.apikey.ApiKey;
import com.michelin.ns4kafka.model.apikey.ApiKeyCreation;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
import com.michelin.ns4kafka.util.RegexUtils;
import io.micronaut.core.util.StringUtils;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Service to manage Confluent API keys. */
@Singleton
public class ApiKeyService {
    private final ConfluentCloudClient confluentCloudClient;
    private final List<ManagedClusterProperties> managedClusterProperties;

    /**
     * Constructor.
     *
     * @param confluentCloudClient The Confluent Cloud client
     * @param managedClusterProperties The managed cluster properties
     */
    public ApiKeyService(
            ConfluentCloudClient confluentCloudClient, List<ManagedClusterProperties> managedClusterProperties) {
        this.confluentCloudClient = confluentCloudClient;
        this.managedClusterProperties = managedClusterProperties;
    }

    /**
     * Find all API keys of a given namespace.
     *
     * @param namespace The namespace
     * @return A list of API keys
     */
    public Flux<ApiKey> findAllForNamespace(Namespace namespace) {
        Set<String> managedResourceIds = managedClusterProperties.stream()
                .filter(properties ->
                        properties.getName().equals(namespace.getMetadata().getCluster()))
                .map(ManagedClusterProperties::getConfluentCloud)
                .filter(Objects::nonNull)
                .flatMap(confluentCloud ->
                        namespace.getSpec().getApiKeyScopes().stream().map(confluentCloud::getApiKeyResourceId))
                .filter(StringUtils::isNotEmpty)
                .collect(Collectors.toSet());

        return confluentCloudClient
                .listApiKeys(
                        namespace.getMetadata().getCluster(),
                        namespace.getSpec().getKafkaUser())
                // The id of a Flink region can be returned without its environment,
                // so also compare using environment + "." + resource id
                .filter(response -> response.spec().resource() != null
                        && (managedResourceIds.contains(
                                        response.spec().resource().id())
                                || managedResourceIds.contains(
                                        response.spec().resource().environment() + "."
                                                + response.spec().resource().id())))
                .map(response -> buildApiKey(namespace, response));
    }

    /**
     * Find all API keys of a given namespace, filtered by name parameter.
     *
     * @param namespace The namespace
     * @param name The name filter, matching the API key id
     * @return A list of API keys
     */
    public Flux<ApiKey> findByWildcardName(Namespace namespace, String name) {
        List<String> nameFilterPatterns = RegexUtils.convertWildcardStringsToRegex(List.of(name));
        return findAllForNamespace(namespace)
                .filter(apiKey ->
                        RegexUtils.isResourceCoveredByRegex(apiKey.getMetadata().getName(), nameFilterPatterns));
    }

    /**
     * Validate an API key creation request.
     *
     * @param namespace The namespace
     * @param apiKey The API key creation request
     * @return The validation errors
     */
    public List<String> validate(Namespace namespace, ApiKeyCreation apiKey) {
        List<String> validationErrors = new ArrayList<>();

        if (!namespace.getSpec().getApiKeyScopes().contains(apiKey.getScope())) {
            validationErrors.add(invalidFieldValidationOneOf(
                    "scope",
                    apiKey.getScope().toString(),
                    namespace.getSpec().getApiKeyScopes().stream()
                            .map(ApiKey.Scope::toString)
                            .collect(Collectors.joining(", "))));
        }

        if (findResourceId(namespace, apiKey.getScope()).isEmpty()) {
            validationErrors.add(
                    invalidApiKeyScopeNotConfigured(apiKey.getScope().toString()));
        }

        return validationErrors;
    }

    /**
     * Create an API key owned by the Kafka user of a given namespace.
     *
     * @param namespace The namespace
     * @param apiKey The API key creation request
     * @return The created API key, including its secret
     */
    public Mono<ApiKey> create(Namespace namespace, ApiKeyCreation apiKey) {
        return confluentCloudClient
                .createApiKey(
                        namespace.getMetadata().getCluster(),
                        namespace.getSpec().getKafkaUser(),
                        apiKey)
                .map(response -> buildApiKey(namespace, response));
    }

    /**
     * Delete an API key.
     *
     * @param apiKey The API key to delete
     * @return Completion of the deletion
     */
    public Mono<Void> delete(ApiKey apiKey) {
        return confluentCloudClient.deleteApiKey(
                apiKey.getMetadata().getCluster(), apiKey.getMetadata().getName());
    }

    /**
     * Find the id of the Confluent Cloud resource targeted by a scope on the cluster of a given namespace.
     *
     * @param namespace The namespace
     * @param scope The API key scope
     * @return The resource id, or empty if the scope is not configured for the cluster
     */
    public Optional<String> findResourceId(Namespace namespace, ApiKey.Scope scope) {
        return managedClusterProperties.stream()
                .filter(properties ->
                        properties.getName().equals(namespace.getMetadata().getCluster()))
                .map(ManagedClusterProperties::getConfluentCloud)
                .filter(Objects::nonNull)
                .map(confluentCloud -> confluentCloud.getApiKeyResourceId(scope))
                .filter(StringUtils::isNotEmpty)
                .findFirst();
    }

    /**
     * Build an API key resource from the given Confluent Cloud response.
     *
     * @param namespace The namespace
     * @param response The Confluent Cloud response
     * @return The API key
     */
    private ApiKey buildApiKey(Namespace namespace, ApiKeyResponse response) {
        return ApiKey.builder()
                .metadata(Resource.Metadata.builder()
                        .name(response.id())
                        .namespace(namespace.getMetadata().getName())
                        .cluster(namespace.getMetadata().getCluster())
                        .creationTimestamp(
                                response.metadata() != null
                                                && response.metadata().createdAt() != null
                                        ? Date.from(response.metadata().createdAt())
                                        : null)
                        .build())
                .spec(ApiKey.ApiKeySpec.builder()
                        .displayName(response.spec().displayName())
                        .description(response.spec().description())
                        .expiresAt(response.spec().expiresAt())
                        .owner(ApiKey.Reference.builder()
                                .id(response.spec().owner().id())
                                .kind(response.spec().owner().kind())
                                .build())
                        .resource(
                                response.spec().resource() != null
                                        ? ApiKey.Reference.builder()
                                                .id(response.spec().resource().id())
                                                .kind(response.spec().resource().kind())
                                                .build()
                                        : null)
                        .secret(response.spec().secret())
                        .build())
                .build();
    }
}
