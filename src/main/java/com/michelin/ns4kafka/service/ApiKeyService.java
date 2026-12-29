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

import com.michelin.ns4kafka.model.ApiKey;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
import com.michelin.ns4kafka.util.RegexUtils;
import jakarta.inject.Singleton;
import java.util.Date;
import java.util.List;
import reactor.core.publisher.Flux;

/** Service to manage Confluent API keys. */
@Singleton
public class ApiKeyService {
    private final ConfluentCloudClient confluentCloudClient;

    /**
     * Constructor.
     *
     * @param confluentCloudClient The Confluent Cloud client
     */
    public ApiKeyService(ConfluentCloudClient confluentCloudClient) {
        this.confluentCloudClient = confluentCloudClient;
    }

    /**
     * Find all API keys of a given namespace.
     *
     * @param namespace The namespace
     * @return A list of API keys
     */
    public Flux<ApiKey> findAllForNamespace(Namespace namespace) {
        return confluentCloudClient
                .listApiKeys(
                        namespace.getMetadata().getCluster(),
                        namespace.getSpec().getKafkaUser())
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
     * Build an API key resource from the given Confluent Cloud response.
     *
     * @param namespace The namespace
     * @param response The Confluent Cloud response
     * @return The API key
     */
    private ApiKey buildApiKey(Namespace namespace, ApiKeyResponse response) {
        ApiKeyResponse.Metadata metadata = response.metadata();
        ApiKeyResponse.Owner owner = response.spec().owner();
        ApiKeyResponse.Resource resource = response.spec().resource();

        return ApiKey.builder()
                .metadata(Resource.Metadata.builder()
                        .name(response.id())
                        .namespace(namespace.getMetadata().getName())
                        .cluster(namespace.getMetadata().getCluster())
                        .creationTimestamp(
                                metadata != null && metadata.createdAt() != null
                                        ? Date.from(metadata.createdAt())
                                        : null)
                        .build())
                .spec(ApiKey.ApiKeySpec.builder()
                        .displayName(response.spec().displayName())
                        .description(response.spec().description())
                        .owner(ApiKey.Reference.builder()
                                .id(owner.id())
                                .kind(owner.kind())
                                .build())
                        .resource(
                                resource != null
                                        ? ApiKey.Reference.builder()
                                                .id(resource.id())
                                                .kind(resource.kind())
                                                .build()
                                        : null)
                        .build())
                .build();
    }
}
