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
package com.michelin.ns4kafka.service.client.confluent;

import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyListResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.ConfluentCloudErrorResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBinding;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBindingListResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBindingRequest;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBindingResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicListResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicRequest;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicResponse;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import io.micronaut.core.type.Argument;
import io.micronaut.core.util.StringUtils;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.ReadTimeoutException;
import io.micronaut.retry.annotation.Retryable;
import jakarta.inject.Singleton;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Confluent Cloud client. */
@Slf4j
@Singleton
public class ConfluentCloudClient {
    private static final String CONFLUENT_CLOUD_API_URL = "https://api.confluent.cloud";
    private static final String TABLEFLOW_TOPICS_PATH = "tableflow/v1/tableflow-topics";
    private static final String PAGE_TOKEN_PARAM = "page_token=";
    private static final int PAGE_SIZE = 1000;
    private static final int TABLEFLOW_PAGE_SIZE = 100;

    private final HttpClient httpClient;
    private final List<ManagedClusterProperties> managedClusterProperties;

    /**
     * Constructor.
     *
     * @param httpClient The HTTP client
     * @param managedClusterProperties The managed cluster properties
     */
    public ConfluentCloudClient(
            @Client(id = "confluent-cloud") HttpClient httpClient,
            List<ManagedClusterProperties> managedClusterProperties) {
        this.httpClient = httpClient;
        this.managedClusterProperties = managedClusterProperties;
    }

    /**
     * List all Tableflow topics of a cluster.
     *
     * @param kafkaCluster The Kafka cluster
     * @return The Tableflow topics
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Flux<TableflowTopicResponse> listTableflowTopics(String kafkaCluster) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);
        return listTableflowTopicsPage(config, null)
                .expand(response -> {
                    String pageToken = response.metadata() != null
                            ? extractPageToken(response.metadata().next())
                            : null;
                    return pageToken != null ? listTableflowTopicsPage(config, pageToken) : Mono.empty();
                })
                .flatMapIterable(response -> response.data() != null ? response.data() : List.of());
    }

    /**
     * Create a Tableflow topic.
     *
     * @param kafkaCluster The Kafka cluster
     * @param tableflowTopic The Tableflow topic
     * @return The created Tableflow topic
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Mono<TableflowTopicResponse> createTableflowTopic(String kafkaCluster, TableflowTopic tableflowTopic) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);
        TableflowTopicRequest body = new TableflowTopicRequest(new TableflowTopicRequest.Spec(
                tableflowTopic.getMetadata().getName(),
                new TableflowTopicRequest.Storage(
                        tableflowTopic.getSpec().getStorage().getKind()),
                tableflowTopic.getSpec().getTableFormats(),
                new TableflowTopicRequest.Reference(config.getEnvironmentId()),
                new TableflowTopicRequest.Reference(config.getClusterId()),
                new TableflowTopicRequest.Config(
                        tableflowTopic.getSpec().getRetentionMs().toString(),
                        new TableflowTopicRequest.ErrorHandling(
                                tableflowTopic.getSpec().getErrorHandlingMode().name(),
                                tableflowTopic.getSpec().getErrorHandlingMode() == TableflowTopic.ErrorHandlingMode.LOG
                                        ? tableflowTopic.getSpec().getErrorTopic()
                                        : null))));

        HttpRequest<?> request = HttpRequest.POST(
                        URI.create(StringUtils.prependUri(CONFLUENT_CLOUD_API_URL, TABLEFLOW_TOPICS_PATH)), body)
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(
                request, Argument.of(TableflowTopicResponse.class), Argument.of(ConfluentCloudErrorResponse.class)));
    }

    /**
     * Update the mutable configuration of an existing Tableflow topic.
     *
     * @param kafkaCluster The Kafka cluster
     * @param tableflowTopic The Tableflow topic
     * @return The updated Tableflow topic
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Mono<TableflowTopicResponse> updateTableflowTopic(String kafkaCluster, TableflowTopic tableflowTopic) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);
        TableflowTopicRequest.Update body = new TableflowTopicRequest.Update(new TableflowTopicRequest.UpdateSpec(
                tableflowTopic.getSpec().getTableFormats(),
                new TableflowTopicRequest.Reference(config.getEnvironmentId()),
                new TableflowTopicRequest.Reference(config.getClusterId()),
                new TableflowTopicRequest.Config(
                        tableflowTopic.getSpec().getRetentionMs().toString(),
                        new TableflowTopicRequest.ErrorHandling(
                                tableflowTopic.getSpec().getErrorHandlingMode().name(),
                                tableflowTopic.getSpec().getErrorHandlingMode() == TableflowTopic.ErrorHandlingMode.LOG
                                        ? tableflowTopic.getSpec().getErrorTopic()
                                        : null))));

        HttpRequest<?> request = HttpRequest.PATCH(
                        URI.create(StringUtils.prependUri(
                                CONFLUENT_CLOUD_API_URL,
                                TABLEFLOW_TOPICS_PATH + "/"
                                        + tableflowTopic.getMetadata().getName())),
                        body)
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(
                request, Argument.of(TableflowTopicResponse.class), Argument.of(ConfluentCloudErrorResponse.class)));
    }

    /**
     * Disable Tableflow for a Kafka topic.
     *
     * @param kafkaCluster The Kafka cluster
     * @param name The Kafka topic name
     * @return Completion of the Confluent Cloud delete request
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Mono<Void> deleteTableflowTopic(String kafkaCluster, String name) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);

        HttpRequest<?> request = HttpRequest.DELETE(URI.create(StringUtils.prependUri(
                        CONFLUENT_CLOUD_API_URL,
                        TABLEFLOW_TOPICS_PATH + "/" + name + "?environment=" + config.getEnvironmentId()
                                + "&spec.kafka_cluster=" + config.getClusterId())))
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, Argument.VOID, Argument.of(ConfluentCloudErrorResponse.class)));
    }

    /**
     * List all the role bindings matching a crn pattern, following the pagination.
     *
     * @param kafkaCluster The Kafka cluster
     * @param crnPattern The crn pattern, partially matched
     * @return The role bindings list
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Flux<RoleBindingResponse> listRoleBindings(String kafkaCluster, String crnPattern) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);

        return listRoleBindingsPage(config, crnPattern, null)
                .expand(response -> {
                    String pageToken = response.metadata() != null
                            ? extractPageToken(response.metadata().next())
                            : null;
                    return pageToken != null ? listRoleBindingsPage(config, crnPattern, pageToken) : Mono.empty();
                })
                .flatMapIterable(response -> response.data() != null ? response.data() : List.of());
    }

    /**
     * List all API keys for a managed cluster, following pagination.
     *
     * @param kafkaCluster The Kafka cluster
     * @return The API keys list
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Flux<ApiKeyResponse> listApiKeys(String kafkaCluster) {
        return listApiKeys(kafkaCluster, null);
    }

    /**
     * List all API keys for a managed cluster, following pagination.
     *
     * @param kafkaCluster The Kafka cluster
     * @param ownerId Optional owner id filter (service account id)
     * @return The API keys list
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Flux<ApiKeyResponse> listApiKeys(String kafkaCluster, @Nullable String ownerId) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);

        return listApiKeysPageInternal(config, null, ownerId)
                .expand(response -> {
                    String pageToken = response.metadata() != null
                            ? extractPageToken(response.metadata().next())
                            : null;
                    return pageToken != null ? listApiKeysPageInternal(config, pageToken, ownerId) : Mono.empty();
                })
                .flatMapIterable(response -> response.data() != null ? response.data() : List.of());
    }

    /**
     * List one page of API keys for a managed cluster.
     *
     * @param kafkaCluster The Kafka cluster
     * @param pageToken The page token from previous response, or null for first page
     * @return The API keys page
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Mono<ApiKeyListResponse> listApiKeysPage(String kafkaCluster, @Nullable String pageToken) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);
        return listApiKeysPageInternal(config, pageToken, null);
    }

    /**
     * Create the Confluent role binding.
     *
     * @param kafkaCluster The Kafka cluster
     * @param roleBinding The role binding to create
     * @return The created role binding
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Mono<RoleBindingResponse> createRoleBinding(String kafkaCluster, RoleBinding roleBinding) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);
        RoleBindingRequest body = new RoleBindingRequest(roleBinding, config);

        HttpRequest<?> request = HttpRequest.POST(
                        URI.create(StringUtils.prependUri(CONFLUENT_CLOUD_API_URL, "/iam/v2/role-bindings")), body)
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, RoleBindingResponse.class));
    }

    /**
     * Delete the Confluent role binding.
     *
     * @param kafkaCluster The Kafka cluster
     * @param roleBindingId The role binding id to delete
     * @return The deleted role binding
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Mono<RoleBindingResponse> deleteRoleBinding(String kafkaCluster, String roleBindingId) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);

        HttpRequest<?> request = HttpRequest.DELETE(URI.create(
                        StringUtils.prependUri(CONFLUENT_CLOUD_API_URL, "/iam/v2/role-bindings/" + roleBindingId)))
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, RoleBindingResponse.class));
    }

    /**
     * List a page of Tableflow topics.
     *
     * @param config The Confluent Cloud properties
     * @param pageToken The page token, or null for the first page
     * @return The Tableflow topics page
     */
    private Mono<TableflowTopicListResponse> listTableflowTopicsPage(
            ManagedClusterProperties.ConfluentCloudProperties config, @Nullable String pageToken) {
        HttpRequest<?> request = HttpRequest.GET(URI.create(StringUtils.prependUri(
                        CONFLUENT_CLOUD_API_URL,
                        TABLEFLOW_TOPICS_PATH + "?environment=" + config.getEnvironmentId()
                                + "&spec.kafka_cluster=" + config.getClusterId()
                                + "&page_size=" + TABLEFLOW_PAGE_SIZE
                                + (pageToken != null ? "&page_token=" + pageToken : ""))))
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, TableflowTopicListResponse.class));
    }

    /**
     * List one page of role bindings matching a crn pattern.
     *
     * @param config The Confluent Cloud properties
     * @param crnPattern The crn pattern
     * @param pageToken The page token, or null for the first page
     * @return The role bindings page
     */
    private Mono<RoleBindingListResponse> listRoleBindingsPage(
            ManagedClusterProperties.ConfluentCloudProperties config, String crnPattern, @Nullable String pageToken) {
        HttpRequest<?> request = HttpRequest.GET(URI.create(StringUtils.prependUri(
                        CONFLUENT_CLOUD_API_URL,
                        "/iam/v2/role-bindings?crn_pattern=" + crnPattern
                                + (pageToken != null ? "&page_token=" + pageToken : "&page_size=" + PAGE_SIZE))))
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, RoleBindingListResponse.class));
    }

    /**
     * List one page of API keys.
     *
     * @param config The Confluent Cloud properties
     * @param pageToken The page token, or null for the first page
     * @return The API keys page
     */
    private Mono<ApiKeyListResponse> listApiKeysPageInternal(
            ManagedClusterProperties.ConfluentCloudProperties config,
            @Nullable String pageToken,
            @Nullable String ownerId) {
        String query = pageToken != null
                ? "?page_token=" + pageToken
                : ownerId != null && !ownerId.isBlank()
                        ? "?spec.owner=" + URLEncoder.encode(ownerId, StandardCharsets.UTF_8)
                        : "";

        HttpRequest<?> request = HttpRequest.GET(
                        URI.create(StringUtils.prependUri(CONFLUENT_CLOUD_API_URL, "/iam/v2/api-keys" + query)))
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, ApiKeyListResponse.class));
    }

    /**
     * Extract the page token from the link to the next page.
     *
     * @param next The link to the next page
     * @return The raw page token, or null if there is no next page
     */
    private static @Nullable String extractPageToken(@Nullable String next) {
        if (next == null || URI.create(next).getRawQuery() == null) {
            return null;
        }

        return Arrays.stream(URI.create(next).getRawQuery().split("&"))
                .filter(param -> param.startsWith(PAGE_TOKEN_PARAM))
                .map(param -> param.substring(PAGE_TOKEN_PARAM.length()))
                .filter(pageToken -> !pageToken.isEmpty())
                .findFirst()
                .orElse(null);
    }

    /**
     * Get the Confluent Cloud API config of the given Kafka cluster.
     *
     * @param kafkaCluster The Kafka cluster
     * @return The Confluent Cloud API configuration
     */
    private ManagedClusterProperties.ConfluentCloudProperties getConfluentCloud(String kafkaCluster) {
        Optional<ManagedClusterProperties> config = managedClusterProperties.stream()
                .filter(properties -> properties.getName().equals(kafkaCluster))
                .findFirst();

        if (config.isEmpty()) {
            throw new ResourceValidationException(
                    null, null, List.of("Kafka Cluster [" + kafkaCluster + "] not found"));
        }

        if (config.get().getConfluentCloud() == null) {
            throw new ResourceValidationException(
                    null, null, List.of("Kafka Cluster [" + kafkaCluster + "] has no Confluent Cloud Client"));
        }

        return config.get().getConfluentCloud();
    }
}
