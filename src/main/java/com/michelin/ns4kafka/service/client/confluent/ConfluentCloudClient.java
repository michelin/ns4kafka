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

import static com.michelin.ns4kafka.util.enumation.Kind.KAFKA_USER_API_KEY;

import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.model.apikey.ApiKeyCreation;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyListResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyMetadata;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyRequest;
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
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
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
    private static final String PAGE_SIZE_PARAM = "page_size=";
    private static final String PAGE_TOKEN_PARAM = "page_token=";
    private static final String KAFKA_CLUSTER_ID_PREFIX = "lkc";
    private static final int PAGE_SIZE = 100;
    private static final int ROLE_BINDINGS_PAGE_SIZE = 1000;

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
        return listTableflowTopics(config, null)
                .expand(response -> {
                    String pageToken = response.metadata() != null
                            ? extractPageToken(response.metadata().next())
                            : null;
                    return pageToken != null ? listTableflowTopics(config, pageToken) : Mono.empty();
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

        return listRoleBindings(config, crnPattern, null)
                .expand(response -> {
                    String pageToken = response.metadata() != null
                            ? extractPageToken(response.metadata().next())
                            : null;
                    return pageToken != null ? listRoleBindings(config, crnPattern, pageToken) : Mono.empty();
                })
                .flatMapIterable(response -> response.data() != null ? response.data() : List.of());
    }

    /**
     * List all the API keys of an owner, except those of other Kafka clusters, following the pagination.
     *
     * @param kafkaCluster The Kafka cluster
     * @param ownerId The owner id
     * @return The API keys list
     */
    @Retryable(
            delay = "${ns4kafka.retry.delay}",
            attempts = "${ns4kafka.retry.attempt}",
            multiplier = "${ns4kafka.retry.multiplier}",
            includes = ReadTimeoutException.class)
    public Flux<ApiKeyResponse> listApiKeys(String kafkaCluster, String ownerId) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);

        return listApiKeys(config, ownerId, null)
                .expand(response -> {
                    String pageToken = response.metadata() != null
                            ? extractPageToken(response.metadata().next())
                            : null;
                    return pageToken != null ? listApiKeys(config, ownerId, pageToken) : Mono.empty();
                })
                .flatMapIterable(response -> response.data() != null ? response.data() : List.of())
                .filter(apiKey -> apiKey.spec() == null
                        || apiKey.spec().resource() == null
                        || apiKey.spec().resource().id() == null
                        || !apiKey.spec().resource().id().contains(KAFKA_CLUSTER_ID_PREFIX)
                        || apiKey.spec().resource().id().equals(config.getClusterId()));
    }

    /**
     * Create an API key. Not retried on timeout, as the secret of an API key created by a lost response cannot be
     * retrieved.
     *
     * @param kafkaCluster The Kafka cluster
     * @param ownerId The owner id
     * @param apiKey The API key to create
     * @return The created API key, including its secret
     */
    public Mono<ApiKeyResponse> createApiKey(String kafkaCluster, String ownerId, ApiKeyCreation apiKey) {
        ManagedClusterProperties.ConfluentCloudProperties config = getConfluentCloud(kafkaCluster);
        ApiKeyRequest body = new ApiKeyRequest(new ApiKeyRequest.Spec(
                apiKey.getDisplayName(),
                apiKey.getDescription(),
                apiKey.getExpiresAt(),
                new ApiKeyRequest.Owner(ownerId),
                new ApiKeyRequest.Resource(config.getApiKeyResourceId(apiKey.getScope()))));

        HttpRequest<?> request = HttpRequest.POST(
                        URI.create(StringUtils.prependUri(CONFLUENT_CLOUD_API_URL, "/iam/v2/api-keys")), body)
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(
                request, Argument.of(ApiKeyResponse.class), Argument.of(ConfluentCloudErrorResponse.class)));
    }

    /**
     * Verify the key belongs to the service account and cluster before deleting it.
     *
     * @param kafkaCluster The managed Kafka cluster
     * @param owner The namespace's service account ID
     * @param apiKey The API key ID
     * @param dryrun Whether to validate without deleting
     * @return Whether the key was found in the requested scope
     */
    public Mono<Boolean> deleteApiKey(String kafkaCluster, String owner, String apiKey, boolean dryrun) {
        if (!owner.matches("sa-[a-zA-Z0-9]+") || !apiKey.matches("[A-Za-z0-9]+")) {
            throw new ResourceValidationException(
                    KAFKA_USER_API_KEY, apiKey, "Expected a service account ID and an alphanumeric API key ID.");
        }
        ManagedClusterProperties.ConfluentCloudProperties config = managedClusterProperties.stream()
                .filter(cluster -> kafkaCluster.equals(cluster.getName()) && cluster.isConfluentCloud())
                .map(ManagedClusterProperties::getConfluentCloud)
                .filter(properties -> properties != null
                        && properties.getClusterId() != null
                        && properties.getClusterId().startsWith("lkc-")
                        && StringUtils.isNotEmpty(properties.getBasicAuthUsername())
                        && StringUtils.isNotEmpty(properties.getBasicAuthPassword()))
                .findFirst()
                .orElseThrow(() -> new ResourceValidationException(
                        KAFKA_USER_API_KEY,
                        apiKey,
                        "API key deletion requires Confluent Cloud management credentials and a Kafka cluster ID."));

        URI uri = URI.create(CONFLUENT_CLOUD_API_URL + "/iam/v2/api-keys/" + apiKey);
        HttpRequest<?> lookup =
                HttpRequest.GET(uri).basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());
        return Mono.from(httpClient.retrieve(lookup, ApiKeyMetadata.class))
                .filter(key -> key.belongsTo(apiKey, owner, config.getClusterId()))
                .flatMap(key -> dryrun
                        ? Mono.just(true)
                        : Mono.from(httpClient.exchange(
                                        HttpRequest.DELETE(uri)
                                                .basicAuth(
                                                        config.getBasicAuthUsername(), config.getBasicAuthPassword()),
                                        Void.class))
                                .thenReturn(true))
                .defaultIfEmpty(false)
                .onErrorResume(
                        HttpClientResponseException.class,
                        error -> error.code() == 404
                                ? Mono.just(false)
                                : Mono.error(new HttpClientResponseException(
                                        "Confluent API key request failed.",
                                        HttpResponse.status(HttpStatus.BAD_GATEWAY))));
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
    private Mono<TableflowTopicListResponse> listTableflowTopics(
            ManagedClusterProperties.ConfluentCloudProperties config, @Nullable String pageToken) {
        HttpRequest<?> request = HttpRequest.GET(URI.create(StringUtils.prependUri(
                        CONFLUENT_CLOUD_API_URL,
                        TABLEFLOW_TOPICS_PATH + "?environment=" + config.getEnvironmentId()
                                + "&spec.kafka_cluster=" + config.getClusterId()
                                + "&" + PAGE_SIZE_PARAM + PAGE_SIZE
                                + (pageToken != null ? "&" + PAGE_TOKEN_PARAM + pageToken : ""))))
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
    private Mono<RoleBindingListResponse> listRoleBindings(
            ManagedClusterProperties.ConfluentCloudProperties config, String crnPattern, @Nullable String pageToken) {
        HttpRequest<?> request = HttpRequest.GET(URI.create(StringUtils.prependUri(
                        CONFLUENT_CLOUD_API_URL,
                        "/iam/v2/role-bindings?crn_pattern=" + crnPattern
                                + (pageToken != null
                                        ? "&" + PAGE_TOKEN_PARAM + pageToken
                                        : "&" + PAGE_SIZE_PARAM + ROLE_BINDINGS_PAGE_SIZE))))
                .basicAuth(config.getBasicAuthUsername(), config.getBasicAuthPassword());

        return Mono.from(httpClient.retrieve(request, RoleBindingListResponse.class));
    }

    /**
     * List one page of API keys of an owner.
     *
     * @param config The Confluent Cloud properties
     * @param ownerId The owner id
     * @param pageToken The page token, or null for the first page
     * @return The API keys page
     */
    private Mono<ApiKeyListResponse> listApiKeys(
            ManagedClusterProperties.ConfluentCloudProperties config, String ownerId, @Nullable String pageToken) {
        HttpRequest<?> request = HttpRequest.GET(URI.create(StringUtils.prependUri(
                        CONFLUENT_CLOUD_API_URL,
                        "/iam/v2/api-keys?spec.owner=" + URLEncoder.encode(ownerId, StandardCharsets.UTF_8)
                                + (pageToken != null
                                        ? "&" + PAGE_TOKEN_PARAM + pageToken
                                        : "&" + PAGE_SIZE_PARAM + PAGE_SIZE))))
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
