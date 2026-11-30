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

import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidFieldValidationAtLeast;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidImmutableValue;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidOwner;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowClusterConfiguration;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowDeltaWithManagedStorage;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowErrorTopic;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowErrorTopicRequired;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowValueSchema;

import com.michelin.ns4kafka.model.AccessControlEntry;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.model.Topic;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.repository.TableflowTopicRepository;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicRequest;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicResponse;
import com.michelin.ns4kafka.service.client.schema.SchemaRegistryClient;
import com.michelin.ns4kafka.util.RegexUtils;
import io.micronaut.core.util.StringUtils;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** Service to manage Tableflow topics. */
@Singleton
public class TableflowTopicService {
    private static final long MIN_RETENTION_MS = 86400000L;
    private static final String DELTA_FORMAT = "DELTA";
    private static final String MANAGED_STORAGE = "Managed";

    private final AclService aclService;
    private final TopicService topicService;
    private final ConfluentCloudClient confluentCloudClient;
    private final TableflowTopicRepository tableflowTopicRepository;
    private final TableflowTopicOperations operations;
    private final SchemaRegistryClient schemaRegistryClient;
    private final List<ManagedClusterProperties> managedClusterProperties;

    /**
     * Constructor.
     *
     * @param aclService The ACL service
     * @param topicService The topic service
     * @param confluentCloudClient The Confluent Cloud client
     * @param tableflowTopicRepository The Tableflow topic repository
     * @param operations The per-topic operations
     * @param schemaRegistryClient The Schema Registry client
     * @param managedClusterProperties The managed cluster properties
     */
    public TableflowTopicService(
            AclService aclService,
            TopicService topicService,
            ConfluentCloudClient confluentCloudClient,
            TableflowTopicRepository tableflowTopicRepository,
            TableflowTopicOperations operations,
            SchemaRegistryClient schemaRegistryClient,
            List<ManagedClusterProperties> managedClusterProperties) {
        this.aclService = aclService;
        this.topicService = topicService;
        this.confluentCloudClient = confluentCloudClient;
        this.tableflowTopicRepository = tableflowTopicRepository;
        this.operations = operations;
        this.schemaRegistryClient = schemaRegistryClient;
        this.managedClusterProperties = managedClusterProperties;
    }

    /**
     * Find all Tableflow topics of a given namespace.
     *
     * @param namespace The namespace
     * @return The Tableflow topics
     */
    public List<TableflowTopic> findAllForNamespace(Namespace namespace) {
        List<AccessControlEntry> acls =
                aclService.findResourceOwnerGrantedToNamespace(namespace, AccessControlEntry.ResourceType.TOPIC);
        return tableflowTopicRepository
                .findAllForCluster(namespace.getMetadata().getCluster())
                .stream()
                .filter(tableflowTopic -> aclService.isResourceCoveredByAcls(
                        acls, tableflowTopic.getMetadata().getName()))
                .toList();
    }

    /**
     * Find stored Tableflow topics owned by a namespace and matching the name filter.
     *
     * @param namespace The namespace
     * @param name The name filter
     * @return The matching Tableflow topics
     */
    public List<TableflowTopic> findStoredByWildcardName(Namespace namespace, String name) {
        List<String> nameFilterPatterns = RegexUtils.convertWildcardStringsToRegex(List.of(name));
        return findAllForNamespace(namespace).stream()
                .filter(tableflowTopic -> RegexUtils.isResourceCoveredByRegex(
                        tableflowTopic.getMetadata().getName(), nameFilterPatterns))
                .toList();
    }

    /**
     * Find all Tableflow topics of a given namespace, filtered by name, with their current Confluent Cloud status.
     *
     * @param namespace The namespace
     * @param name The name filter
     * @return The Tableflow topics
     */
    public Flux<TableflowTopic> findByWildcardName(Namespace namespace, String name) {
        List<TableflowTopic> tableflowTopics = findStoredByWildcardName(namespace, name);

        if (tableflowTopics.isEmpty()
                || managedClusterProperties.stream()
                        .filter(properties -> properties
                                .getName()
                                .equals(namespace.getMetadata().getCluster()))
                        .noneMatch(ManagedClusterProperties::isManageTableflow)) {
            return Flux.fromIterable(tableflowTopics);
        }

        return confluentCloudClient
                .listTableflowTopics(namespace.getMetadata().getCluster())
                .filter(response -> response.spec() != null)
                .collectMap(response -> response.spec().displayName())
                .onErrorReturn(Map.of())
                .flatMapIterable(responses -> tableflowTopics.stream()
                        .map(tableflowTopic -> {
                            TableflowTopicResponse response =
                                    responses.get(tableflowTopic.getMetadata().getName());
                            if (response == null) {
                                return tableflowTopic;
                            }

                            return TableflowTopic.builder()
                                    .metadata(tableflowTopic.getMetadata())
                                    .spec(tableflowTopic.getSpec())
                                    .status(TableflowTopic.TableflowTopicStatus.builder()
                                            .id(response.id())
                                            .state(Optional.ofNullable(response.status())
                                                    .map(status -> TableflowTopic.TableflowTopicState.builder()
                                                            .phase(status.phase())
                                                            .errorMessage(
                                                                    "none".equals(status.errorMessage())
                                                                            ? null
                                                                            : status.errorMessage())
                                                            .build())
                                                    .orElse(null))
                                            .build())
                                    .build();
                        })
                        .toList());
    }

    /**
     * Disable Tableflow in Confluent Cloud and remove the stored resource.
     *
     * @param topic The Tableflow topic
     * @return Completion of the deletion
     */
    public Mono<Void> delete(TableflowTopic topic) {
        return operations.run(
                topic,
                () -> confluentCloudClient
                        .deleteTableflowTopic(
                                topic.getMetadata().getCluster(),
                                topic.getMetadata().getName())
                        .onErrorResume(HttpClientResponseException.class, error -> {
                            if (error.code() == HttpStatus.NOT_FOUND.getCode()) {
                                return Mono.empty();
                            }
                            return Mono.error(new HttpClientResponseException(
                                    ConfluentCloudClient.errorMessage(error), error, error.getResponse(), null));
                        })
                        .then(Mono.<Void>fromRunnable(() -> tableflowTopicRepository.delete(topic))
                                .subscribeOn(Schedulers.boundedElastic())));
    }

    /**
     * List all Tableflow topics of a given namespace that exist in Confluent Cloud but are not synchronized to
     * Ns4Kafka, filtered by name. Tableflow topics whose source topic is not in Ns4Kafka are skipped.
     *
     * @param namespace The namespace
     * @param name The name filter
     * @return The unsynchronized Tableflow topics
     */
    public Flux<TableflowTopic> listUnsynchronizedTableflowTopicsByWildcardName(Namespace namespace, String name) {
        String cluster = namespace.getMetadata().getCluster();
        List<String> nameFilterPatterns = RegexUtils.convertWildcardStringsToRegex(List.of(name));
        List<AccessControlEntry> acls =
                aclService.findResourceOwnerGrantedToNamespace(namespace, AccessControlEntry.ResourceType.TOPIC);

        return confluentCloudClient
                .listTableflowTopics(cluster)
                .filter(response -> (response.metadata() == null
                                || response.metadata().deletedAt() == null)
                        && response.spec() != null
                        && response.spec().displayName() != null
                        // ...that belongs to this namespace
                        && aclService.isResourceCoveredByAcls(
                                acls, response.spec().displayName())
                        // ...and matches the name filter
                        && RegexUtils.isResourceCoveredByRegex(response.spec().displayName(), nameFilterPatterns))
                // Ns4Kafka storage is blocking; keep it outside the HTTP client event loop.
                .publishOn(Schedulers.boundedElastic())
                // ...and isn't in Ns4Kafka storage
                .filter(response ->
                        findByName(namespace, response.spec().displayName()).isEmpty())
                // ...and whose source topic is in Ns4Kafka storage
                .filter(response -> topicService
                        .findByName(namespace, response.spec().displayName())
                        .isPresent())
                .map(response -> {
                    Optional<TableflowTopicRequest.ErrorHandling> errorHandling = Optional.ofNullable(
                                    response.spec().config())
                            .map(TableflowTopicRequest.Config::errorHandling);

                    return TableflowTopic.builder()
                            .metadata(Resource.Metadata.builder()
                                    .name(response.spec().displayName())
                                    .build())
                            .spec(TableflowTopic.TableflowTopicSpec.builder()
                                    .tableFormats(response.spec().tableFormats())
                                    .storage(Optional.ofNullable(response.spec().storage())
                                            .map(storage -> TableflowTopic.Storage.builder()
                                                    .kind(storage.kind())
                                                    .build())
                                            .orElse(null))
                                    .retentionMs(
                                            Optional.ofNullable(response.spec().config())
                                                    .map(TableflowTopicRequest.Config::retentionMs)
                                                    .map(Long::valueOf)
                                                    .orElse(TableflowTopic.TableflowTopicSpec.DEFAULT_RETENTION_MS))
                                    .errorHandlingMode(errorHandling
                                            .map(TableflowTopicRequest.ErrorHandling::mode)
                                            .map(TableflowTopic.ErrorHandlingMode::valueOf)
                                            .orElse(TableflowTopic.TableflowTopicSpec.DEFAULT_ERROR_HANDLING_MODE))
                                    .errorTopic(errorHandling
                                            .filter(handling -> TableflowTopic.ErrorHandlingMode.LOG
                                                    .name()
                                                    .equals(handling.mode()))
                                            .map(TableflowTopicRequest.ErrorHandling::target)
                                            .orElse(null))
                                    .build())
                            .build();
                });
    }

    /**
     * Validate the cluster configuration for a Tableflow topic.
     *
     * @param namespace The namespace
     * @param topic The source topic name
     * @return The validation errors
     */
    public List<String> validateConfiguration(Namespace namespace, String topic) {
        boolean configured = managedClusterProperties.stream()
                .filter(properties ->
                        properties.getName().equals(namespace.getMetadata().getCluster()))
                .anyMatch(ManagedClusterProperties::isManageTableflow);

        if (configured) {
            return List.of();
        }

        return List.of(invalidTableflowClusterConfiguration(topic));
    }

    /**
     * Validate a Tableflow topic.
     *
     * @param namespace The namespace
     * @param tableflowTopic The Tableflow topic
     * @return The validation errors
     */
    public List<String> validateTableflowTopic(Namespace namespace, TableflowTopic tableflowTopic) {
        List<String> validationErrors = new ArrayList<>();
        if (tableflowTopic.getSpec().getRetentionMs() < MIN_RETENTION_MS) {
            validationErrors.add(invalidFieldValidationAtLeast(
                    "retentionMs", tableflowTopic.getSpec().getRetentionMs().toString(), MIN_RETENTION_MS));
        }

        boolean deltaFormat = tableflowTopic.getSpec().getTableFormats() != null
                && tableflowTopic.getSpec().getTableFormats().stream().anyMatch(DELTA_FORMAT::equalsIgnoreCase);
        boolean managedStorage = tableflowTopic.getSpec().getStorage() != null
                && MANAGED_STORAGE.equalsIgnoreCase(
                        tableflowTopic.getSpec().getStorage().getKind());

        if (deltaFormat && managedStorage) {
            validationErrors.add(invalidTableflowDeltaWithManagedStorage());
        }

        if (tableflowTopic.getSpec().getErrorHandlingMode() != TableflowTopic.ErrorHandlingMode.LOG) {
            return validationErrors;
        }

        String errorTopic = tableflowTopic.getSpec().getErrorTopic();
        if (!StringUtils.hasText(errorTopic)) {
            validationErrors.add(invalidTableflowErrorTopicRequired());
            return validationErrors;
        }

        if (!topicService.isNamespaceOwnerOfTopic(namespace.getMetadata().getName(), errorTopic)) {
            validationErrors.add(invalidOwner("errorTopic", errorTopic));
            return validationErrors;
        }

        if (topicService.findByName(namespace, errorTopic).isEmpty()) {
            validationErrors.add(invalidTableflowErrorTopic(errorTopic));
        }

        return validationErrors;
    }

    /**
     * Validate an existing Tableflow topic can be updated with the new given configuration.
     *
     * @param existingTableflowTopic The existing Tableflow topic
     * @param newTableflowTopic The new Tableflow topic
     * @return The validation errors
     */
    public List<String> validateTableflowTopicUpdate(
            TableflowTopic existingTableflowTopic, TableflowTopic newTableflowTopic) {
        List<String> validationErrors = new ArrayList<>();
        TableflowTopic.TableflowTopicSpec existingSpec = existingTableflowTopic.getSpec();
        TableflowTopic.TableflowTopicSpec newSpec = newTableflowTopic.getSpec();

        if (!Objects.equals(existingSpec.getStorage(), newSpec.getStorage())) {
            validationErrors.add(invalidImmutableValue(
                    "storage.kind",
                    newSpec.getStorage() == null ? null : newSpec.getStorage().getKind()));
        }

        return validationErrors;
    }

    /**
     * Validate the value schema of a Tableflow topic.
     *
     * @param topic The source Kafka topic
     * @return The validation errors
     */
    public Mono<List<String>> validateSchemas(Topic topic) {
        String subject = topic.getMetadata().getName() + "-value";
        return schemaRegistryClient
                .getSubject(topic.getMetadata().getCluster(), subject, "latest")
                .filter(schema -> schema.schema() != null && !schema.schema().isBlank())
                .map(_ -> List.<String>of())
                .defaultIfEmpty(List.of(invalidTableflowValueSchema(subject)));
    }

    /**
     * Find a Tableflow topic by namespace and name.
     *
     * @param namespace The namespace
     * @param name The source topic name
     * @return The stored Tableflow topic
     */
    public Optional<TableflowTopic> findByName(Namespace namespace, String name) {
        return tableflowTopicRepository.findByName(namespace.getMetadata().getCluster(), name);
    }

    /**
     * Create a Tableflow topic.
     *
     * @param tableflowTopic The Tableflow topic
     * @return The created Tableflow topic
     */
    public TableflowTopic create(TableflowTopic tableflowTopic) {
        return tableflowTopicRepository.create(tableflowTopic);
    }
}
