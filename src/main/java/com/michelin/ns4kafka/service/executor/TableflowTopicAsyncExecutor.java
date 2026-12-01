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
package com.michelin.ns4kafka.service.executor;

import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.repository.TableflowTopicRepository;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ConfluentCloudErrorResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicRequest;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicResponse;
import io.micronaut.context.annotation.EachBean;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Singleton;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** Tableflow topic executor. */
@Slf4j
@EachBean(ManagedClusterProperties.class)
@Singleton
public class TableflowTopicAsyncExecutor {
    private final ManagedClusterProperties managedClusterProperties;
    private final TableflowTopicRepository tableflowTopicRepository;
    private final ConfluentCloudClient confluentCloudClient;

    /**
     * Constructor.
     *
     * @param managedClusterProperties The managed cluster properties
     * @param tableflowTopicRepository The Tableflow topic repository
     * @param confluentCloudClient The Confluent Cloud client
     */
    public TableflowTopicAsyncExecutor(
            ManagedClusterProperties managedClusterProperties,
            TableflowTopicRepository tableflowTopicRepository,
            ConfluentCloudClient confluentCloudClient) {
        this.managedClusterProperties = managedClusterProperties;
        this.tableflowTopicRepository = tableflowTopicRepository;
        this.confluentCloudClient = confluentCloudClient;
    }

    /**
     * Disable Tableflow for the given topics in Confluent Cloud.
     *
     * @param topics The Tableflow topics
     */
    public void deleteTableflowTopics(List<TableflowTopic> topics) {
        Flux.fromIterable(topics)
                .map(topic -> topic.getMetadata().getName())
                .concatMap(name -> confluentCloudClient
                        .deleteTableflowTopic(managedClusterProperties.getName(), name)
                        // A retry may include topics already disabled by a previous request.
                        .onErrorComplete(error -> error instanceof HttpClientResponseException response
                                && response.code() == HttpStatus.NOT_FOUND.getCode())
                        .doOnSuccess(_ -> log.info(
                                "Success deleting Tableflow topic {} on cluster {}.",
                                name,
                                managedClusterProperties.getName()))
                        .doOnError(error -> log.error(
                                "Error while deleting Tableflow topic {} on cluster {}.",
                                name,
                                managedClusterProperties.getName(),
                                error)))
                .then()
                .block();
    }

    /**
     * Run the Tableflow topic synchronization.
     *
     * @return A mono completing when synchronization is done
     */
    public Mono<Void> run() {
        if (!managedClusterProperties.isManageTableflow()) {
            return Mono.empty();
        }
        return synchronizeTableflowTopics();
    }

    /**
     * Synchronize the Tableflow topics.
     *
     * @return A mono completing when synchronization is done
     */
    public Mono<Void> synchronizeTableflowTopics() {
        log.debug("Starting Tableflow topic collection for cluster {}.", managedClusterProperties.getName());

        return Mono.defer(() -> confluentCloudClient
                        .listTableflowTopics(managedClusterProperties.getName())
                        .collectMap(response -> response.spec().displayName()))
                .publishOn(Schedulers.boundedElastic())
                .flatMap(brokerTableflowTopics -> {
                    List<TableflowTopic> ns4KafkaTableflowTopics =
                            tableflowTopicRepository.findAllForCluster(managedClusterProperties.getName());

                    List<TableflowTopic> toCreate = ns4KafkaTableflowTopics.stream()
                            .filter(tableflowTopic -> !brokerTableflowTopics.containsKey(
                                    tableflowTopic.getMetadata().getName()))
                            .toList();

                    List<TableflowTopic> toUpdate = ns4KafkaTableflowTopics.stream()
                            .filter(tableflowTopic -> {
                                TableflowTopicResponse brokerTableflowTopic = brokerTableflowTopics.get(
                                        tableflowTopic.getMetadata().getName());
                                return brokerTableflowTopic != null
                                        && hasConfigChanges(tableflowTopic, brokerTableflowTopic);
                            })
                            .toList();

                    if (!toCreate.isEmpty()) {
                        log.atDebug()
                                .addArgument(() -> toCreate.stream()
                                        .map(tableflowTopic ->
                                                tableflowTopic.getMetadata().getName())
                                        .collect(Collectors.joining(",")))
                                .log("Tableflow topic(s) to create: {}.");
                    }

                    if (!toUpdate.isEmpty()) {
                        log.atDebug()
                                .addArgument(() -> toUpdate.stream()
                                        .map(tableflowTopic ->
                                                tableflowTopic.getMetadata().getName())
                                        .collect(Collectors.joining(",")))
                                .log("Tableflow topic(s) to update: {}.");
                    }

                    return createTableflowTopics(toCreate)
                            .flatMap(creationErrors -> updateTableflowTopics(toUpdate)
                                    .map(updateErrors -> {
                                        Map<String, String> applyErrors = new HashMap<>(creationErrors);
                                        applyErrors.putAll(updateErrors);
                                        return applyErrors;
                                    }))
                            .publishOn(Schedulers.boundedElastic())
                            .doOnNext(applyErrors -> updateStatuses(ns4KafkaTableflowTopics, applyErrors));
                })
                .then()
                .doOnError(exception -> log.error(
                        "An error occurred during the Tableflow topic synchronization on cluster {}.",
                        managedClusterProperties.getName(),
                        exception))
                .onErrorComplete();
    }

    /**
     * Create Tableflow topics.
     *
     * @param toCreate The Tableflow topics to create
     * @return The error message of each Tableflow topic that could not be created, by topic name
     */
    private Mono<Map<String, String>> createTableflowTopics(List<TableflowTopic> toCreate) {
        Map<String, String> applyErrors = new ConcurrentHashMap<>();

        return Flux.fromIterable(toCreate)
                .concatMap(tableflowTopic -> Mono.defer(() -> confluentCloudClient.createTableflowTopic(
                                managedClusterProperties.getName(), tableflowTopic))
                        .doOnNext(_ -> log.info(
                                "Success creating Tableflow topic {} on cluster {}.",
                                tableflowTopic.getMetadata().getName(),
                                managedClusterProperties.getName()))
                        .onErrorResume(e -> {
                            String errorMessage = e instanceof HttpClientResponseException responseException
                                    ? responseException
                                            .getResponse()
                                            .getBody(ConfluentCloudErrorResponse.class)
                                            .filter(error -> error.errors() != null)
                                            .map(error -> error.errors().stream()
                                                    .map(ConfluentCloudErrorResponse.Error::detail)
                                                    .collect(Collectors.joining(", ")))
                                            .orElse(responseException.getMessage())
                                    : Objects.toString(
                                            e.getMessage(), e.getClass().getName());

                            log.error(
                                    "Error while creating Tableflow topic {} on cluster {}.",
                                    tableflowTopic.getMetadata().getName(),
                                    managedClusterProperties.getName(),
                                    e);

                            applyErrors.put(tableflowTopic.getMetadata().getName(), errorMessage);
                            return Mono.empty();
                        }))
                .then(Mono.fromSupplier(() -> applyErrors));
    }

    /**
     * Update Tableflow topics.
     *
     * @param toUpdate The Tableflow topics to update
     * @return The error message of each Tableflow topic that could not be updated, by topic name
     */
    private Mono<Map<String, String>> updateTableflowTopics(List<TableflowTopic> toUpdate) {
        Map<String, String> applyErrors = new ConcurrentHashMap<>();

        return Flux.fromIterable(toUpdate)
                .concatMap(tableflowTopic -> Mono.defer(() -> confluentCloudClient.updateTableflowTopic(
                                managedClusterProperties.getName(), tableflowTopic))
                        .doOnNext(_ -> log.info(
                                "Success updating Tableflow topic {} on cluster {}.",
                                tableflowTopic.getMetadata().getName(),
                                managedClusterProperties.getName()))
                        .onErrorResume(e -> {
                            String errorMessage = e instanceof HttpClientResponseException responseException
                                    ? responseException
                                            .getResponse()
                                            .getBody(ConfluentCloudErrorResponse.class)
                                            .filter(error -> error.errors() != null)
                                            .map(error -> error.errors().stream()
                                                    .map(ConfluentCloudErrorResponse.Error::detail)
                                                    .collect(Collectors.joining(", ")))
                                            .orElse(responseException.getMessage())
                                    : Objects.toString(
                                            e.getMessage(), e.getClass().getName());

                            log.error(
                                    "Error while updating Tableflow topic {} on cluster {}.",
                                    tableflowTopic.getMetadata().getName(),
                                    managedClusterProperties.getName(),
                                    e);

                            applyErrors.put(tableflowTopic.getMetadata().getName(), errorMessage);
                            return Mono.empty();
                        }))
                .then(Mono.fromSupplier(() -> applyErrors));
    }

    /**
     * Update the status of the Tableflow topics.
     *
     * @param ns4KafkaTableflowTopics The Ns4Kafka Tableflow topics
     * @param applyErrors The error message of each Tableflow topic that could not be applied, by topic name
     */
    private void updateStatuses(List<TableflowTopic> ns4KafkaTableflowTopics, Map<String, String> applyErrors) {
        ns4KafkaTableflowTopics.forEach(tableflowTopic -> {
            Resource.Metadata.Status status =
                    applyErrors.containsKey(tableflowTopic.getMetadata().getName())
                            ? Resource.Metadata.Status.ofFailed(
                                    applyErrors.get(tableflowTopic.getMetadata().getName()))
                            : Resource.Metadata.Status.ofSuccess();

            if (Objects.equals(tableflowTopic.getMetadata().getStatus(), status)) {
                return;
            }

            // Do not overwrite a Tableflow topic deleted or reapplied since it was read
            if (!isUnchangedSinceLastApply(tableflowTopic)) {
                return;
            }

            if (status.getPhase() == Resource.Metadata.Phase.SUCCESS) {
                tableflowTopic
                        .getMetadata()
                        .setGeneration(tableflowTopic.getMetadata().getGeneration() + 1);
            }

            tableflowTopic.getMetadata().setStatus(status);
            tableflowTopicRepository.create(tableflowTopic);
        });
    }

    /**
     * Check if a mutable value of a Tableflow topic differs from its Confluent Cloud configuration.
     *
     * @param tableflowTopic The Tableflow topic
     * @param response The Confluent Cloud Tableflow topic
     * @return True if a mutable value differs, false otherwise
     */
    private boolean hasConfigChanges(TableflowTopic tableflowTopic, TableflowTopicResponse response) {
        Optional<TableflowTopicRequest.Config> observedConfig =
                Optional.ofNullable(response.spec().config());
        Optional<TableflowTopicRequest.ErrorHandling> observedErrorHandling =
                observedConfig.map(TableflowTopicRequest.Config::errorHandling);

        return !tableflowTopic.getSpec().getTableFormats().stream()
                        .map(tableFormat -> tableFormat.toUpperCase(Locale.ROOT))
                        .collect(Collectors.toSet())
                        .equals(Optional.ofNullable(response.spec().tableFormats()).orElse(Set.of()).stream()
                                .map(tableFormat -> tableFormat.toUpperCase(Locale.ROOT))
                                .collect(Collectors.toSet()))
                || !tableflowTopic
                        .getSpec()
                        .getRetentionMs()
                        .toString()
                        .equals(observedConfig
                                .map(TableflowTopicRequest.Config::retentionMs)
                                .orElse(null))
                || !tableflowTopic
                        .getSpec()
                        .getErrorHandlingMode()
                        .name()
                        .equals(observedErrorHandling
                                .map(TableflowTopicRequest.ErrorHandling::mode)
                                .orElse(null))
                || (tableflowTopic.getSpec().getErrorHandlingMode() == TableflowTopic.ErrorHandlingMode.LOG
                        && !Objects.equals(
                                tableflowTopic.getSpec().getErrorTopic(),
                                observedErrorHandling
                                        .map(TableflowTopicRequest.ErrorHandling::target)
                                        .orElse(null)));
    }

    /**
     * Check the Tableflow topic has been neither deleted nor reapplied since it was read.
     *
     * @param tableflowTopic The synchronized Tableflow topic
     * @return True if unchanged, false otherwise
     */
    private boolean isUnchangedSinceLastApply(TableflowTopic tableflowTopic) {
        return tableflowTopicRepository
                .findByName(
                        managedClusterProperties.getName(),
                        tableflowTopic.getMetadata().getName())
                .map(existingTableflowTopic -> existingTableflowTopic.isOlderOrEqualTo(tableflowTopic))
                .orElse(false);
    }
}
