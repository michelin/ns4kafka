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

import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.connect.Connector;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.repository.ConnectorRepository;
import com.michelin.ns4kafka.service.ConnectorService;
import com.michelin.ns4kafka.service.NamespaceService;
import com.michelin.ns4kafka.service.client.connect.KafkaConnectClient;
import com.michelin.ns4kafka.service.client.connect.entities.ConnectorInfo;
import com.michelin.ns4kafka.service.client.connect.entities.ConnectorSpecs;
import com.michelin.ns4kafka.service.client.connect.entities.CreateConnectorRequest;
import io.micronaut.context.annotation.EachBean;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Singleton;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Connector executor. */
@Slf4j
@EachBean(ManagedClusterProperties.class)
@Singleton
public class ConnectorAsyncExecutor {

    private final ManagedClusterProperties managedClusterProperties;
    private final ConnectorRepository connectorRepository;
    private final KafkaConnectClient kafkaConnectClient;
    private final ConnectorService connectorService;
    private final NamespaceService namespaceService;

    /**
     * Constructor.
     *
     * @param managedClusterProperties The managed cluster properties
     * @param connectorRepository The connector repository
     * @param kafkaConnectClient The Kafka Connect client
     * @param connectorService The connector service
     * @param namespaceService The namespace service
     */
    public ConnectorAsyncExecutor(
            ManagedClusterProperties managedClusterProperties,
            ConnectorRepository connectorRepository,
            KafkaConnectClient kafkaConnectClient,
            ConnectorService connectorService,
            NamespaceService namespaceService) {
        this.managedClusterProperties = managedClusterProperties;
        this.connectorRepository = connectorRepository;
        this.kafkaConnectClient = kafkaConnectClient;
        this.connectorService = connectorService;
        this.namespaceService = namespaceService;
    }

    /**
     * Run the connector synchronization.
     *
     * @return A flux of connector info
     */
    public Flux<ConnectorInfo> run() {
        if (managedClusterProperties.isManageConnectors()) {
            log.atDebug()
                    .addArgument(managedClusterProperties::getName)
                    .log("Starting connector synchronization for Kafka cluster {}.");

            return Flux.fromIterable(connectorRepository.findAllForCluster(managedClusterProperties.getName()))
                    .filter(Resource::isPending)
                    .flatMap(this::deployConnector);
        }

        return Flux.empty();
    }

    /**
     * Deploy a given connector to associated connect cluster.
     *
     * @param connector The connector to deploy
     */
    private Mono<ConnectorInfo> deployConnector(Connector connector) {
        return createOrUpdateConnector(connector)
                .doOnSuccess(_ -> {
                    Optional<Connector> existingConnector = namespaceService
                            .findByName(connector.getMetadata().getNamespace())
                            .flatMap(namespace -> connectorService.findByName(
                                    namespace, connector.getMetadata().getName()));

                    Connector lastVersion = existingConnector.orElse(connector);
                    lastVersion
                            .getMetadata()
                            .setGeneration(lastVersion.getMetadata().getGeneration() + 1);

                    // Only mark connector as success if it has not been re-applied since last deployment
                    boolean unchangedSinceLastApply = existingConnector.isEmpty()
                            || existingConnector.get().getMetadata().getUpdateTimestamp() == null
                            || (connector.getMetadata().getUpdateTimestamp() != null
                                    && !existingConnector
                                            .get()
                                            .getMetadata()
                                            .getUpdateTimestamp()
                                            .after(connector.getMetadata().getUpdateTimestamp()));
                    if (unchangedSinceLastApply) {
                        lastVersion.getMetadata().setStatus(Resource.Metadata.Status.ofSuccess());
                    }

                    connectorRepository.create(lastVersion);

                    log.info(
                            "Success creating connector {} of Kafka Connect {} on cluster {}.",
                            lastVersion.getMetadata().getName(),
                            lastVersion.getSpec().getConnectCluster(),
                            managedClusterProperties.getName());
                })
                .doOnError(httpError -> {
                    // Do not mark connector as failed if it has been marked has pending by another update
                    if (isUnchangedSinceLastApply(connector)) {
                        connector.getMetadata().setStatus(Resource.Metadata.Status.ofFailed(httpError.getMessage()));
                        connectorRepository.create(connector);

                        log.error(
                                "Error while creating connector {} of Kafka Connect {} on cluster {}: {}.",
                                connector.getMetadata().getName(),
                                connector.getSpec().getConnectCluster(),
                                managedClusterProperties.getName(),
                                httpError.getMessage());
                    }
                });
    }

    /**
     * Send the connector to Kafka Connect. A new connector with an initial state is created directly in this state with
     * a single {@code POST /connectors} call. Otherwise, the connector is created or updated through {@code PUT
     * /connectors/{name}/config}.
     *
     * @param connector The connector to deploy
     * @return The connector info
     */
    private Mono<ConnectorInfo> createOrUpdateConnector(Connector connector) {
        Mono<ConnectorInfo> createOrUpdate = Mono.defer(() -> kafkaConnectClient.createOrUpdate(
                managedClusterProperties.getName(),
                connector.getSpec().getConnectCluster(),
                connector.getMetadata().getName(),
                ConnectorSpecs.builder().config(connector.getSpec().getConfig()).build()));

        if (connector.getSpec().getInitialState() == null || connector.isCreated()) {
            return createOrUpdate;
        }

        return kafkaConnectClient
                .create(
                        managedClusterProperties.getName(),
                        connector.getSpec().getConnectCluster(),
                        CreateConnectorRequest.builder()
                                .name(connector.getMetadata().getName())
                                .config(connector.getSpec().getConfig())
                                .initialState(connector.getSpec().getInitialState())
                                .build())
                // The connector already exists in Kafka Connect, fall back on a regular update
                .onErrorResume(
                        HttpClientResponseException.class,
                        error -> error.getStatus() == HttpStatus.CONFLICT ? createOrUpdate : Mono.error(error));
    }

    /**
     * Checks whether the connector has been reapplied since the last deployment. Avoids publishing over a connector
     * that has already been changed.
     *
     * @param connector The connector to deploy
     * @return True if it has been reapplied, false otherwise
     */
    private boolean isUnchangedSinceLastApply(Connector connector) {
        Optional<Namespace> existingNamespace =
                namespaceService.findByName(connector.getMetadata().getNamespace());
        if (existingNamespace.isPresent()) {
            Optional<Connector> existingConnector = connectorService.findByName(
                    existingNamespace.get(), connector.getMetadata().getName());
            return existingConnector.isEmpty()
                    || existingConnector.get().getMetadata().getUpdateTimestamp() == null
                    || (connector.getMetadata().getUpdateTimestamp() != null
                            && !existingConnector
                                    .get()
                                    .getMetadata()
                                    .getUpdateTimestamp()
                                    .after(connector.getMetadata().getUpdateTimestamp()));
        }

        return true;
    }
}
