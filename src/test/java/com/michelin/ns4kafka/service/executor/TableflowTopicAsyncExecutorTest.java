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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.repository.TableflowTopicRepository;
import com.michelin.ns4kafka.service.TableflowTopicOperations;
import com.michelin.ns4kafka.service.TableflowTopicService;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ConfluentCloudErrorResponse;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicRequest;
import com.michelin.ns4kafka.service.client.confluent.entities.TableflowTopicResponse;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@ExtendWith(MockitoExtension.class)
class TableflowTopicAsyncExecutorTest {
    private static final Instant INSTANT = Instant.parse("2026-01-01T00:00:00Z");
    private static final String CLUSTER = "local";
    private static final String TOPIC_NAME = "topic";

    @Mock
    ManagedClusterProperties managedClusterProperties;

    @Mock
    TableflowTopicRepository tableflowTopicRepository;

    @Mock
    ConfluentCloudClient confluentCloudClient;

    @Spy
    TableflowTopicOperations operations;

    @InjectMocks
    TableflowTopicService tableflowTopicService;

    @InjectMocks
    TableflowTopicAsyncExecutor tableflowTopicAsyncExecutor;

    @Test
    void shouldNotSynchronizeTableflowTopicsWhenClusterDoesNotManageTableflow() {
        when(managedClusterProperties.isManageTableflow()).thenReturn(false);

        tableflowTopicAsyncExecutor.run().block();

        verifyNoInteractions(tableflowTopicRepository, confluentCloudClient);
    }

    @Test
    void shouldCreateTableflowTopic() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicResponse tableflowTopicResponse = TableflowTopicResponse.builder()
                .id("tf-" + TOPIC_NAME)
                .spec(TableflowTopicResponse.Spec.builder()
                        .displayName(TOPIC_NAME)
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(new TableflowTopicResponse.Storage("Managed"))
                        .build())
                .status(new TableflowTopicResponse.Status("PENDING", null))
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.empty());
        when(confluentCloudClient.createTableflowTopic(CLUSTER, tableflowTopic))
                .thenReturn(Mono.just(tableflowTopicResponse));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        assertTrue(tableflowTopic.isSuccess());
        assertEquals(1, tableflowTopic.getMetadata().getGeneration());
        verify(tableflowTopicRepository).create(tableflowTopic);
    }

    @ParameterizedTest
    @MethodSource("mutableConfigurations")
    void shouldUpdateTableflowTopicOnlyWhenMutableConfigurationDiffers(
            Set<String> tableFormats,
            Long retentionMs,
            TableflowTopic.ErrorHandlingMode errorHandlingMode,
            String errorTopic,
            TableflowTopicRequest.Config observedConfig,
            boolean expectUpdate) {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(1)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofSuccess())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(tableFormats)
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .retentionMs(retentionMs)
                        .errorHandlingMode(errorHandlingMode)
                        .errorTopic(errorTopic)
                        .build())
                .build();

        TableflowTopicResponse tableflowTopicResponse = TableflowTopicResponse.builder()
                .id("tf-" + TOPIC_NAME)
                .spec(TableflowTopicResponse.Spec.builder()
                        .displayName(TOPIC_NAME)
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(new TableflowTopicResponse.Storage("Managed"))
                        .config(observedConfig)
                        .build())
                .status(new TableflowTopicResponse.Status("RUNNING", null))
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.just(tableflowTopicResponse));
        if (expectUpdate) {
            when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
            when(confluentCloudClient.updateTableflowTopic(CLUSTER, tableflowTopic))
                    .thenReturn(Mono.just(tableflowTopicResponse));
        }

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        verify(confluentCloudClient, times(expectUpdate ? 1 : 0)).updateTableflowTopic(CLUSTER, tableflowTopic);
        verify(confluentCloudClient, never()).createTableflowTopic(any(), any());
        verify(tableflowTopicRepository, never()).create(any());
    }

    @Test
    void shouldMarkTableflowTopicAsFailedWhenCreationFails() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.empty());
        when(confluentCloudClient.createTableflowTopic(CLUSTER, tableflowTopic))
                .thenReturn(Mono.error(new HttpClientResponseException(
                        "Internal error", HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE))));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        assertTrue(tableflowTopic.isFailed());
        assertEquals("Internal error", tableflowTopic.getMetadata().getStatus().getMessage());
        verify(tableflowTopicRepository).create(tableflowTopic);
    }

    @Test
    void shouldMarkTableflowTopicAsFailedWithConfluentErrorDetailWhenCreationFails() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.empty());
        when(confluentCloudClient.createTableflowTopic(CLUSTER, tableflowTopic))
                .thenReturn(Mono.error(new HttpClientResponseException(
                        "Bad Request",
                        HttpResponse.badRequest(ConfluentCloudErrorResponse.builder()
                                .errors(List.of(new ConfluentCloudErrorResponse.Error(
                                        "Bad Request: delta table format is not supported with managed storage")))
                                .build()))));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        assertTrue(tableflowTopic.isFailed());
        assertEquals(
                "Bad Request: delta table format is not supported with managed storage",
                tableflowTopic.getMetadata().getStatus().getMessage());
        verify(tableflowTopicRepository).create(tableflowTopic);
    }

    @Test
    void shouldNotSynchronizeTableflowTopicsWhenListingFails() {
        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(confluentCloudClient.listTableflowTopics(CLUSTER))
                .thenReturn(Flux.error(
                        new HttpClientResponseException("Forbidden", HttpResponse.status(HttpStatus.FORBIDDEN))));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        verifyNoInteractions(tableflowTopicRepository);
        verify(confluentCloudClient, never()).createTableflowTopic(any(), any());
    }

    @ParameterizedTest(name = "delete while {0} is in flight")
    @ValueSource(strings = {"provider create", "status write"})
    void shouldFinishReconciliationBeforeDeleting(String pausedOperation) throws Exception {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .cluster(CLUSTER)
                        .name(TOPIC_NAME)
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .build();
        AtomicReference<TableflowTopic> stored = new AtomicReference<>(topic);
        AtomicBoolean enabled = new AtomicBoolean();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(topic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME))
                .thenAnswer(_ -> Optional.ofNullable(stored.get()));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.empty());
        when(confluentCloudClient.createTableflowTopic(CLUSTER, topic)).thenReturn(Mono.fromCallable(() -> {
            if ("provider create".equals(pausedOperation)) {
                entered.countDown();
                assertTrue(resume.await(5, TimeUnit.SECONDS));
            }
            enabled.set(true);
            return TableflowTopicResponse.builder().id("tf-topic").build();
        }));
        if ("status write".equals(pausedOperation)) {
            when(tableflowTopicRepository.create(topic)).thenAnswer(_ -> {
                entered.countDown();
                assertTrue(resume.await(5, TimeUnit.SECONDS));
                stored.set(topic);
                return topic;
            });
        }
        when(confluentCloudClient.deleteTableflowTopic(CLUSTER, TOPIC_NAME))
                .thenReturn(Mono.fromRunnable(() -> enabled.set(false)));
        doAnswer(_ -> {
                    stored.set(null);
                    return null;
                })
                .when(tableflowTopicRepository)
                .delete(topic);

        CompletableFuture<Void> synchronization =
                tableflowTopicAsyncExecutor.synchronizeTableflowTopics().toFuture();
        CompletableFuture<Void> deletion;
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            deletion = tableflowTopicService.delete(topic).toFuture();
            verify(confluentCloudClient, never()).deleteTableflowTopic(CLUSTER, TOPIC_NAME);
        } finally {
            resume.countDown();
        }

        CompletableFuture.allOf(synchronization, deletion).get(5, TimeUnit.SECONDS);
        assertFalse(enabled.get());
        assertNull(stored.get());
    }

    @Test
    void shouldNotRecreateTableflowTopicWhenDeletedDuringSynchronization() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.empty());
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.empty());

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        verify(confluentCloudClient, never()).createTableflowTopic(any(), any());
        verify(tableflowTopicRepository, never()).create(any());
    }

    @Test
    void shouldNotUpdateStatusWhenReappliedDuringSynchronization() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopic reappliedTableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT.plusSeconds(1)))
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicResponse tableflowTopicResponse = TableflowTopicResponse.builder()
                .id("tf-" + TOPIC_NAME)
                .spec(TableflowTopicResponse.Spec.builder()
                        .displayName(TOPIC_NAME)
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(new TableflowTopicResponse.Storage("Managed"))
                        .config(new TableflowTopicRequest.Config(
                                "604800000", new TableflowTopicRequest.ErrorHandling("SUSPEND", null)))
                        .build())
                .status(new TableflowTopicResponse.Status("RUNNING", null))
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(reappliedTableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.just(tableflowTopicResponse));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        verify(tableflowTopicRepository, never()).create(any());
    }

    @Test
    void shouldMarkTableflowTopicAsFailedWhenUpdateFails() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(1)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofSuccess())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG", "DELTA"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicResponse tableflowTopicResponse = TableflowTopicResponse.builder()
                .id("tf-" + TOPIC_NAME)
                .spec(TableflowTopicResponse.Spec.builder()
                        .displayName(TOPIC_NAME)
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(new TableflowTopicResponse.Storage("Managed"))
                        .config(new TableflowTopicRequest.Config(
                                "604800000", new TableflowTopicRequest.ErrorHandling("SUSPEND", null)))
                        .build())
                .status(new TableflowTopicResponse.Status("RUNNING", null))
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.just(tableflowTopicResponse));
        when(confluentCloudClient.updateTableflowTopic(CLUSTER, tableflowTopic))
                .thenReturn(Mono.error(new RuntimeException("update error")));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        assertTrue(tableflowTopic.isFailed());
        assertEquals("update error", tableflowTopic.getMetadata().getStatus().getMessage());
        assertEquals(1, tableflowTopic.getMetadata().getGeneration());
        verify(tableflowTopicRepository).create(tableflowTopic);
    }

    @Test
    void shouldMarkTableflowTopicAsFailedWithConfluentErrorDetailWhenUpdateFails() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(1)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofSuccess())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .retentionMs(172800000L)
                        .build())
                .build();

        TableflowTopicResponse tableflowTopicResponse = TableflowTopicResponse.builder()
                .id("tf-" + TOPIC_NAME)
                .spec(TableflowTopicResponse.Spec.builder()
                        .displayName(TOPIC_NAME)
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(new TableflowTopicResponse.Storage("Managed"))
                        .config(new TableflowTopicRequest.Config(
                                "604800000", new TableflowTopicRequest.ErrorHandling("SUSPEND", null)))
                        .build())
                .status(new TableflowTopicResponse.Status("RUNNING", null))
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.just(tableflowTopicResponse));
        when(confluentCloudClient.updateTableflowTopic(CLUSTER, tableflowTopic))
                .thenReturn(Mono.error(new HttpClientResponseException(
                        "Bad Request",
                        HttpResponse.badRequest(ConfluentCloudErrorResponse.builder()
                                .errors(List.of(
                                        new ConfluentCloudErrorResponse.Error("Bad Request: retention_ms is invalid")))
                                .build()))));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        assertTrue(tableflowTopic.isFailed());
        assertEquals(
                "Bad Request: retention_ms is invalid",
                tableflowTopic.getMetadata().getStatus().getMessage());
        verify(tableflowTopicRepository).create(tableflowTopic);
    }

    @Test
    void shouldMarkFailedTableflowTopicAsSuccessWhenAlreadyExists() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name(TOPIC_NAME)
                        .namespace("ns1")
                        .cluster(CLUSTER)
                        .generation(0)
                        .updateTimestamp(Date.from(INSTANT))
                        .status(Resource.Metadata.Status.ofFailed("error"))
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicResponse tableflowTopicResponse = TableflowTopicResponse.builder()
                .id("tf-" + TOPIC_NAME)
                .spec(TableflowTopicResponse.Spec.builder()
                        .displayName(TOPIC_NAME)
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(new TableflowTopicResponse.Storage("Managed"))
                        .config(new TableflowTopicRequest.Config(
                                "604800000", new TableflowTopicRequest.ErrorHandling("SUSPEND", null)))
                        .build())
                .status(new TableflowTopicResponse.Status("RUNNING", null))
                .build();

        when(managedClusterProperties.getName()).thenReturn(CLUSTER);
        when(tableflowTopicRepository.findAllForCluster(CLUSTER)).thenReturn(List.of(tableflowTopic));
        when(tableflowTopicRepository.findByName(CLUSTER, TOPIC_NAME)).thenReturn(Optional.of(tableflowTopic));
        when(confluentCloudClient.listTableflowTopics(CLUSTER)).thenReturn(Flux.just(tableflowTopicResponse));

        tableflowTopicAsyncExecutor.synchronizeTableflowTopics().block();

        assertTrue(tableflowTopic.isSuccess());
        assertEquals(1, tableflowTopic.getMetadata().getGeneration());
        verify(confluentCloudClient, never()).createTableflowTopic(any(), any());
        verify(confluentCloudClient, never()).updateTableflowTopic(any(), any());
        verify(tableflowTopicRepository).create(tableflowTopic);
    }

    static Stream<Arguments> mutableConfigurations() {
        TableflowTopicRequest.Config defaultConfig =
                new TableflowTopicRequest.Config("604800000", new TableflowTopicRequest.ErrorHandling("SUSPEND", null));
        return Stream.of(
                Arguments.of(
                        Set.of("ICEBERG"),
                        172800000L,
                        TableflowTopic.ErrorHandlingMode.SUSPEND,
                        null,
                        defaultConfig,
                        true),
                Arguments.of(
                        Set.of("ICEBERG"),
                        604800000L,
                        TableflowTopic.ErrorHandlingMode.SUSPEND,
                        null,
                        defaultConfig,
                        false),
                Arguments.of(
                        Set.of("ICEBERG"),
                        604800000L,
                        TableflowTopic.ErrorHandlingMode.SKIP,
                        null,
                        defaultConfig,
                        true),
                Arguments.of(
                        Set.of("ICEBERG"),
                        604800000L,
                        TableflowTopic.ErrorHandlingMode.LOG,
                        "ns1-dlq",
                        new TableflowTopicRequest.Config(
                                "604800000", new TableflowTopicRequest.ErrorHandling("LOG", "error_log")),
                        true),
                Arguments.of(
                        Set.of("ICEBERG"),
                        604800000L,
                        TableflowTopic.ErrorHandlingMode.SKIP,
                        "ns1-dlq",
                        new TableflowTopicRequest.Config(
                                "604800000", new TableflowTopicRequest.ErrorHandling("SKIP", null)),
                        false),
                Arguments.of(
                        Set.of("ICEBERG", "DELTA"),
                        604800000L,
                        TableflowTopic.ErrorHandlingMode.SUSPEND,
                        null,
                        defaultConfig,
                        true),
                Arguments.of(
                        Set.of("iceberg"),
                        604800000L,
                        TableflowTopic.ErrorHandlingMode.SUSPEND,
                        null,
                        defaultConfig,
                        false));
    }
}
