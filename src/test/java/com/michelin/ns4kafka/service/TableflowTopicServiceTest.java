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
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowDeltaWithManagedStorage;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowErrorTopic;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowErrorTopicRequired;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowSourceTopic;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowValueSchema;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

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
import com.michelin.ns4kafka.service.client.schema.entities.SchemaResponse;
import com.michelin.ns4kafka.service.executor.TableflowTopicAsyncExecutor;
import io.micronaut.context.ApplicationContext;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.inject.qualifiers.Qualifiers;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@ExtendWith(MockitoExtension.class)
class TableflowTopicServiceTest {
    @Mock
    AclService aclService;

    @Mock
    TopicService topicService;

    @Mock
    ConfluentCloudClient confluentCloudClient;

    @Mock
    TableflowTopicRepository tableflowTopicRepository;

    @Mock
    ApplicationContext applicationContext;

    @Mock
    TableflowTopicAsyncExecutor tableflowTopicAsyncExecutor;

    @Mock
    SchemaRegistryClient schemaRegistryClient;

    @Mock
    List<ManagedClusterProperties> managedClusterProperties;

    @InjectMocks
    TableflowTopicService tableflowTopicService;

    @Test
    void shouldValidateSchemas() {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();

        when(schemaRegistryClient.getSubject("cloud", "orders-value", "latest"))
                .thenReturn(
                        Mono.just(SchemaResponse.builder().schema("\"string\"").build()));

        assertEquals(List.of(), tableflowTopicService.validateSchemas(topic).block());
    }

    @Test
    void shouldNotValidateSchemasWhenValueSchemaIsMissing() {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();

        when(schemaRegistryClient.getSubject("cloud", "orders-value", "latest")).thenReturn(Mono.empty());

        assertEquals(
                List.of(invalidTableflowValueSchema("orders-value")),
                tableflowTopicService.validateSchemas(topic).block());
    }

    @Test
    void shouldNotValidateSchemasWhenValueSchemaIsBlank() {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();

        when(schemaRegistryClient.getSubject("cloud", "orders-value", "latest"))
                .thenReturn(Mono.just(SchemaResponse.builder().schema(" ").build()));

        assertEquals(
                List.of(invalidTableflowValueSchema("orders-value")),
                tableflowTopicService.validateSchemas(topic).block());
    }

    @Test
    void shouldPropagateSchemaRegistryFailures() {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();

        HttpClientResponseException exception = new HttpClientResponseException(
                "Schema Registry unavailable", HttpResponse.status(HttpStatus.INTERNAL_SERVER_ERROR));

        when(schemaRegistryClient.getSubject("cloud", "orders-value", "latest")).thenReturn(Mono.error(exception));

        Mono<List<String>> errors = tableflowTopicService.validateSchemas(topic);

        assertEquals(exception, assertThrows(HttpClientResponseException.class, errors::block));
    }

    @Test
    void shouldCreateTableflowTopic() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();

        when(tableflowTopicRepository.create(tableflowTopic)).thenReturn(tableflowTopic);

        assertEquals(tableflowTopic, tableflowTopicService.create(tableflowTopic));
    }

    @Test
    void shouldFindByWildcardNameWithStatus() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic salesOrders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.orders")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic salesPendingOrders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.pending-orders")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic otherOrders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("other.orders")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic salesInvoices = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.invoices")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopicResponse salesOrdersResponse = new TableflowTopicResponse(
                "tft-sales.orders",
                new TableflowTopicResponse.Spec(
                        "sales.orders",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                new TableflowTopicResponse.Status("FAILED", "Invalid record"));

        TableflowTopicResponse otherOrdersResponse = new TableflowTopicResponse(
                "tft-other.orders",
                new TableflowTopicResponse.Spec(
                        "other.orders",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                new TableflowTopicResponse.Status("FAILED", "Invalid record"));

        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-test");
        confluentCloud.setEnvironmentId("env-test");
        confluentCloud.setBasicAuthUsername("shared-key");
        confluentCloud.setBasicAuthPassword("shared-secret");

        ManagedClusterProperties cluster =
                new ManagedClusterProperties("cloud", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);
        cluster.setConfluentCloud(confluentCloud);
        cluster.setManageTableflow(true);

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder().build());

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(tableflowTopicRepository.findAllForCluster("cloud"))
                .thenReturn(List.of(otherOrders, salesOrders, salesPendingOrders, salesInvoices));
        when(aclService.isResourceCoveredByAcls(acls, "other.orders")).thenReturn(false);
        when(aclService.isResourceCoveredByAcls(acls, "sales.orders")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "sales.pending-orders")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "sales.invoices")).thenReturn(true);
        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));
        when(confluentCloudClient.listTableflowTopics("cloud"))
                .thenReturn(Flux.just(otherOrdersResponse, salesOrdersResponse));

        List<TableflowTopic> actual = tableflowTopicService
                .findByWildcardNameWithStatus(ns, "*orders")
                .collectList()
                .block();

        assertNotNull(actual);
        assertEquals(List.of(salesOrders, salesPendingOrders), actual);
        assertEquals("tft-sales.orders", actual.getFirst().getStatus().getId());
        assertEquals("FAILED", actual.getFirst().getStatus().getState().getPhase());
        assertEquals("Invalid record", actual.getFirst().getStatus().getState().getErrorMessage());
        assertNull(actual.get(1).getStatus());
        assertNull(salesOrders.getStatus());
    }

    @Test
    void shouldFindByWildcardNameWithStatusWhenConfluentIsUnavailable() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic salesOrders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.orders")
                        .cluster("cloud")
                        .build())
                .build();

        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-test");
        confluentCloud.setEnvironmentId("env-test");
        confluentCloud.setBasicAuthUsername("shared-key");
        confluentCloud.setBasicAuthPassword("shared-secret");

        ManagedClusterProperties cluster =
                new ManagedClusterProperties("cloud", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);
        cluster.setConfluentCloud(confluentCloud);
        cluster.setManageTableflow(true);

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder().build());

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(tableflowTopicRepository.findAllForCluster("cloud")).thenReturn(List.of(salesOrders));
        when(aclService.isResourceCoveredByAcls(acls, "sales.orders")).thenReturn(true);
        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));
        when(confluentCloudClient.listTableflowTopics("cloud"))
                .thenReturn(Flux.error(new IllegalStateException("Confluent unavailable")));

        List<TableflowTopic> actual = tableflowTopicService
                .findByWildcardNameWithStatus(ns, "*")
                .collectList()
                .block();

        assertNotNull(actual);
        assertEquals(List.of(salesOrders), actual);
        assertNull(actual.getFirst().getStatus());
    }

    @Test
    void shouldFindByWildcardNameWithStatusWhenClusterDoesNotManageTableflow() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic salesOrders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.orders")
                        .cluster("cloud")
                        .build())
                .build();

        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-test");
        confluentCloud.setEnvironmentId("env-test");
        confluentCloud.setBasicAuthUsername("shared-key");
        confluentCloud.setBasicAuthPassword("shared-secret");

        ManagedClusterProperties cluster =
                new ManagedClusterProperties("cloud", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);
        cluster.setConfluentCloud(confluentCloud);
        cluster.setManageTableflow(false);

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder().build());

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(tableflowTopicRepository.findAllForCluster("cloud")).thenReturn(List.of(salesOrders));
        when(aclService.isResourceCoveredByAcls(acls, "sales.orders")).thenReturn(true);
        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));

        assertEquals(
                List.of(salesOrders),
                tableflowTopicService
                        .findByWildcardNameWithStatus(ns, "*")
                        .collectList()
                        .block());
        verifyNoInteractions(confluentCloudClient);
    }

    @Test
    void shouldListUnsynchronizedTableflowTopicsByWildcardName() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic salesOrders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.orders")
                        .cluster("cloud")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.pending-orders")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopicResponse otherOrdersResponse = new TableflowTopicResponse(
                "tft-other.orders",
                new TableflowTopicResponse.Spec(
                        "other.orders",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                null);

        TableflowTopicResponse salesOrdersResponse = new TableflowTopicResponse(
                "tft-sales.orders",
                new TableflowTopicResponse.Spec(
                        "sales.orders",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                null);

        TableflowTopicResponse salesPendingOrdersResponse = new TableflowTopicResponse(
                "tft-sales.pending-orders",
                new TableflowTopicResponse.Spec(
                        "sales.pending-orders",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                null);

        TableflowTopicResponse salesUnknownOrdersResponse = new TableflowTopicResponse(
                "tft-sales.unknown-orders",
                new TableflowTopicResponse.Spec(
                        "sales.unknown-orders",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                null);

        TableflowTopicResponse salesInvoicesResponse = new TableflowTopicResponse(
                "tft-sales.invoices",
                new TableflowTopicResponse.Spec(
                        "sales.invoices",
                        Set.of("ICEBERG"),
                        new TableflowTopicResponse.Storage("Managed"),
                        new TableflowTopicRequest.Config(
                                "172800000", new TableflowTopicRequest.ErrorHandling("LOG", "sales.errors"))),
                null);

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder().build());

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(confluentCloudClient.listTableflowTopics("cloud"))
                .thenReturn(Flux.just(
                        otherOrdersResponse,
                        salesOrdersResponse,
                        salesPendingOrdersResponse,
                        salesUnknownOrdersResponse,
                        salesInvoicesResponse,
                        new TableflowTopicResponse("tft-no-spec", null, null)));
        when(aclService.isResourceCoveredByAcls(acls, "other.orders")).thenReturn(false);
        when(aclService.isResourceCoveredByAcls(acls, "sales.orders")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "sales.pending-orders")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "sales.unknown-orders")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "sales.invoices")).thenReturn(true);
        when(tableflowTopicRepository.findByName("cloud", "sales.orders")).thenReturn(Optional.of(salesOrders));
        when(tableflowTopicRepository.findByName("cloud", "sales.pending-orders"))
                .thenReturn(Optional.empty());
        when(tableflowTopicRepository.findByName("cloud", "sales.unknown-orders"))
                .thenReturn(Optional.empty());
        when(topicService.findByName(ns, "sales.pending-orders")).thenReturn(Optional.of(topic));
        when(topicService.findByName(ns, "sales.unknown-orders")).thenReturn(Optional.empty());

        List<TableflowTopic> actual = tableflowTopicService
                .listUnsynchronizedTableflowTopicsByWildcardName(ns, "*orders")
                .collectList()
                .block();

        assertNotNull(actual);
        assertEquals(1, actual.size());
        assertEquals("sales.pending-orders", actual.getFirst().getMetadata().getName());
        assertEquals(Set.of("ICEBERG"), actual.getFirst().getSpec().getTableFormats());
        assertEquals("Managed", actual.getFirst().getSpec().getStorage().getKind());
        assertEquals(172800000L, actual.getFirst().getSpec().getRetentionMs());
        assertEquals(
                TableflowTopic.ErrorHandlingMode.LOG,
                actual.getFirst().getSpec().getErrorHandlingMode());
        assertEquals("sales.errors", actual.getFirst().getSpec().getErrorTopic());
        verify(tableflowTopicRepository, never()).findByName("cloud", "sales.invoices");
    }

    @Test
    void shouldValidateConfiguration() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-test");
        confluentCloud.setEnvironmentId("env-test");
        confluentCloud.setBasicAuthUsername("shared-key");
        confluentCloud.setBasicAuthPassword("shared-secret");

        ManagedClusterProperties cluster =
                new ManagedClusterProperties("cloud", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);
        cluster.setConfluentCloud(confluentCloud);
        cluster.setManageTableflow(true);

        ManagedClusterProperties otherCluster =
                new ManagedClusterProperties("other", ManagedClusterProperties.KafkaProvider.SELF_MANAGED);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(otherCluster, cluster));

        assertTrue(tableflowTopicService.validateConfiguration(ns, "orders").isEmpty());
    }

    @Test
    void shouldNotValidateConfigurationWhenClusterIsUnknown() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        ManagedClusterProperties otherCluster =
                new ManagedClusterProperties("other", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(otherCluster));

        assertEquals(
                List.of("Invalid \"orders\": the cluster is not configured to use Tableflow."),
                tableflowTopicService.validateConfiguration(ns, "orders"));
    }

    @Test
    void shouldNotValidateConfigurationWhenClusterDoesNotManageTableflow() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-test");
        confluentCloud.setEnvironmentId("env-test");
        confluentCloud.setBasicAuthUsername("shared-key");
        confluentCloud.setBasicAuthPassword("shared-secret");

        ManagedClusterProperties cluster =
                new ManagedClusterProperties("cloud", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);
        cluster.setConfluentCloud(confluentCloud);
        cluster.setManageTableflow(false);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));

        assertEquals(
                List.of("Invalid \"orders\": the cluster is not configured to use Tableflow."),
                tableflowTopicService.validateConfiguration(ns, "orders"));
    }

    @Test
    void shouldValidateTableflowTopic() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales.errors")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .retentionMs(86400000L)
                        .errorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG)
                        .errorTopic("sales.errors")
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        when(topicService.isNamespaceOwnerOfTopic("sales", "sales.errors")).thenReturn(true);
        when(topicService.findByName(ns, "sales.errors")).thenReturn(Optional.of(topic));

        assertTrue(
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic).isEmpty());
    }

    @Test
    void shouldValidateTableflowTopicWithDeltaFormatAndByosStorage() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("DELTA"))
                        .storage(TableflowTopic.Storage.builder().kind("BYOS").build())
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        assertTrue(
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic).isEmpty());
    }

    @Test
    void shouldNotValidateTableflowTopicWhenRetentionIsTooLow() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .retentionMs(86399999L)
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        assertEquals(
                List.of(invalidFieldValidationAtLeast("retentionMs", "86399999", 86400000L)),
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic));
    }

    @Test
    void shouldNotValidateTableflowTopicWhenDeltaFormatWithManagedStorage() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("delta"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("MANAGED").build())
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        assertEquals(
                List.of(invalidTableflowDeltaWithManagedStorage()),
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic));
    }

    @Test
    void shouldNotValidateTableflowTopicWhenErrorTopicIsBlank() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .errorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG)
                        .errorTopic(" ")
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        assertEquals(
                List.of(invalidTableflowErrorTopicRequired()),
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic));
    }

    @Test
    void shouldNotValidateTableflowTopicWhenErrorTopicIsNotOwned() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .errorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG)
                        .errorTopic("other.errors")
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        when(topicService.isNamespaceOwnerOfTopic("sales", "other.errors")).thenReturn(false);

        assertEquals(
                List.of(invalidOwner("errorTopic", "other.errors")),
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic));
    }

    @Test
    void shouldNotValidateTableflowTopicWhenErrorTopicDoesNotExist() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .errorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG)
                        .errorTopic("sales.errors")
                        .build())
                .build();

        when(topicService.findByName(ns, "orders"))
                .thenReturn(Optional.of(Topic.builder().build()));
        when(topicService.isNamespaceOwnerOfTopic("sales", "sales.errors")).thenReturn(true);
        when(topicService.findByName(ns, "sales.errors")).thenReturn(Optional.empty());

        assertEquals(
                List.of(invalidTableflowErrorTopic("sales.errors")),
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic));
    }

    @Test
    void shouldNotValidateTableflowTopicWhenSourceTopicDoesNotExist() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("sales")
                        .cluster("cloud")
                        .build())
                .build();

        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(topicService.findByName(ns, "orders")).thenReturn(Optional.empty());

        assertEquals(
                List.of(invalidTableflowSourceTopic("orders")),
                tableflowTopicService.validateTableflowTopic(ns, tableflowTopic));
    }

    @Test
    void shouldValidateTableflowTopicUpdate() {
        TableflowTopic existing = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopic updated = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG", "DELTA"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        assertTrue(tableflowTopicService
                .validateTableflowTopicUpdate(existing, updated)
                .isEmpty());
    }

    @Test
    void shouldNotValidateTableflowTopicUpdateWhenStorageChanges() {
        TableflowTopic existing = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopic updated = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("DELTA"))
                        .storage(TableflowTopic.Storage.builder().kind("BYOS").build())
                        .build())
                .build();

        assertEquals(
                List.of(invalidImmutableValue("storage.kind", "BYOS")),
                tableflowTopicService.validateTableflowTopicUpdate(existing, updated));
    }

    @Test
    void shouldDeleteTableflowTopicBeforeDisablingTableflow() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();

        when(applicationContext.getBean(TableflowTopicAsyncExecutor.class, Qualifiers.byName("cloud")))
                .thenReturn(tableflowTopicAsyncExecutor);

        tableflowTopicService.delete(tableflowTopic);

        InOrder inOrder = inOrder(tableflowTopicRepository, tableflowTopicAsyncExecutor);
        inOrder.verify(tableflowTopicRepository).delete(tableflowTopic);
        inOrder.verify(tableflowTopicAsyncExecutor).deleteTableflowTopic(tableflowTopic);
        verify(tableflowTopicRepository, never()).create(tableflowTopic);
    }

    @Test
    void shouldRestoreTableflowTopicWhenTableflowCannotBeDisabled() {
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .cluster("cloud")
                        .build())
                .build();
        HttpClientResponseException error = new HttpClientResponseException("Error", HttpResponse.serverError());

        when(applicationContext.getBean(TableflowTopicAsyncExecutor.class, Qualifiers.byName("cloud")))
                .thenReturn(tableflowTopicAsyncExecutor);
        doThrow(error).when(tableflowTopicAsyncExecutor).deleteTableflowTopic(tableflowTopic);

        assertEquals(
                error,
                assertThrows(HttpClientResponseException.class, () -> tableflowTopicService.delete(tableflowTopic)));

        InOrder inOrder = inOrder(tableflowTopicRepository, tableflowTopicAsyncExecutor);
        inOrder.verify(tableflowTopicRepository).delete(tableflowTopic);
        inOrder.verify(tableflowTopicAsyncExecutor).deleteTableflowTopic(tableflowTopic);
        inOrder.verify(tableflowTopicRepository).create(tableflowTopic);
    }
}
