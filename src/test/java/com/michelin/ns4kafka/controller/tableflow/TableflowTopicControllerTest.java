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
package com.michelin.ns4kafka.controller.tableflow;

import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowClusterConfiguration;
import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidTableflowValueSchema;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.AuditLog;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.model.Topic;
import com.michelin.ns4kafka.security.ResourceBasedSecurityRule;
import com.michelin.ns4kafka.service.NamespaceService;
import com.michelin.ns4kafka.service.TableflowTopicService;
import com.michelin.ns4kafka.service.TopicService;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import com.michelin.ns4kafka.validation.FieldValidationException;
import com.michelin.ns4kafka.validation.ResourceValidator;
import com.michelin.ns4kafka.validation.TableflowTopicValidator;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import io.micronaut.security.utils.SecurityService;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class TableflowTopicControllerTest {
    @Mock
    NamespaceService namespaceService;

    @Mock
    TopicService topicService;

    @Mock
    TableflowTopicService tableflowTopicService;

    @Mock
    ApplicationEventPublisher<AuditLog> applicationEventPublisher;

    @Mock
    SecurityService securityService;

    @InjectMocks
    TableflowTopicController tableflowTopicController;

    @Test
    void shouldCreateTableflowTopic() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(
                        Resource.Metadata.builder().name("orders").generation(1).build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.findByName(ns, "orders")).thenReturn(Optional.empty());
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(List.of()));
        when(tableflowTopicService.create(request)).thenReturn(request);
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeNextWith(response -> {
                    TableflowTopic actual = response.body();
                    assertNotNull(actual);
                    assertEquals("created", response.header("X-Ns4kafka-Result"));
                    assertEquals("orders", actual.getMetadata().getName());
                    assertTrue(actual.isPending());
                })
                .verifyComplete();
    }

    @Test
    void shouldUpdateTableflowTopic() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(
                        Resource.Metadata.builder().name("orders").generation(1).build())
                .build();
        TableflowTopic existing = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("orders")
                        .status(Resource.Metadata.Status.ofSuccess())
                        .build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .retentionMs(172800000L)
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.findByName(ns, "orders")).thenReturn(Optional.of(existing));
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(List.of()));
        when(tableflowTopicService.create(request)).thenReturn(request);
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeNextWith(response -> {
                    TableflowTopic actual = response.body();
                    assertNotNull(actual);
                    assertEquals("changed", response.header("X-Ns4kafka-Result"));
                    assertEquals("orders", actual.getMetadata().getName());
                    assertEquals(172800000L, actual.getSpec().getRetentionMs());
                    assertTrue(actual.isPending());
                })
                .verifyComplete();
    }

    @Test
    void shouldCreateTableflowTopicInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(
                        Resource.Metadata.builder().name("orders").generation(1).build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.findByName(ns, "orders")).thenReturn(Optional.empty());
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(List.of()));

        StepVerifier.create(tableflowTopicController.apply("test", request, true))
                .consumeNextWith(response -> assertEquals("created", response.header("X-Ns4kafka-Result")))
                .verifyComplete();

        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldCreateTableflowTopicWithValidationWarnings() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of("tableFormats", (_, _) -> {
                                    throw new FieldValidationException("Prefer Iceberg", true);
                                }))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(
                        Resource.Metadata.builder().name("orders").generation(1).build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("DELTA"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(List.of()));
        when(tableflowTopicService.create(request)).thenReturn(request);
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeNextWith(response -> {
                    assertEquals(HttpStatus.OK, response.getStatus());
                    TableflowTopic actual = response.body();
                    assertNotNull(actual);
                    assertEquals("Prefer Iceberg", response.getHeaders().get("X-Ns4kafka-Warnings"));
                    assertEquals(Set.of("DELTA"), actual.getSpec().getTableFormats());
                })
                .verifyComplete();

        verify(tableflowTopicService).create(request);
    }

    @Test
    void shouldNotFailWhenCreatingTableflowTopicWithNoValidator() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("user").build())
                .build();
        Topic topic = Topic.builder()
                .metadata(
                        Resource.Metadata.builder().name("orders").generation(1).build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(List.of()));

        StepVerifier.create(tableflowTopicController.apply("test", request, true))
                .consumeNextWith(response -> assertEquals(HttpStatus.OK, response.getStatus()))
                .verifyComplete();

        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldNotCreateTableflowTopicWhenNotOwner() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("other.orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "other.orders")).thenReturn(false);

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertTrue(((ResourceValidationException) error)
                            .getValidationErrors().stream()
                                    .anyMatch(message -> message.contains("namespace is not owner of the resource")));
                })
                .verify();

        verify(tableflowTopicService, never()).validateSchemas(any());
        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldNotCreateTableflowTopicWhenTableflowTopicIsInvalid() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(tableflowTopicService.validateTableflowTopic(any(), eq(request))).thenReturn(List.of("Invalid retention"));

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertTrue(((ResourceValidationException) error)
                            .getValidationErrors()
                            .contains("Invalid retention"));
                })
                .verify();

        verify(tableflowTopicService, never()).validateSchemas(any());
        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldNotCreateTableflowTopicWithAllValidationErrors() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("DELTA"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(tableflowTopicService.validateConfiguration(ns, "orders"))
                .thenReturn(List.of("Invalid \"orders\": the cluster is not configured to use Tableflow."));
        when(tableflowTopicService.validateTableflowTopic(ns, request))
                .thenReturn(
                        List.of("Invalid value \"orders\" for field \"name\": a topic with the same name must exist."));

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    List<String> validationErrors = ((ResourceValidationException) error).getValidationErrors();
                    assertEquals(3, validationErrors.size());
                    assertTrue(validationErrors.stream().anyMatch(message -> message.contains("tableFormats")));
                    assertTrue(validationErrors.contains(
                            "Invalid \"orders\": the cluster is not configured to use Tableflow."));
                    assertTrue(validationErrors.contains(
                            "Invalid value \"orders\" for field \"name\": a topic with the same name must exist."));
                })
                .verify();

        verify(tableflowTopicService, never()).validateSchemas(any());
        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldNotCreateTableflowTopicWhenValueSchemaIsMissing() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();
        List<String> errors = List.of(invalidTableflowValueSchema("orders-value"));

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(errors));

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(errors, ((ResourceValidationException) error).getValidationErrors());
                })
                .verify();

        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldNotCreateTableflowTopicWhenSchemaRegistryFails() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.validateSchemas(topic))
                .thenReturn(Mono.error(new HttpStatusException(HttpStatus.BAD_GATEWAY, "Schema Registry unavailable")));

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> assertEquals(HttpStatusException.class, error.getClass()))
                .verify();

        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldNotSendAuditLogWhenCreationFails() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        Topic topic = Topic.builder()
                .metadata(
                        Resource.Metadata.builder().name("orders").generation(1).build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(topicService.findByName(ns, "orders")).thenReturn(Optional.of(topic));
        when(tableflowTopicService.validateSchemas(topic)).thenReturn(Mono.just(List.of()));
        when(tableflowTopicService.create(any()))
                .thenThrow(new HttpStatusException(HttpStatus.BAD_GATEWAY, "Storage unavailable"));

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> assertEquals(HttpStatusException.class, error.getClass()))
                .verify();

        verify(applicationEventPublisher, never()).publishEvent(any(AuditLog.class));
    }

    @Test
    void shouldNotUpdateTableflowTopicWhenImmutableFieldsChange() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
                        .build())
                .build();
        TableflowTopic stored = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("DELTA"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();
        TableflowTopic request = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(topicService.isNamespaceOwnerOfTopic("test", "orders")).thenReturn(true);
        when(tableflowTopicService.findByName(ns, "orders")).thenReturn(Optional.of(stored));
        when(tableflowTopicService.validateTableflowTopicUpdate(stored, request))
                .thenReturn(List.of("Immutable error"));

        StepVerifier.create(tableflowTopicController.apply("test", request, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            List.of("Immutable error"), ((ResourceValidationException) error).getValidationErrors());
                })
                .verify();

        verify(tableflowTopicService, never()).validateSchemas(any());
        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldListTableflowTopics() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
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

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.findByWildcardNameWithStatus(ns, "*")).thenReturn(Flux.just(tableflowTopic));

        StepVerifier.create(tableflowTopicController.list("test", "*"))
                .expectNext(tableflowTopic)
                .verifyComplete();
    }

    @Test
    void shouldImportTableflowTopics() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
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

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.listUnsynchronizedTableflowTopicsByWildcardName(ns, "*"))
                .thenReturn(Flux.just(tableflowTopic));
        when(tableflowTopicService.create(tableflowTopic)).thenReturn(tableflowTopic);
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);

        StepVerifier.create(tableflowTopicController.importResources("test", "*", false))
                .consumeNextWith(imported -> {
                    assertEquals(List.of(tableflowTopic), imported);
                    assertEquals("cloud", tableflowTopic.getMetadata().getCluster());
                    assertEquals("test", tableflowTopic.getMetadata().getNamespace());
                    assertEquals(1, tableflowTopic.getMetadata().getGeneration());
                    assertEquals(
                            Resource.Metadata.Phase.SUCCESS,
                            tableflowTopic.getMetadata().getStatus().getPhase());
                })
                .verifyComplete();

        verify(tableflowTopicService).create(tableflowTopic);
    }

    @Test
    void shouldImportTableflowTopicsInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("user")
                        .tableflowTopicValidator(TableflowTopicValidator.builder()
                                .validationConstraints(Map.of(
                                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                                .build())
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

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.listUnsynchronizedTableflowTopicsByWildcardName(ns, "orders"))
                .thenReturn(Flux.just(tableflowTopic));

        StepVerifier.create(tableflowTopicController.importResources("test", "orders", true))
                .expectNext(List.of(tableflowTopic))
                .verifyComplete();

        verify(tableflowTopicService, never()).create(any());
    }

    @Test
    void shouldDeleteTableflowTopics() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .build();
        TableflowTopic orders = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .build())
                .build();
        TableflowTopic ordersV2 = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders-v2").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.validateConfiguration(ns, "orders*")).thenReturn(List.of());
        when(tableflowTopicService.findByWildcardName(ns, "orders*")).thenReturn(List.of(orders, ordersV2));
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);

        HttpResponse<List<TableflowTopic>> response = tableflowTopicController.delete("test", "orders*", false);

        assertEquals(HttpStatus.OK, response.getStatus());
        assertEquals(List.of(orders, ordersV2), response.body());
        verify(tableflowTopicService).delete(orders);
        verify(tableflowTopicService).delete(ordersV2);
        verify(applicationEventPublisher, times(2)).publishEvent(any());
    }

    @Test
    void shouldDeleteTableflowTopicsInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .build();
        TableflowTopic tableflowTopic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.validateConfiguration(ns, "orders")).thenReturn(List.of());
        when(tableflowTopicService.findByWildcardName(ns, "orders")).thenReturn(List.of(tableflowTopic));

        HttpResponse<List<TableflowTopic>> response = tableflowTopicController.delete("test", "orders", true);

        assertEquals(HttpStatus.OK, response.getStatus());
        assertEquals(List.of(tableflowTopic), response.body());
        verify(tableflowTopicService, never()).delete(any());
        verifyNoInteractions(applicationEventPublisher);
    }

    @Test
    void shouldNotDeleteTableflowTopicsWhenNotFound() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.validateConfiguration(ns, "orders")).thenReturn(List.of());
        when(tableflowTopicService.findByWildcardName(ns, "orders")).thenReturn(List.of());

        HttpResponse<List<TableflowTopic>> response = tableflowTopicController.delete("test", "orders", false);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatus());
        verify(tableflowTopicService, never()).delete(any());
        verifyNoInteractions(applicationEventPublisher);
    }

    @Test
    void shouldNotDeleteTableflowTopicsWhenClusterDoesNotManageTableflow() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("cloud")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(tableflowTopicService.validateConfiguration(ns, "orders"))
                .thenReturn(List.of(invalidTableflowClusterConfiguration("orders")));

        ResourceValidationException exception = assertThrows(
                ResourceValidationException.class, () -> tableflowTopicController.delete("test", "orders", false));

        assertEquals(List.of(invalidTableflowClusterConfiguration("orders")), exception.getValidationErrors());
        verify(tableflowTopicService, never()).findByWildcardName(any(), any());
        verify(tableflowTopicService, never()).delete(any());
    }
}
