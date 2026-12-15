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
package com.michelin.ns4kafka.controller.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.AuditLog;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.connect.ChangeConnectorState;
import com.michelin.ns4kafka.model.connect.Connector;
import com.michelin.ns4kafka.model.connect.ConnectorOffsetResponse;
import com.michelin.ns4kafka.model.connect.ConnectorOperation;
import com.michelin.ns4kafka.security.ResourceBasedSecurityRule;
import com.michelin.ns4kafka.service.ConnectorService;
import com.michelin.ns4kafka.service.NamespaceService;
import com.michelin.ns4kafka.service.ResourceQuotaService;
import com.michelin.ns4kafka.service.client.connect.entities.ConnectorOffsetsResponse;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import com.michelin.ns4kafka.validation.ValidationResult;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.security.utils.SecurityService;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class ConnectorControllerTest {
    @Mock
    ConnectorService connectorService;

    @Mock
    NamespaceService namespaceService;

    @Mock
    ApplicationEventPublisher<AuditLog> applicationEventPublisher;

    @Mock
    SecurityService securityService;

    @InjectMocks
    ConnectorController connectorController;

    @Mock
    ResourceQuotaService resourceQuotaService;

    @Test
    void shouldListConnectorsWhenEmpty() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByWildcardName(ns, "*")).thenReturn(List.of());

        assertTrue(connectorController.list("test", "*").isEmpty());
    }

    @Test
    void shouldListConnectorsWithWildcard() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();
        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByWildcardName(ns, "*")).thenReturn(List.of(connector1, connector2));

        assertEquals(List.of(connector1, connector2), connectorController.list("test", "*"));
    }

    @Test
    void shouldListConnectorWithNameParameter() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByWildcardName(ns, "connect1")).thenReturn(List.of(connector));

        assertEquals(List.of(connector), connectorController.list("test", "connect1"));
    }

    @Test
    @SuppressWarnings("deprecation")
    void shouldGetConnectorWhenEmpty() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByName(ns, "missing")).thenReturn(Optional.empty());

        Optional<Connector> actual = connectorController.get("test", "missing");
        assertTrue(actual.isEmpty());
    }

    @Test
    @SuppressWarnings("deprecation")
    void shouldGetConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByName(ns, "connect1"))
                .thenReturn(Optional.of(Connector.builder()
                        .metadata(Resource.Metadata.builder().name("connect1").build())
                        .build()));

        Optional<Connector> actual = connectorController.get("test", "connect1");
        assertTrue(actual.isPresent());
        assertEquals("connect1", actual.get().getMetadata().getName());
    }

    @Test
    void shouldListConnectorOffsets() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        List<ConnectorOffsetResponse> expected = List.of(ConnectorOffsetResponse.builder()
                .spec(ConnectorOffsetResponse.ConnectorOffsetResponseSpec.builder()
                        .topic("topic-a")
                        .partition(0)
                        .offset(42L)
                        .build())
                .build());

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.listOffsets(ns, connector)).thenReturn(Mono.just(expected));

        StepVerifier.create(connectorController.listOffsets("test", "connect1"))
                .expectNext(expected)
                .verifyComplete();
    }

    @Test
    void shouldNotListConnectorOffsetsWhenNotFound() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.empty());

        StepVerifier.create(connectorController.listOffsets("test", "connect1")).verifyComplete();

        verify(connectorService, never()).listOffsets(any(), any());
    }

    @Test
    @SuppressWarnings("deprecation")
    void shouldNotDeleteConnectorWhenNotOwned() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(false);

        StepVerifier.create(connectorController.delete("test", "connect1", false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Invalid value \"connect1\" for field \"name\": namespace is not owner of the resource.",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    @SuppressWarnings("deprecation")
    void shouldDeleteConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();
        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.delete(ns, connector, false)).thenReturn(Mono.just(HttpResponse.noContent()));
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);
        doNothing().when(applicationEventPublisher).publishEvent(any());

        StepVerifier.create(connectorController.delete("test", "connect1", false))
                .consumeNextWith(response -> assertEquals(HttpStatus.NO_CONTENT, response.getStatus()))
                .verifyComplete();

        verify(connectorService).delete(ns, connector, false);
    }

    @Test
    @SuppressWarnings("deprecation")
    void shouldDeleteConnectorInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);

        StepVerifier.create(connectorController.delete("test", "connect1", true))
                .consumeNextWith(response -> assertEquals(HttpStatus.NO_CONTENT, response.getStatus()))
                .verifyComplete();

        verify(connectorService, never()).delete(any(), any(), anyBoolean());
    }

    @Test
    @SuppressWarnings("deprecation")
    void shouldNotDeleteConnectorWhenNotFound() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.empty());
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);

        StepVerifier.create(connectorController.delete("test", "connect1", true))
                .consumeNextWith(response -> assertEquals(HttpStatus.NOT_FOUND, response.getStatus()))
                .verifyComplete();

        verify(connectorService, never()).delete(any(), any(), anyBoolean());
    }

    @Test
    void shouldDeleteConnectors() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();
        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect2")).thenReturn(true);
        when(connectorService.findByWildcardName(ns, "connect*")).thenReturn(List.of(connector1, connector2));
        when(connectorService.delete(ns, connector1, false)).thenReturn(Mono.just(HttpResponse.noContent()));
        when(connectorService.delete(ns, connector2, false)).thenReturn(Mono.just(HttpResponse.noContent()));
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);
        doNothing().when(applicationEventPublisher).publishEvent(any());

        StepVerifier.create(connectorController.delete("test", "connect*", false, false))
                .consumeNextWith(response -> assertEquals(HttpStatus.OK, response.getStatus()))
                .verifyComplete();

        verify(connectorService).delete(ns, connector1, false);
        verify(connectorService).delete(ns, connector2, false);
    }

    @Test
    void shouldForceDeleteConnectors() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();
        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();
        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect2")).thenReturn(true);
        when(connectorService.findByWildcardName(ns, "connect*")).thenReturn(List.of(connector1, connector2));
        when(connectorService.delete(ns, connector1, true)).thenReturn(Mono.just(HttpResponse.noContent()));
        when(connectorService.delete(ns, connector2, true)).thenReturn(Mono.just(HttpResponse.noContent()));
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);
        doNothing().when(applicationEventPublisher).publishEvent(any());

        StepVerifier.create(connectorController.delete("test", "connect*", false, true))
                .consumeNextWith(response -> assertEquals(HttpStatus.OK, response.getStatus()))
                .verifyComplete();

        verify(connectorService).delete(ns, connector1, true);
        verify(connectorService).delete(ns, connector2, true);
    }

    @Test
    void shouldNotDeleteConnectorsWhenNotFound() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByWildcardName(ns, "connect*")).thenReturn(List.of());

        StepVerifier.create(connectorController.delete("test", "connect*", true, false))
                .consumeNextWith(response -> assertEquals(HttpStatus.NOT_FOUND, response.getStatus()))
                .verifyComplete();

        verify(connectorService, never()).delete(any(), any(), anyBoolean());
    }

    @Test
    void shouldDeleteConnectorsInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.findByWildcardName(ns, "connect*")).thenReturn(List.of(connector1, connector2));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect2")).thenReturn(true);

        StepVerifier.create(connectorController.delete("test", "connect*", true, false))
                .consumeNextWith(response -> assertEquals(HttpStatus.OK, response.getStatus()))
                .verifyComplete();

        verify(connectorService, never()).delete(any(), any(), anyBoolean());
    }

    @Test
    void shouldNotDeleteConnectorsWhenNotOwner() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();

        when(connectorService.findByWildcardName(ns, "connect*")).thenReturn(List.of(connector1, connector2));

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(false);
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect2")).thenReturn(true);

        StepVerifier.create(connectorController.delete("test", "connect*", false, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Invalid value \"connect1\" for field \"name\": namespace is not owner of the resource.",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldNotCreateConnectorWhenNotOwner() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(false);

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Invalid value \"connect1\" for field \"name\": namespace is not owner of the resource.",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldNotCreateConnectorWhenNotValidatedLocally() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector))
                .thenReturn(Mono.just(new ValidationResult(List.of("Local Validation Error 1"), List.of())));

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Local Validation Error 1",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldNotCreateConnectorWhenNotValidatedRemotely() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector))
                .thenReturn(Mono.just(List.of("Remote Validation Error 1")));

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Remote Validation Error 1",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldCreateConnector() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Connector expected = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .build())
                .status(Connector.ConnectorStatus.builder()
                        .state(Connector.TaskState.UNASSIGNED)
                        .build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));
        when(resourceQuotaService.validateConnectorQuota(any())).thenReturn(List.of());
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);
        doNothing().when(applicationEventPublisher).publishEvent(any());
        when(connectorService.create(connector)).thenReturn(expected);

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeNextWith(response -> {
                    assertEquals("created", response.header("X-Ns4kafka-Result"));
                    assertTrue(response.getBody().isPresent());
                    assertEquals(
                            expected.getStatus().getState(),
                            response.getBody().get().getStatus().getState());
                })
                .verifyComplete();
    }

    @Test
    void shouldNotCreateConnectorWhenQuotaValidationFails() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));
        when(resourceQuotaService.validateConnectorQuota(ns)).thenReturn(List.of("Quota error"));

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Quota error",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldConnectorBeUnchangedWhenAlreadyExists() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Connector expected = Connector.builder()
                .metadata(Resource.Metadata.builder()
                        .namespace("test")
                        .cluster("local")
                        .name("connect1")
                        .build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .build())
                .status(Connector.ConnectorStatus.builder()
                        .state(Connector.TaskState.UNASSIGNED)
                        .build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeNextWith(response -> {
                    assertEquals("unchanged", response.header("X-Ns4kafka-Result"));
                    assertTrue(response.getBody().isPresent());
                    assertEquals(
                            expected.getStatus().getState(),
                            response.getBody().get().getStatus().getState());
                })
                .verifyComplete();

        verify(connectorService, never()).create(ArgumentMatchers.any());
    }

    @Test
    void shouldConnectorBeUnchangedWhenOnlyInitialStateChangedOnCreatedConnector() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(new HashMap<>())
                        .initialState(Connector.InitialState.STOPPED)
                        .build())
                .build();

        Connector existingConnector = Connector.builder()
                .metadata(Resource.Metadata.builder()
                        .name("connect1")
                        .namespace("test")
                        .cluster("local")
                        .generation(1)
                        .build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .initialState(Connector.InitialState.RUNNING)
                        .build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(existingConnector));

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeNextWith(response -> {
                    assertEquals("unchanged", response.header("X-Ns4kafka-Result"));
                    assertTrue(response.getBody().isPresent());
                    assertEquals(
                            Connector.InitialState.RUNNING,
                            response.getBody().get().getSpec().getInitialState());
                })
                .verifyComplete();

        verify(connectorService, never()).create(ArgumentMatchers.any());
    }

    @Test
    void shouldChangeConnectorWhenExistingFailedEvenIfSpecUnchanged() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Connector failedConnector = Connector.builder()
                .metadata(Resource.Metadata.builder()
                        .name("connect1")
                        .namespace("test")
                        .cluster("local")
                        .status(Resource.Metadata.Status.ofFailed("Deployment failed"))
                        .build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .build())
                .build();

        Connector expected = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .build())
                .status(Connector.ConnectorStatus.builder()
                        .state(Connector.TaskState.UNASSIGNED)
                        .build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(failedConnector));
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);
        doNothing().when(applicationEventPublisher).publishEvent(any());
        when(connectorService.create(connector)).thenReturn(expected);

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeNextWith(response -> {
                    assertEquals("changed", response.header("X-Ns4kafka-Result"));
                    assertTrue(response.getBody().isPresent());
                })
                .verifyComplete();
    }

    @Test
    void shouldChangeConnector() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Connector connectorOld = Connector.builder()
                .metadata(Resource.Metadata.builder()
                        .name("connect1")
                        .labels(Map.of("label", "labelValue"))
                        .build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .build())
                .build();

        Connector expected = Connector.builder()
                .metadata(Resource.Metadata.builder()
                        .name("connect1")
                        .labels(Map.of("label", "labelValue"))
                        .build())
                .spec(Connector.ConnectorSpec.builder()
                        .config(Map.of("name", "connect1"))
                        .build())
                .status(Connector.ConnectorStatus.builder()
                        .state(Connector.TaskState.UNASSIGNED)
                        .build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connectorOld));
        when(securityService.username()).thenReturn(Optional.of("test-user"));
        when(securityService.hasRole(ResourceBasedSecurityRule.IS_ADMIN)).thenReturn(false);
        doNothing().when(applicationEventPublisher).publishEvent(any());
        when(connectorService.create(connector)).thenReturn(expected);

        StepVerifier.create(connectorController.apply("test", connector, false))
                .consumeNextWith(response -> {
                    assertEquals("changed", response.header("X-Ns4kafka-Result"));
                    assertTrue(response.getBody().isPresent());
                    assertEquals(
                            expected.getStatus().getState(),
                            response.getBody().get().getStatus().getState());
                })
                .verifyComplete();
    }

    @Test
    void shouldCreateConnectorInDryRunMode() {
        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(Connector.ConnectorSpec.builder().config(new HashMap<>()).build())
                .build();

        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.validateLocally(ns, connector)).thenReturn(Mono.just(ValidationResult.empty()));
        when(connectorService.validateRemotely(ns, connector)).thenReturn(Mono.just(List.of()));

        StepVerifier.create(connectorController.apply("test", connector, true))
                .consumeNextWith(response -> assertEquals("created", response.header("X-Ns4kafka-Result")))
                .verifyComplete();

        verify(connectorService, never()).create(connector);
    }

    @Test
    void shouldImportConnectors() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.listUnsynchronizedConnectorsByWildcardName(ns, "*"))
                .thenReturn(Flux.fromIterable(List.of(connector1, connector2)));
        when(connectorService.create(connector1)).thenReturn(connector1);
        when(connectorService.create(connector2)).thenReturn(connector2);

        StepVerifier.create(connectorController.importResources("test", "*", false))
                .consumeNextWith(connectors -> {
                    assertEquals(2, connectors.size());
                    assertEquals("connect1", connectors.get(0).getMetadata().getName());
                    assertEquals("connect2", connectors.get(1).getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldImportConnectorsWithNameParameter() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.listUnsynchronizedConnectorsByWildcardName(ns, "connect1"))
                .thenReturn(Flux.fromIterable(List.of(connector1)));
        when(connectorService.create(connector1)).thenReturn(connector1);

        StepVerifier.create(connectorController.importResources("test", "connect1", false))
                .consumeNextWith(connectors -> {
                    assertEquals(1, connectors.size());
                    assertEquals("connect1", connectors.get(0).getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldImportConnectorInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector1 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();
        Connector connector2 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect2").build())
                .build();
        Connector connector3 = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect3").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.listUnsynchronizedConnectorsByWildcardName(ns, "*"))
                .thenReturn(Flux.fromIterable(List.of(connector1, connector2)));

        StepVerifier.create(connectorController.importResources("test", "*", true))
                .consumeNextWith(connectors -> {
                    assertEquals(2, connectors.size());
                    assertEquals("connect1", connectors.get(0).getMetadata().getName());
                    assertEquals("connect2", connectors.get(1).getMetadata().getName());
                })
                .verifyComplete();

        verify(connectorService, never()).create(connector1);
        verify(connectorService, never()).create(connector2);
        verify(connectorService, never()).create(connector3);
    }

    @Test
    void shouldNotRestartConnectorWhenNotOwned() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(false);

        ChangeConnectorState restart = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.RESTART)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", restart))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Invalid value \"connect1\" for field \"name\": namespace is not owner of the resource.",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldNotRestartConnectorWhenNotExist() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.empty());

        ChangeConnectorState restart = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.RESTART)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", restart))
                .verifyComplete();

        verify(connectorService, never()).restart(ArgumentMatchers.any(), ArgumentMatchers.any());
    }

    @Test
    void shouldHandleExceptionWhenRestartingConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.restart(ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.error(
                        new HttpClientResponseException("Rebalancing", HttpResponse.status(HttpStatus.CONFLICT))));

        ChangeConnectorState restart = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.RESTART)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", restart))
                .consumeErrorWith(error -> {
                    assertEquals(HttpClientResponseException.class, error.getClass());
                    assertEquals("Rebalancing", error.getMessage());
                })
                .verify();
    }

    @Test
    void shouldRestartConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.restart(ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.just(HttpResponse.noContent()));

        ChangeConnectorState changeConnectorState = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.RESTART)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", changeConnectorState))
                .consumeNextWith(state -> {
                    assertEquals(ConnectorOperation.RESTARTED, state.getStatus().getCode());
                    assertEquals("connect1", state.getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldPauseConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.pause(ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.just(HttpResponse.noContent()));

        ChangeConnectorState changeConnectorState = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.PAUSE)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", changeConnectorState))
                .consumeNextWith(state -> {
                    assertEquals(ConnectorOperation.PAUSED, state.getStatus().getCode());
                    assertEquals("connect1", state.getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldResumeConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.resume(ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.just(HttpResponse.noContent()));

        ChangeConnectorState changeConnectorState = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.RESUME)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", changeConnectorState))
                .consumeNextWith(state -> {
                    assertEquals(ConnectorOperation.RESUMED, state.getStatus().getCode());
                    assertEquals("connect1", state.getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldStopConnector() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.stop(ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenReturn(Mono.just(HttpResponse.accepted()));

        ChangeConnectorState changeConnectorState = ChangeConnectorState.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .spec(ChangeConnectorState.ChangeConnectorStateSpec.builder()
                        .action(ChangeConnectorState.ConnectorAction.STOP)
                        .build())
                .build();

        StepVerifier.create(connectorController.changeState("test", "connect1", changeConnectorState))
                .consumeNextWith(state -> {
                    assertEquals(ConnectorOperation.STOPPED, state.getStatus().getCode());
                    assertEquals("connect1", state.getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldNotResetConnectorOffsetsWhenNotOwned() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(false);

        StepVerifier.create(connectorController.resetOffsets("test", "connect1"))
                .consumeErrorWith(error -> {
                    assertEquals(ResourceValidationException.class, error.getClass());
                    assertEquals(
                            1,
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .size());
                    assertEquals(
                            "Invalid value \"connect1\" for field \"name\": namespace is not owner of the resource.",
                            ((ResourceValidationException) error)
                                    .getValidationErrors()
                                    .getFirst());
                })
                .verify();
    }

    @Test
    void shouldNotResetConnectorOffsetsWhenNotFound() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.empty());

        StepVerifier.create(connectorController.resetOffsets("test", "connect1"))
                .verifyComplete();

        verify(connectorService, never()).resetOffsets(any(), any());
    }

    @Test
    void shouldResetConnectorOffsets() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.resetOffsets(ns, connector))
                .thenReturn(Mono.just(HttpResponse.ok(new ConnectorOffsetsResponse("reset ok"))));

        StepVerifier.create(connectorController.resetOffsets("test", "connect1"))
                .consumeNextWith(resetResponse -> {
                    assertEquals(
                            ConnectorOperation.RESET, resetResponse.getStatus().getCode());
                    assertEquals("connect1", resetResponse.getMetadata().getName());
                })
                .verifyComplete();
    }

    @Test
    void shouldNotResetConnectorOffsetsWhenError() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test")
                        .cluster("local")
                        .build())
                .build();

        Connector connector = Connector.builder()
                .metadata(Resource.Metadata.builder().name("connect1").build())
                .build();

        when(namespaceService.findByName("test")).thenReturn(Optional.of(ns));
        when(connectorService.isNamespaceOwnerOfConnect(ns, "connect1")).thenReturn(true);
        when(connectorService.findByName(ns, "connect1")).thenReturn(Optional.of(connector));
        when(connectorService.resetOffsets(ns, connector))
                .thenReturn(Mono.error(
                        new HttpClientResponseException("Rebalancing", HttpResponse.status(HttpStatus.CONFLICT))));

        StepVerifier.create(connectorController.resetOffsets("test", "connect1"))
                .consumeErrorWith(error -> {
                    assertEquals(HttpClientResponseException.class, error.getClass());
                    assertEquals("Rebalancing", error.getMessage());
                })
                .verify();
    }
}
