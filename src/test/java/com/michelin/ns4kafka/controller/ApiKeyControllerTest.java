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
package com.michelin.ns4kafka.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.AuditLog;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.apikey.ApiKey;
import com.michelin.ns4kafka.model.apikey.ApiKeyCreation;
import com.michelin.ns4kafka.service.ApiKeyService;
import com.michelin.ns4kafka.service.NamespaceService;
import com.michelin.ns4kafka.util.enumation.ApplyStatus;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.security.utils.SecurityService;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class ApiKeyControllerTest {
    @Mock
    NamespaceService namespaceService;

    @Mock
    ApiKeyService apiKeyService;

    @Mock
    ApplicationEventPublisher<AuditLog> applicationEventPublisher;

    @Mock
    SecurityService securityService;

    @InjectMocks
    ApiKeyController apiKeyController;

    @Test
    void shouldListApiKeysForNamespace() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();

        ApiKey apiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("key-1").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("team-a-key").build())
                .build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.findByWildcardName(ns, "*")).thenReturn(Flux.just(apiKey));

        StepVerifier.create(apiKeyController.list("team-a", "*"))
                .expectNext(List.of(apiKey))
                .verifyComplete();
    }

    @Test
    void shouldCreateApiKeyWithoutLoggingSecret() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();
        ApiKeyCreation request =
                ApiKeyCreation.builder().displayName("team-a-key").build();
        ApiKey apiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("key-1").build())
                .spec(ApiKey.ApiKeySpec.builder()
                        .displayName("team-a-key")
                        .secret("secret")
                        .build())
                .build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.validate(ns, request)).thenReturn(List.of());
        when(apiKeyService.create(ns, request)).thenReturn(Mono.just(apiKey));
        when(securityService.username()).thenReturn(Optional.of("test-user"));

        StepVerifier.create(apiKeyController.create("team-a", request, false))
                .assertNext(response -> {
                    assertEquals("created", response.header("X-Ns4kafka-Result"));
                    assertNotNull(response.body());
                    assertEquals("secret", response.body().getSpec().getSecret());
                })
                .verifyComplete();

        verify(applicationEventPublisher)
                .publishEvent(argThat(auditLog -> auditLog.getOperation() == ApplyStatus.CREATED
                        && ApiKey.ApiKeySpec.builder()
                                .displayName("team-a-key")
                                .build()
                                .equals(auditLog.getAfter())));
    }

    @Test
    void shouldNotCreateApiKeyInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();
        ApiKeyCreation request = ApiKeyCreation.builder()
                .displayName("team-a-key")
                .description("Team A key")
                .expiresAt(LocalDate.parse("2027-01-01"))
                .scope(ApiKey.Scope.SCHEMA_REGISTRY)
                .build();
        ApiKey expected = ApiKey.builder()
                .metadata(Resource.Metadata.builder()
                        .name("not generated yet")
                        .namespace("team-a")
                        .cluster("local")
                        .build())
                .spec(ApiKey.ApiKeySpec.builder()
                        .displayName("team-a-key")
                        .description("Team A key")
                        .expiresAt(LocalDate.parse("2027-01-01"))
                        .owner(new ApiKey.Reference("sa-123", null))
                        .resource(new ApiKey.Reference("lsrc-abc", null))
                        .secret("not generated yet")
                        .build())
                .build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.validate(ns, request)).thenReturn(List.of());
        when(apiKeyService.findResourceId(ns, ApiKey.Scope.SCHEMA_REGISTRY)).thenReturn(Optional.of("lsrc-abc"));

        StepVerifier.create(apiKeyController.create("team-a", request, true))
                .assertNext(response -> {
                    assertEquals("created", response.header("X-Ns4kafka-Result"));
                    assertEquals(expected, response.body());
                })
                .verifyComplete();

        verify(apiKeyService, never()).create(any(), any());
        verify(applicationEventPublisher, never()).publishEvent(any());
    }

    @Test
    void shouldNotCreateApiKeyWhenValidationErrors() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();

        ApiKeyCreation request =
                ApiKeyCreation.builder().displayName("team-a-key").build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.validate(ns, request)).thenReturn(List.of("Invalid scope"));

        StepVerifier.create(apiKeyController.create("team-a", request, true))
                .expectErrorSatisfies(error -> assertEquals(
                        List.of("Invalid scope"),
                        assertInstanceOf(ResourceValidationException.class, error)
                                .getValidationErrors()))
                .verify();

        verify(apiKeyService, never()).create(any(), any());
        verify(applicationEventPublisher, never()).publishEvent(any());
    }

    @Test
    void shouldDeleteApiKeysMatchingName() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();
        ApiKey apiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("ABC1").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("ABC1-name").build())
                .build();
        ApiKey otherApiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("ABC2").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("ABC2-name").build())
                .build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.findByWildcardName(ns, "ABC*")).thenReturn(Flux.just(apiKey, otherApiKey));
        when(apiKeyService.delete(any())).thenReturn(Mono.empty());
        when(securityService.username()).thenReturn(Optional.of("test-user"));

        StepVerifier.create(apiKeyController.delete("team-a", "ABC*", false))
                .assertNext(response -> {
                    assertEquals(HttpStatus.OK, response.getStatus());
                    assertEquals(List.of(apiKey, otherApiKey), response.body());
                })
                .verifyComplete();

        verify(apiKeyService).delete(apiKey);
        verify(apiKeyService).delete(otherApiKey);
        verify(applicationEventPublisher)
                .publishEvent(argThat(auditLog -> auditLog.getOperation() == ApplyStatus.DELETED
                        && apiKey.getMetadata().equals(auditLog.getMetadata())
                        && apiKey.getSpec().equals(auditLog.getBefore())
                        && auditLog.getAfter() == null));
        verify(applicationEventPublisher)
                .publishEvent(argThat(auditLog -> auditLog.getOperation() == ApplyStatus.DELETED
                        && otherApiKey.getMetadata().equals(auditLog.getMetadata())
                        && otherApiKey.getSpec().equals(auditLog.getBefore())
                        && auditLog.getAfter() == null));
    }

    @Test
    void shouldNotDeleteApiKeysInDryRunMode() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();
        ApiKey apiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("ABC1").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("ABC1-name").build())
                .build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.findByWildcardName(ns, "ABC1")).thenReturn(Flux.just(apiKey));

        StepVerifier.create(apiKeyController.delete("team-a", "ABC1", true))
                .assertNext(response -> {
                    assertEquals(HttpStatus.OK, response.getStatus());
                    assertEquals(List.of(apiKey), response.body());
                })
                .verifyComplete();

        verify(apiKeyService, never()).delete(any());
        verify(applicationEventPublisher, never()).publishEvent(any());
    }

    @Test
    void shouldNotDeleteApiKeysWhenNotFound() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.findByWildcardName(ns, "unknown")).thenReturn(Flux.empty());

        StepVerifier.create(apiKeyController.delete("team-a", "unknown", false))
                .assertNext(response -> assertEquals(HttpStatus.NOT_FOUND, response.getStatus()))
                .verifyComplete();

        verify(apiKeyService, never()).delete(any());
        verify(applicationEventPublisher, never()).publishEvent(any());
    }

    @Test
    void shouldOnlyAuditDeletedApiKeysWhenDeletionFails() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();
        ApiKey deletedApiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("ABC1").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("ABC1-name").build())
                .build();
        ApiKey failedApiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("ABC2").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("ABC2-name").build())
                .build();
        ApiKey remainingApiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder().name("ABC3").build())
                .spec(ApiKey.ApiKeySpec.builder().displayName("ABC3-name").build())
                .build();

        HttpClientResponseException error =
                new HttpClientResponseException("Forbidden", HttpResponse.status(HttpStatus.FORBIDDEN));

        when(namespaceService.findByName("team-a")).thenReturn(Optional.of(ns));
        when(apiKeyService.findByWildcardName(ns, "*"))
                .thenReturn(Flux.just(deletedApiKey, failedApiKey, remainingApiKey));
        when(apiKeyService.delete(deletedApiKey)).thenReturn(Mono.empty());
        when(apiKeyService.delete(failedApiKey)).thenReturn(Mono.error(error));
        when(securityService.username()).thenReturn(Optional.of("test-user"));

        StepVerifier.create(apiKeyController.delete("team-a", "*", false))
                .expectErrorSatisfies(actual -> assertEquals(error, actual))
                .verify();

        verify(apiKeyService, never()).delete(remainingApiKey);
        verify(applicationEventPublisher).publishEvent(any());
        verify(applicationEventPublisher)
                .publishEvent(argThat(auditLog -> auditLog.getOperation() == ApplyStatus.DELETED
                        && deletedApiKey.getMetadata().equals(auditLog.getMetadata())
                        && deletedApiKey.getSpec().equals(auditLog.getBefore())
                        && auditLog.getAfter() == null));
    }
}
