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
import io.micronaut.security.utils.SecurityService;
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

        StepVerifier.create(apiKeyController.create("team-a", request))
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

        StepVerifier.create(apiKeyController.create("team-a", request))
                .expectErrorSatisfies(error -> assertEquals(
                        List.of("Invalid scope"),
                        assertInstanceOf(ResourceValidationException.class, error)
                                .getValidationErrors()))
                .verify();

        verify(apiKeyService, never()).create(any(), any());
        verify(applicationEventPublisher, never()).publishEvent(any());
    }
}
