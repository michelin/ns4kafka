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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.ApiKey;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
import com.michelin.ns4kafka.util.enumation.Kind;
import java.time.Instant;
import java.util.Date;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class ApiKeyServiceTest {
    @Mock
    ConfluentCloudClient confluentCloudClient;

    @InjectMocks
    ApiKeyService apiKeyService;

    @Test
    void shouldListApiKeysOwnedByNamespaceKafkaUser() {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();

        ApiKeyResponse kafkaKey = ApiKeyResponse.builder()
                .id("ABC1")
                .metadata(ApiKeyResponse.Metadata.builder()
                        .createdAt(Instant.parse("2026-01-01T10:00:00Z"))
                        .build())
                .spec(ApiKeyResponse.Spec.builder()
                        .displayName("team-a-key")
                        .description("Team A key")
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster"))
                        .build())
                .build();
        ApiKeyResponse keyWithoutResource = ApiKeyResponse.builder()
                .id("ABC2")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .build())
                .build();

        when(confluentCloudClient.listApiKeys("local", "sa-123")).thenReturn(Flux.just(kafkaKey, keyWithoutResource));

        StepVerifier.create(apiKeyService.findAllForNamespace(namespace))
                .assertNext(apiKey -> {
                    assertEquals(Kind.API_KEY, apiKey.getKind());
                    assertEquals("ABC1", apiKey.getMetadata().getName());
                    assertEquals("team-a", apiKey.getMetadata().getNamespace());
                    assertEquals("local", apiKey.getMetadata().getCluster());
                    assertEquals(
                            Date.from(Instant.parse("2026-01-01T10:00:00Z")),
                            apiKey.getMetadata().getCreationTimestamp());
                    assertEquals(
                            new ApiKey.ApiKeySpec(
                                    "team-a-key",
                                    "Team A key",
                                    new ApiKey.Reference("sa-123", "ServiceAccount"),
                                    new ApiKey.Reference("lkc-abc", "Cluster")),
                            apiKey.getSpec());
                })
                .assertNext(apiKey -> {
                    assertEquals("ABC2", apiKey.getMetadata().getName());
                    assertNull(apiKey.getMetadata().getCreationTimestamp());
                    assertNull(apiKey.getSpec().getResource());
                })
                .verifyComplete();
    }

    @Test
    void shouldListApiKeysWithNameParameter() {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();

        ApiKeyResponse key1 = ApiKeyResponse.builder()
                .id("ABC1")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .build())
                .build();
        ApiKeyResponse key2 = ApiKeyResponse.builder()
                .id("ABC2")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .build())
                .build();
        ApiKeyResponse key3 = ApiKeyResponse.builder()
                .id("XYZ1")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .build())
                .build();

        when(confluentCloudClient.listApiKeys("local", "sa-123")).thenReturn(Flux.just(key1, key2, key3));

        StepVerifier.create(apiKeyService
                        .findByWildcardName(namespace, "*")
                        .map(apiKey -> apiKey.getMetadata().getName()))
                .expectNext("ABC1", "ABC2", "XYZ1")
                .verifyComplete();
        StepVerifier.create(apiKeyService
                        .findByWildcardName(namespace, "ABC1")
                        .map(apiKey -> apiKey.getMetadata().getName()))
                .expectNext("ABC1")
                .verifyComplete();
        StepVerifier.create(apiKeyService
                        .findByWildcardName(namespace, "ABC?")
                        .map(apiKey -> apiKey.getMetadata().getName()))
                .expectNext("ABC1", "ABC2")
                .verifyComplete();
        StepVerifier.create(apiKeyService
                        .findByWildcardName(namespace, "unknown*")
                        .map(apiKey -> apiKey.getMetadata().getName()))
                .verifyComplete();
    }
}
