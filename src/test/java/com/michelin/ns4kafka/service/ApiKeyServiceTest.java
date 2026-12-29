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

import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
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

        ApiKeyResponse owned = ApiKeyResponse.builder()
                .id("key-owned")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(ApiKeyResponse.Owner.builder()
                                .id("sa-123")
                                .kind("ServiceAccount")
                                .build())
                        .build())
                .build();

        when(confluentCloudClient.listApiKeys("local", "sa-123")).thenReturn(Flux.just(owned));

        StepVerifier.create(apiKeyService.findAllForNamespace(namespace))
                .expectNext(owned)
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

        ApiKeyResponse key1 = ApiKeyResponse.builder().id("ABC1").build();
        ApiKeyResponse key2 = ApiKeyResponse.builder().id("ABC2").build();
        ApiKeyResponse key3 = ApiKeyResponse.builder().id("XYZ1").build();

        when(confluentCloudClient.listApiKeys("local", "sa-123")).thenReturn(Flux.just(key1, key2, key3));

        StepVerifier.create(apiKeyService.findByWildcardName(namespace, "*"))
                .expectNext(key1, key2, key3)
                .verifyComplete();
        StepVerifier.create(apiKeyService.findByWildcardName(namespace, "ABC1"))
                .expectNext(key1)
                .verifyComplete();
        StepVerifier.create(apiKeyService.findByWildcardName(namespace, "ABC?"))
                .expectNext(key1, key2)
                .verifyComplete();
        StepVerifier.create(apiKeyService.findByWildcardName(namespace, "unknown*"))
                .verifyComplete();
    }
}
