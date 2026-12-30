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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.apikey.ApiKey;
import com.michelin.ns4kafka.model.apikey.ApiKeyCreation;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.ApiKeyResponse;
import com.michelin.ns4kafka.util.enumation.Kind;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Date;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class ApiKeyServiceTest {
    @Mock
    ConfluentCloudClient confluentCloudClient;

    @Mock
    List<ManagedClusterProperties> managedClusterProperties;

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
                        .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster", null))
                        .build())
                .build();
        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-abc");
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(confluentCloud);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));
        when(confluentCloudClient.listApiKeys("local", "sa-123")).thenReturn(Flux.just(kafkaKey));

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
                            ApiKey.ApiKeySpec.builder()
                                    .displayName("team-a-key")
                                    .description("Team A key")
                                    .owner(new ApiKey.Reference("sa-123", "ServiceAccount"))
                                    .resource(new ApiKey.Reference("lkc-abc", "Cluster"))
                                    .build(),
                            apiKey.getSpec());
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

        ApiKeyResponse response = ApiKeyResponse.builder()
                .id("ABC1")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster", null))
                        .build())
                .build();
        ApiKeyResponse responseWithSamePrefix = ApiKeyResponse.builder()
                .id("ABC2")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster", null))
                        .build())
                .build();
        ApiKeyResponse responseWithOtherPrefix = ApiKeyResponse.builder()
                .id("XYZ1")
                .spec(ApiKeyResponse.Spec.builder()
                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                        .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster", null))
                        .build())
                .build();

        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setClusterId("lkc-abc");
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(confluentCloud);

        when(managedClusterProperties.stream()).thenAnswer(_ -> Stream.of(cluster));
        when(confluentCloudClient.listApiKeys("local", "sa-123"))
                .thenReturn(Flux.just(response, responseWithSamePrefix, responseWithOtherPrefix));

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

    @ParameterizedTest
    @EnumSource(ApiKey.Scope.class)
    void shouldListOnlyApiKeysOfNamespaceScopes(ApiKey.Scope scope) {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .kafkaUser("sa-123")
                        .apiKeyScopes(List.of(scope))
                        .build())
                .build();
        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setEnvironmentId("env-abc");
        confluentCloud.setClusterId("lkc-abc");
        confluentCloud.setSchemaRegistryId("lsrc-abc");
        confluentCloud.setKsqldbId("lksqlc-abc");
        confluentCloud.setFlinkRegion("aws.us-east-1");
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(confluentCloud);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));
        when(confluentCloudClient.listApiKeys("local", "sa-123"))
                .thenReturn(Flux.just(
                        ApiKeyResponse.builder()
                                .id("KAFKA_CLUSTER")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster", "env-abc"))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("OTHER_KAFKA")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("lkc-other", "Cluster", "env-abc"))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("SCHEMA_REGISTRY")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("lsrc-abc", "SchemaRegistry", null))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("KSQLDB")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("lksqlc-abc", "ksqlDB", null))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("FLINK")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("aws.us-east-1", "Region", "env-abc"))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("OTHER_FLINK")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("aws.us-east-1", "Region", "env-other"))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("TABLEFLOW")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("tableflow", "Tableflow", null))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("CLOUD")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("cloud", "Cloud", null))
                                        .build())
                                .build(),
                        ApiKeyResponse.builder()
                                .id("GLOBAL")
                                .spec(ApiKeyResponse.Spec.builder()
                                        .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                        .resource(new ApiKeyResponse.Resource("global", "Global", null))
                                        .build())
                                .build()));

        StepVerifier.create(apiKeyService
                        .findAllForNamespace(namespace)
                        .map(apiKey -> apiKey.getMetadata().getName()))
                .expectNext(scope.name())
                .verifyComplete();
    }

    @ParameterizedTest
    @EnumSource(ApiKey.Scope.class)
    void shouldValidateApiKeyWhenScopeIsAllowedAndConfigured(ApiKey.Scope scope) {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .apiKeyScopes(List.of(scope))
                        .build())
                .build();
        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setEnvironmentId("env-abc");
        confluentCloud.setClusterId("lkc-abc");
        confluentCloud.setSchemaRegistryId("lsrc-abc");
        confluentCloud.setKsqldbId("lksqlc-abc");
        confluentCloud.setFlinkRegion("aws.us-east-1");
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(confluentCloud);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));

        assertEquals(
                List.of(),
                apiKeyService.validate(
                        namespace, ApiKeyCreation.builder().scope(scope).build()));
    }

    @Test
    void shouldNotValidateApiKeyWhenScopeIsNotAllowedForNamespace() {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .apiKeyScopes(List.of(ApiKey.Scope.TABLEFLOW, ApiKey.Scope.CLOUD))
                        .build())
                .build();
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(new ManagedClusterProperties.ConfluentCloudProperties());

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));

        assertEquals(
                List.of("Invalid value \"Global\" for field \"scope\": value must be one of \"Tableflow, Cloud\"."),
                apiKeyService.validate(
                        namespace,
                        ApiKeyCreation.builder().scope(ApiKey.Scope.GLOBAL).build()));
    }

    @ParameterizedTest
    @EnumSource(
            value = ApiKey.Scope.class,
            names = {"KAFKA_CLUSTER", "SCHEMA_REGISTRY", "KSQLDB", "FLINK"})
    void shouldNotValidateApiKeyWhenScopeIsNotConfiguredForCluster(ApiKey.Scope scope) {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .apiKeyScopes(List.of(scope))
                        .build())
                .build();
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(new ManagedClusterProperties.ConfluentCloudProperties());

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));

        assertEquals(
                List.of("Invalid value \"" + scope
                        + "\" for field \"scope\": cluster not configured for this API key scope."),
                apiKeyService.validate(
                        namespace, ApiKeyCreation.builder().scope(scope).build()));
    }

    @Test
    void shouldNotValidateFlinkApiKeyWhenEnvironmentIsNotConfigured() {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .apiKeyScopes(List.of(ApiKey.Scope.FLINK))
                        .build())
                .build();
        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setFlinkRegion("aws.us-east-1");
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        cluster.setConfluentCloud(confluentCloud);

        when(managedClusterProperties.stream()).thenReturn(Stream.of(cluster));

        assertEquals(
                List.of("Invalid value \"Flink\" for field \"scope\": cluster not configured for this API key scope."),
                apiKeyService.validate(
                        namespace,
                        ApiKeyCreation.builder().scope(ApiKey.Scope.FLINK).build()));
    }

    @Test
    void shouldNotValidateApiKeyWhenClusterHasNoConfluentCloudConfiguration() {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder()
                        .apiKeyScopes(List.of(ApiKey.Scope.TABLEFLOW))
                        .build())
                .build();

        when(managedClusterProperties.stream()).thenReturn(Stream.of(new ManagedClusterProperties("local")));

        assertEquals(
                List.of("Invalid value \"Tableflow\" for field \"scope\": "
                        + "cluster not configured for this API key scope."),
                apiKeyService.validate(
                        namespace,
                        ApiKeyCreation.builder().scope(ApiKey.Scope.TABLEFLOW).build()));
    }

    @Test
    void shouldCreateApiKeyOwnedByNamespaceKafkaUser() {
        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("team-a")
                        .cluster("local")
                        .build())
                .spec(Namespace.NamespaceSpec.builder().kafkaUser("sa-123").build())
                .build();
        ApiKeyCreation request =
                ApiKeyCreation.builder().displayName("team-a-key").build();

        when(confluentCloudClient.createApiKey("local", "sa-123", request))
                .thenReturn(Mono.just(ApiKeyResponse.builder()
                        .id("ABC1")
                        .spec(ApiKeyResponse.Spec.builder()
                                .displayName("team-a-key")
                                .expiresAt(LocalDate.parse("2027-01-01"))
                                .owner(new ApiKeyResponse.Owner("sa-123", "ServiceAccount"))
                                .resource(new ApiKeyResponse.Resource("lkc-abc", "Cluster", null))
                                .secret("secret")
                                .build())
                        .build()));

        StepVerifier.create(apiKeyService.create(namespace, request))
                .assertNext(apiKey -> {
                    assertEquals("ABC1", apiKey.getMetadata().getName());
                    assertEquals("team-a", apiKey.getMetadata().getNamespace());
                    assertEquals(
                            ApiKey.ApiKeySpec.builder()
                                    .displayName("team-a-key")
                                    .expiresAt(LocalDate.parse("2027-01-01"))
                                    .owner(new ApiKey.Reference("sa-123", "ServiceAccount"))
                                    .resource(new ApiKey.Reference("lkc-abc", "Cluster"))
                                    .secret("secret")
                                    .build(),
                            apiKey.getSpec());
                })
                .verifyComplete();
    }

    @Test
    void shouldDeleteApiKey() {
        ApiKey apiKey = ApiKey.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ABC1")
                        .cluster("local")
                        .build())
                .build();

        when(confluentCloudClient.deleteApiKey("local", "ABC1")).thenReturn(Mono.empty());

        StepVerifier.create(apiKeyService.delete(apiKey)).verifyComplete();

        verify(confluentCloudClient).deleteApiKey("local", "ABC1");
    }
}
