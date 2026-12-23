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
package com.michelin.ns4kafka.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.michelin.ns4kafka.integration.TopicIntegrationTest.BearerAccessRefreshToken;
import com.michelin.ns4kafka.integration.container.KafkaIntegrationTest;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Namespace.NamespaceSpec;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.RoleBinding;
import com.michelin.ns4kafka.model.RoleBinding.Role;
import com.michelin.ns4kafka.model.RoleBinding.RoleBindingSpec;
import com.michelin.ns4kafka.model.RoleBinding.Subject;
import com.michelin.ns4kafka.model.RoleBinding.SubjectType;
import com.michelin.ns4kafka.model.RoleBinding.Verb;
import com.michelin.ns4kafka.model.UnmanagedPrincipal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.Principal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.UnmanagedAcl;
import com.michelin.ns4kafka.validation.TopicValidator;
import io.micronaut.core.type.Argument;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.BlockingHttpClient;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.security.authentication.UsernamePasswordCredentials;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@MicronautTest
class PrincipalIntegrationTest extends KafkaIntegrationTest {
    @Inject
    @Client("/")
    HttpClient ns4KafkaClient;

    private String token;

    @BeforeAll
    void init() throws ExecutionException, InterruptedException {
        token = ns4KafkaClient
                .toBlocking()
                .retrieve(
                        HttpRequest.POST("/login", new UsernamePasswordCredentials("admin", "admin")),
                        BearerAccessRefreshToken.class)
                .getAccessToken();

        Namespace namespace = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns1")
                        .cluster("test-cluster")
                        .build())
                .spec(NamespaceSpec.builder()
                        .kafkaUser("user1")
                        .connectClusters(List.of("test-connect"))
                        .topicValidator(TopicValidator.makeDefaultOneBroker())
                        .build())
                .build();
        ns4KafkaClient
                .toBlocking()
                .exchange(HttpRequest.POST("/api/namespaces", namespace).bearerAuth(token));

        getAdminClient()
                .createAcls(List.of(
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry("User:user1", "*", AclOperation.READ, AclPermissionType.ALLOW)),
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry(
                                        "User:unmanaged", "*", AclOperation.READ, AclPermissionType.ALLOW))))
                .all()
                .get();
    }

    @Test
    void shouldListUnmanagedPrincipals() {
        List<UnmanagedPrincipal> unmanagedPrincipals = ns4KafkaClient
                .toBlocking()
                .retrieve(
                        HttpRequest.GET("/api/principals/unmanaged?cluster=test-cluster")
                                .bearerAuth(token),
                        Argument.listOf(UnmanagedPrincipal.class));

        assertEquals(
                List.of(UnmanagedPrincipal.builder()
                        .cluster("test-cluster")
                        .principals(List.of(Principal.builder()
                                .name("User:unmanaged")
                                .acls(List.of(new UnmanagedAcl(
                                        ResourceType.TOPIC,
                                        "abc",
                                        PatternType.LITERAL,
                                        AclOperation.READ,
                                        AclPermissionType.ALLOW,
                                        "*")))
                                .roleBindings(List.of())
                                .build()))
                        .build()),
                unmanagedPrincipals);
    }

    @Test
    void shouldRejectUnknownCluster() {
        HttpRequest<?> request =
                HttpRequest.GET("/api/principals/unmanaged?cluster=unknown").bearerAuth(token);

        BlockingHttpClient blockingClient = ns4KafkaClient.toBlocking();
        HttpClientResponseException exception =
                assertThrows(HttpClientResponseException.class, () -> blockingClient.exchange(request));

        assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, exception.getStatus());
    }

    @Test
    void shouldForbidNonAdminUsers() {
        RoleBinding roleBinding = RoleBinding.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns1-rb")
                        .namespace("ns1")
                        .build())
                .spec(RoleBindingSpec.builder()
                        .role(Role.builder()
                                .resourceTypes(List.of("topics"))
                                .verbs(List.of(Verb.GET))
                                .build())
                        .subject(Subject.builder()
                                .subjectName("userGroup")
                                .subjectType(SubjectType.GROUP)
                                .build())
                        .build())
                .build();
        ns4KafkaClient
                .toBlocking()
                .exchange(HttpRequest.POST("/api/namespaces/ns1/role-bindings", roleBinding)
                        .bearerAuth(token));

        String userToken = ns4KafkaClient
                .toBlocking()
                .retrieve(
                        HttpRequest.POST("/login", new UsernamePasswordCredentials("user", "admin")),
                        BearerAccessRefreshToken.class)
                .getAccessToken();
        HttpRequest<?> request = HttpRequest.GET("/api/principals/unmanaged").bearerAuth(userToken);

        BlockingHttpClient blockingClient = ns4KafkaClient.toBlocking();
        HttpClientResponseException exception =
                assertThrows(HttpClientResponseException.class, () -> blockingClient.exchange(request));

        assertEquals(HttpStatus.FORBIDDEN, exception.getStatus());
    }
}
