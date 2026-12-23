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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Namespace.PermissionMode;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.UnmanagedPrincipal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.Principal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.UnmanagedAcl;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.UnmanagedRoleBinding;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.property.ManagedClusterProperties.ConfluentCloudProperties;
import com.michelin.ns4kafka.property.ManagedClusterProperties.KafkaProvider;
import com.michelin.ns4kafka.repository.NamespaceRepository;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBindingResponse;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import io.micronaut.http.client.exceptions.HttpClientException;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeAclsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;

@ExtendWith(MockitoExtension.class)
class PrincipalServiceTest {
    private static final String CLUSTER_CRN =
            "crn://confluent.cloud/organization=org/environment=env-1/cloud-cluster=lkc-1";
    private static final String TOPIC_CRN = CLUSTER_CRN + "/kafka=lkc-1/topic=abc";

    @Mock
    NamespaceRepository namespaceRepository;

    @Mock
    ConfluentCloudClient confluentCloudClient;

    @Mock
    Admin adminClient;

    @Mock
    DescribeAclsResult describeAclsResult;

    @Test
    void shouldReportOnlyUnmanagedPrincipalsOfSelfManagedCluster() throws Exception {
        when(adminClient.describeAcls(any())).thenReturn(describeAclsResult);
        when(describeAclsResult.values())
                .thenReturn(KafkaFuture.completedFuture(List.of(
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry(
                                        "User:managed", "*", AclOperation.READ, AclPermissionType.ALLOW)),
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry("User:*", "*", AclOperation.READ, AclPermissionType.ALLOW)),
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry(
                                        "User:sa-unknown", "*", AclOperation.READ, AclPermissionType.ALLOW)))));
        when(namespaceRepository.findAllForCluster("local"))
                .thenReturn(List.of(Namespace.builder()
                        .metadata(Resource.Metadata.builder().name("managed").build())
                        .spec(Namespace.NamespaceSpec.builder()
                                .kafkaUser("managed")
                                .build())
                        .build()));

        ManagedClusterProperties cluster = new ManagedClusterProperties("local", KafkaProvider.SELF_MANAGED);
        cluster.setAdminClient(adminClient);
        PrincipalService principalService =
                new PrincipalService(List.of(cluster), namespaceRepository, confluentCloudClient);

        List<UnmanagedPrincipal> unmanagedPrincipals = principalService.listUnmanagedPrincipals(Optional.empty());

        assertEquals(
                List.of(UnmanagedPrincipal.builder()
                        .cluster("local")
                        .principals(List.of(Principal.builder()
                                .name("User:sa-unknown")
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
    void shouldMergeAclsAndRoleBindingsOfConfluentCloudCluster() throws Exception {
        ConfluentCloudProperties confluentCloud = new ConfluentCloudProperties();
        confluentCloud.setOrganizationId("org");
        confluentCloud.setEnvironmentId("env-1");
        confluentCloud.setClusterId("lkc-1");
        confluentCloud.setBasicAuthUsername("key");
        confluentCloud.setBasicAuthPassword("secret");

        ManagedClusterProperties cluster = new ManagedClusterProperties("cloud", KafkaProvider.CONFLUENT_CLOUD);
        cluster.setAdminClient(adminClient);
        cluster.setConfluentCloud(confluentCloud);

        when(adminClient.describeAcls(any())).thenReturn(describeAclsResult);
        when(describeAclsResult.values())
                .thenReturn(KafkaFuture.completedFuture(List.of(
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry("User:sa-1", "*", AclOperation.READ, AclPermissionType.ALLOW)),
                        new AclBinding(
                                new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                                new AccessControlEntry(
                                        "User:sa-rbac", "*", AclOperation.READ, AclPermissionType.ALLOW)))));
        when(namespaceRepository.findAllForCluster("cloud"))
                .thenReturn(List.of(
                        Namespace.builder()
                                .metadata(Resource.Metadata.builder()
                                        .name("sa-rbac")
                                        .build())
                                .spec(Namespace.NamespaceSpec.builder()
                                        .kafkaUser("sa-rbac")
                                        .permissionMode(PermissionMode.RBAC)
                                        .build())
                                .build(),
                        Namespace.builder()
                                .metadata(Resource.Metadata.builder()
                                        .name("pool-acl")
                                        .build())
                                .spec(Namespace.NamespaceSpec.builder()
                                        .kafkaUser("pool-acl")
                                        .permissionMode(PermissionMode.ACL)
                                        .build())
                                .build()));
        when(confluentCloudClient.listRoleBindings("cloud", CLUSTER_CRN))
                .thenReturn(Flux.just(new RoleBindingResponse("1", "User:u-1", "CloudClusterAdmin", CLUSTER_CRN)));
        when(confluentCloudClient.listRoleBindings("cloud", CLUSTER_CRN + "/kafka=lkc-1/*"))
                .thenReturn(Flux.just(
                        new RoleBindingResponse("2", "User:sa-1", "DeveloperRead", TOPIC_CRN),
                        new RoleBindingResponse("3", "User:pool-1", "ResourceOwner", TOPIC_CRN),
                        new RoleBindingResponse("4", "User:pool-acl", "DeveloperRead", TOPIC_CRN)));

        PrincipalService principalService =
                new PrincipalService(List.of(cluster), namespaceRepository, confluentCloudClient);

        UnmanagedPrincipal unmanagedPrincipal =
                principalService.listUnmanagedPrincipals(Optional.of("cloud")).getFirst();

        assertEquals(
                List.of(
                        new Principal(
                                "User:pool-1",
                                List.of(),
                                List.of(new UnmanagedRoleBinding("ResourceOwner", TOPIC_CRN))),
                        new Principal(
                                "User:sa-1",
                                List.of(new UnmanagedAcl(
                                        ResourceType.TOPIC,
                                        "abc",
                                        PatternType.LITERAL,
                                        AclOperation.READ,
                                        AclPermissionType.ALLOW,
                                        "*")),
                                List.of(new UnmanagedRoleBinding("DeveloperRead", TOPIC_CRN))),
                        new Principal(
                                "User:u-1",
                                List.of(),
                                List.of(new UnmanagedRoleBinding("CloudClusterAdmin", CLUSTER_CRN)))),
                unmanagedPrincipal.getPrincipals());
    }

    @Test
    void shouldFailWhenRoleBindingsCannotBeListed() {
        when(adminClient.describeAcls(any())).thenReturn(describeAclsResult);
        when(describeAclsResult.values())
                .thenReturn(KafkaFuture.completedFuture(List.of(new AclBinding(
                        new ResourcePattern(ResourceType.TOPIC, "abc", PatternType.LITERAL),
                        new AccessControlEntry("User:sa-1", "*", AclOperation.READ, AclPermissionType.ALLOW)))));
        when(confluentCloudClient.listRoleBindings(any(), any()))
                .thenReturn(Flux.error(new HttpClientException("Unauthorized")));
        ConfluentCloudProperties confluentCloud = new ConfluentCloudProperties();
        confluentCloud.setOrganizationId("org");
        confluentCloud.setEnvironmentId("env-1");
        confluentCloud.setClusterId("lkc-1");
        confluentCloud.setBasicAuthUsername("key");
        confluentCloud.setBasicAuthPassword("secret");

        ManagedClusterProperties cluster = new ManagedClusterProperties("cloud", KafkaProvider.CONFLUENT_CLOUD);
        cluster.setAdminClient(adminClient);
        cluster.setConfluentCloud(confluentCloud);
        PrincipalService principalService =
                new PrincipalService(List.of(cluster), namespaceRepository, confluentCloudClient);
        Optional<String> allClusters = Optional.empty();

        HttpClientException exception =
                assertThrows(HttpClientException.class, () -> principalService.listUnmanagedPrincipals(allClusters));

        assertEquals("Unauthorized", exception.getMessage());
    }

    @Test
    void shouldFailWhenAclsCannotBeListed() {
        KafkaFutureImpl<Collection<AclBinding>> failedAcls = new KafkaFutureImpl<>();
        failedAcls.completeExceptionally(new TimeoutException("Broker unreachable"));
        when(adminClient.describeAcls(any())).thenReturn(describeAclsResult);
        when(describeAclsResult.values()).thenReturn(failedAcls);
        ManagedClusterProperties cluster = new ManagedClusterProperties("local", KafkaProvider.SELF_MANAGED);
        cluster.setAdminClient(adminClient);
        PrincipalService principalService =
                new PrincipalService(List.of(cluster), namespaceRepository, confluentCloudClient);
        Optional<String> allClusters = Optional.empty();

        ExecutionException exception =
                assertThrows(ExecutionException.class, () -> principalService.listUnmanagedPrincipals(allClusters));

        assertInstanceOf(TimeoutException.class, exception.getCause());
    }

    @Test
    void shouldFailWhenClusterDoesNotExist() {
        ManagedClusterProperties cluster = new ManagedClusterProperties("local", KafkaProvider.SELF_MANAGED);
        cluster.setAdminClient(adminClient);
        PrincipalService principalService =
                new PrincipalService(List.of(cluster), namespaceRepository, confluentCloudClient);
        Optional<String> unknownCluster = Optional.of("unknown");

        ResourceValidationException exception = assertThrows(
                ResourceValidationException.class, () -> principalService.listUnmanagedPrincipals(unknownCluster));

        assertEquals(
                List.of("Invalid value \"unknown\" for field \"cluster\": cluster does not exist."),
                exception.getValidationErrors());
    }
}
