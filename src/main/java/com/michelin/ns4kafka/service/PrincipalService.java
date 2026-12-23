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

import static com.michelin.ns4kafka.util.FormatErrorUtils.invalidNamespaceNoCluster;

import com.michelin.ns4kafka.model.UnmanagedPrincipal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.Principal;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.UnmanagedAcl;
import com.michelin.ns4kafka.model.UnmanagedPrincipal.UnmanagedRoleBinding;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.repository.NamespaceRepository;
import com.michelin.ns4kafka.service.client.confluent.ConfluentCloudClient;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBindingRequest;
import com.michelin.ns4kafka.service.client.confluent.entities.RoleBindingResponse;
import com.michelin.ns4kafka.util.exception.ResourceValidationException;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import reactor.core.publisher.Flux;

/** Service to manage principals. */
@Slf4j
@Singleton
public class PrincipalService {
    private static final String USER_PRINCIPAL = "User:";
    private static final String USER_PRINCIPAL_PUBLIC = "User:*";
    private static final String USER_PRINCIPAL_PUBLIC_V2 = "UserV2:*";

    private final List<ManagedClusterProperties> managedClusterProperties;
    private final NamespaceRepository namespaceRepository;
    private final ConfluentCloudClient confluentCloudClient;

    /**
     * Constructor.
     *
     * @param managedClusterProperties The managed clusters properties
     * @param namespaceRepository The namespace repository
     * @param confluentCloudClient The Confluent Cloud client
     */
    public PrincipalService(
            List<ManagedClusterProperties> managedClusterProperties,
            NamespaceRepository namespaceRepository,
            ConfluentCloudClient confluentCloudClient) {
        this.managedClusterProperties = managedClusterProperties;
        this.namespaceRepository = namespaceRepository;
        this.confluentCloudClient = confluentCloudClient;
    }

    /**
     * List the principals having access to the clusters without being managed by Ns4Kafka.
     *
     * @param cluster The cluster to report, or empty for all the managed clusters
     * @return The unmanaged principals by cluster
     * @throws ExecutionException Any execution exception during ACLs description
     * @throws InterruptedException Any interrupted exception during ACLs description
     * @throws TimeoutException Any timeout exception during ACLs description
     */
    public List<UnmanagedPrincipal> listUnmanagedPrincipals(Optional<String> cluster)
            throws ExecutionException, InterruptedException, TimeoutException {
        List<ManagedClusterProperties> clusters = managedClusterProperties.stream()
                .filter(properties -> cluster.isEmpty() || cluster.get().equals(properties.getName()))
                .sorted(Comparator.comparing(ManagedClusterProperties::getName))
                .toList();

        if (cluster.isPresent() && clusters.isEmpty()) {
            throw new ResourceValidationException(null, null, invalidNamespaceNoCluster(cluster.get()));
        }

        List<UnmanagedPrincipal> unmanagedPrincipals = new ArrayList<>();
        for (ManagedClusterProperties managedCluster : clusters) {
            AclBindingFilter filter = new AclBindingFilter(
                    ResourcePatternFilter.ANY,
                    new AccessControlEntryFilter(
                            managedCluster.isConfluentCloud() ? USER_PRINCIPAL_PUBLIC_V2 : null,
                            null,
                            AclOperation.ANY,
                            AclPermissionType.ANY));

            Map<String, List<UnmanagedAcl>> aclsByPrincipal = managedCluster
                    .getAdminClient()
                    .describeAcls(filter)
                    .values()
                    .get(managedCluster.getTimeout().getAcl().getDescribe(), TimeUnit.MILLISECONDS)
                    .stream()
                    .collect(Collectors.groupingBy(
                            aclBinding -> aclBinding.entry().principal(),
                            Collectors.mapping(
                                    aclBinding -> new UnmanagedAcl(
                                            aclBinding.pattern().resourceType(),
                                            aclBinding.pattern().name(),
                                            aclBinding.pattern().patternType(),
                                            aclBinding.entry().operation(),
                                            aclBinding.entry().permissionType(),
                                            aclBinding.entry().host()),
                                    Collectors.toList())));

            Map<String, List<UnmanagedRoleBinding>> roleBindingsByPrincipal = findRoleBindings(managedCluster).stream()
                    .collect(Collectors.groupingBy(
                            RoleBindingResponse::principal,
                            Collectors.mapping(
                                    roleBinding ->
                                            new UnmanagedRoleBinding(roleBinding.roleName(), roleBinding.crnPattern()),
                                    Collectors.toList())));

            Set<String> principals = new TreeSet<>(aclsByPrincipal.keySet());
            principals.addAll(roleBindingsByPrincipal.keySet());
            principals.remove(USER_PRINCIPAL_PUBLIC);
            namespaceRepository
                    .findAllForCluster(managedCluster.getName())
                    .forEach(namespace -> principals.remove(
                            USER_PRINCIPAL + namespace.getSpec().getKafkaUser()));

            unmanagedPrincipals.add(UnmanagedPrincipal.builder()
                    .cluster(managedCluster.getName())
                    .principals(principals.stream()
                            .map(principal -> Principal.builder()
                                    .name(principal)
                                    .acls(aclsByPrincipal.getOrDefault(principal, List.of()))
                                    .roleBindings(roleBindingsByPrincipal.getOrDefault(principal, List.of()))
                                    .build())
                            .toList())
                    .build());
        }

        return unmanagedPrincipals;
    }

    /**
     * Find the role bindings of a Confluent Cloud cluster, whatever their role.
     *
     * @param cluster The managed cluster
     * @return The role bindings
     */
    private Collection<RoleBindingResponse> findRoleBindings(ManagedClusterProperties cluster) {
        if (!cluster.isConfluentCloud()) {
            return List.of();
        }

        if (!cluster.isRbacConfigured()) {
            log.warn(
                    "Role bindings of cluster {} cannot be listed. Confluent Cloud properties are missing.",
                    cluster.getName());
            return List.of();
        }

        // Roles such as CloudClusterAdmin are bound to the cluster itself, so the Kafka resources pattern does not
        // match them
        String clusterPattern = RoleBindingRequest.cloudClusterCrnPattern(cluster.getConfluentCloud());
        String resourcesPattern = RoleBindingRequest.clusterCrnPattern(cluster.getConfluentCloud()) + "*";

        return Flux.just(clusterPattern, resourcesPattern)
                .concatMap(pattern -> confluentCloudClient.listRoleBindings(cluster.getName(), pattern))
                .collectList()
                .block();
    }
}
