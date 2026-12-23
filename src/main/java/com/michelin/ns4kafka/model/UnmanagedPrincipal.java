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
package com.michelin.ns4kafka.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.serde.annotation.Serdeable;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;

/** Principals having access to a cluster without being managed by Ns4Kafka. */
@Data
@Builder
@Serdeable
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.ALWAYS)
public class UnmanagedPrincipal {
    private String cluster;
    private List<Principal> principals;

    /** Unmanaged principal. */
    @Data
    @Builder
    @Serdeable
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonInclude(JsonInclude.Include.ALWAYS)
    public static class Principal {
        private String name;
        private List<UnmanagedAcl> acls;
        private List<UnmanagedRoleBinding> roleBindings;
    }

    /**
     * Kafka ACL of an unmanaged principal.
     *
     * @param resourceType The resource type
     * @param resource The resource name
     * @param resourcePatternType The resource pattern type
     * @param operation The operation
     * @param permissionType The permission type
     * @param host The host
     */
    @Serdeable
    public record UnmanagedAcl(
            ResourceType resourceType,
            String resource,
            PatternType resourcePatternType,
            AclOperation operation,
            AclPermissionType permissionType,
            String host) {}

    /**
     * Confluent Cloud role binding of an unmanaged principal.
     *
     * @param role The role
     * @param crnPattern The CRN pattern the role is granted on
     */
    @Serdeable
    public record UnmanagedRoleBinding(String role, String crnPattern) {}
}
