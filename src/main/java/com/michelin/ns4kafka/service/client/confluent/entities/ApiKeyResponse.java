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
package com.michelin.ns4kafka.service.client.confluent.entities;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.time.LocalDate;
import lombok.Builder;

/** API key response. */
@Builder
@Serdeable
public record ApiKeyResponse(String id, Metadata metadata, Spec spec) {
    /** API key metadata. */
    @Builder
    @Serdeable
    public record Metadata(@JsonProperty("created_at") Instant createdAt) {}

    /** API key spec. */
    @Builder
    @Serdeable
    public record Spec(
            @JsonProperty("display_name") String displayName,
            String description,
            @JsonProperty("expires_at") LocalDate expiresAt,
            Owner owner,
            Resource resource,
            String secret) {}

    /** API key owner. */
    @Builder
    @Serdeable
    public record Owner(String id, String kind) {}

    /** API key resource. */
    @Builder
    @Serdeable
    public record Resource(String id, String kind, String environment) {}
}
