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

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.micronaut.core.naming.Described;
import io.micronaut.core.util.StringUtils;
import io.micronaut.serde.annotation.Serdeable;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import lombok.Builder;
import org.jspecify.annotations.Nullable;

/** Confluent Cloud error response. */
@Builder
@Serdeable
public record ConfluentCloudErrorResponse(List<Error> errors) implements Described {
    /**
     * Join the error details, so they are used as the message of the HTTP client exception.
     *
     * @return The error details, or null if there are none
     */
    @Override
    @JsonIgnore
    public @Nullable String getDescription() {
        if (errors == null) {
            return null;
        }

        String description = errors.stream()
                .filter(Objects::nonNull)
                .map(Error::detail)
                .filter(StringUtils::isNotEmpty)
                .collect(Collectors.joining(", "));

        return description.isEmpty() ? null : description;
    }

    /** Confluent Cloud error. */
    @Builder
    @Serdeable
    public record Error(String detail) {}
}
