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
package com.michelin.ns4kafka.model.apikey;

import static com.michelin.ns4kafka.util.enumation.Kind.API_KEY;

import com.fasterxml.jackson.annotation.JsonValue;
import com.michelin.ns4kafka.model.Resource;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.time.LocalDate;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

/** API key. */
@Data
@Serdeable
@EqualsAndHashCode(callSuper = true)
public class ApiKey extends Resource {
    @Valid @NotNull private ApiKeySpec spec;

    /**
     * Constructor.
     *
     * @param metadata The metadata
     * @param spec The spec
     */
    @Builder
    public ApiKey(Metadata metadata, ApiKeySpec spec) {
        super("v1", API_KEY, metadata);
        this.spec = spec;
    }

    /** API key spec. */
    @Data
    @Serdeable
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder(toBuilder = true)
    public static class ApiKeySpec {
        private String displayName;
        private String description;
        private LocalDate expiresAt;
        private Reference owner;
        private Reference resource;
        private String secret;
    }

    /** Confluent resource reference. */
    @Data
    @Builder
    @Serdeable
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Reference {
        private String id;
        private String kind;
    }

    /** Scope of the resources an API key gives access to. */
    @Serdeable
    @AllArgsConstructor
    public enum Scope {
        KAFKA_CLUSTER("KafkaCluster"),
        SCHEMA_REGISTRY("SchemaRegistry"),
        KSQLDB("KsqlDB"),
        FLINK("Flink"),
        TABLEFLOW("Tableflow"),
        CLOUD("Cloud"),
        GLOBAL("Global");

        private final String value;

        /**
         * Convert the Scope to its string representation.
         *
         * @return The string representation of the Scope
         */
        @JsonValue
        @Override
        public String toString() {
            return value;
        }
    }
}
