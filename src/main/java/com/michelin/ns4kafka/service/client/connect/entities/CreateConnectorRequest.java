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
package com.michelin.ns4kafka.service.client.connect.entities;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.michelin.ns4kafka.model.connect.Connector;
import io.micronaut.serde.annotation.Serdeable;
import java.util.Map;
import lombok.Builder;

/**
 * Request body of the Kafka Connect {@code POST /connectors} endpoint.
 *
 * <p>Why this class exists: by default, connectors are deployed with {@code PUT /connectors/{name}/config}, which
 * always creates them in the RUNNING state. To deploy a new connector directly in another state (e.g. STOPPED or
 * PAUSED), the native {@code initial_state} attribute of {@code POST /connectors} must be used. This avoids starting
 * the connector (and assigning its tasks) before stopping it, and needs a single HTTP call instead of two.
 *
 * <p>Used by {@code ConnectorAsyncExecutor} only for the first deployment of a connector that defines
 * {@code spec.initialState}. Requires Kafka Connect 3.7+.
 *
 * @param name The connector name
 * @param config The connector configuration
 * @param initialState The initial state of the connector
 */
@Builder
@Serdeable
@JsonInclude(JsonInclude.Include.NON_NULL)
public record CreateConnectorRequest(
        String name,
        Map<String, String> config,
        @JsonProperty("initial_state") Connector.InitialState initialState) {}
