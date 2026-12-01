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
package com.michelin.ns4kafka.service.client.confluent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.service.client.confluent.entities.ConfluentCloudErrorResponse;
import io.micronaut.core.type.Argument;
import io.micronaut.http.HttpMethod;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;

@ExtendWith(MockitoExtension.class)
class ConfluentCloudClientTest {
    @Mock
    private HttpClient httpClient;

    @Captor
    private ArgumentCaptor<HttpRequest<?>> requestCaptor;

    private ConfluentCloudClient client;

    @BeforeEach
    void setUp() {
        ManagedClusterProperties cluster = new ManagedClusterProperties("local");
        ManagedClusterProperties.ConfluentCloudProperties cloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        cloud.setEnvironmentId("env-1");
        cloud.setClusterId("lkc-1");
        cloud.setBasicAuthUsername("user");
        cloud.setBasicAuthPassword("password");
        cluster.setConfluentCloud(cloud);
        client = new ConfluentCloudClient(httpClient, List.of(cluster));
    }

    @Test
    void shouldDeleteTableflowTopicInConfiguredCluster() {
        when(httpClient.retrieve(
                        requestCaptor.capture(), eq(Argument.VOID), eq(Argument.of(ConfluentCloudErrorResponse.class))))
                .thenReturn(Mono.empty());

        client.deleteTableflowTopic("local", "ns.orders").block();

        HttpRequest<?> request = requestCaptor.getValue();
        assertEquals(HttpMethod.DELETE, request.getMethod());
        assertEquals("/tableflow/v1/tableflow-topics/ns.orders", request.getPath());
        assertEquals("env-1", request.getParameters().get("environment"));
        assertEquals("lkc-1", request.getParameters().get("spec.kafka_cluster"));
    }

    @Test
    void shouldPreserveConfluentStatusAndErrorDetails() {
        ConfluentCloudErrorResponse body = new ConfluentCloudErrorResponse(List.of(
                new ConfluentCloudErrorResponse.Error("Access denied"),
                new ConfluentCloudErrorResponse.Error("Missing role")));
        HttpClientResponseException error =
                deleteWithError(HttpResponse.status(HttpStatus.FORBIDDEN).body(body));

        assertEquals(HttpStatus.FORBIDDEN, error.getStatus());
        assertEquals("Access denied, Missing role", error.getMessage());
    }

    @Test
    void shouldPreserveOriginalMessageWhenConfluentReturnsNoErrorBody() {
        HttpClientResponseException error = deleteWithError(HttpResponse.notFound());

        assertEquals(HttpStatus.NOT_FOUND, error.getStatus());
        assertEquals("Provider request failed", error.getMessage());
    }

    private HttpClientResponseException deleteWithError(HttpResponse<?> response) {
        when(httpClient.retrieve(any(), eq(Argument.VOID), eq(Argument.of(ConfluentCloudErrorResponse.class))))
                .thenReturn(Mono.error(new HttpClientResponseException("Provider request failed", response)));

        return assertThrows(
                HttpClientResponseException.class,
                () -> client.deleteTableflowTopic("local", "ns.orders").block());
    }
}
