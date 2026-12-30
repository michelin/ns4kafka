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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.property.ManagedClusterProperties;
import io.micronaut.core.type.Argument;
import io.micronaut.http.HttpHeaders;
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
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
class ConfluentCloudClientTest {
    @Mock
    HttpClient httpClient;

    ConfluentCloudClient confluentCloudClient;

    @BeforeEach
    void setUp() {
        ManagedClusterProperties.ConfluentCloudProperties confluentCloud =
                new ManagedClusterProperties.ConfluentCloudProperties();
        confluentCloud.setBasicAuthUsername("username");
        confluentCloud.setBasicAuthPassword("password");

        ManagedClusterProperties properties =
                new ManagedClusterProperties("cloud", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD);
        properties.setConfluentCloud(confluentCloud);

        confluentCloudClient = new ConfluentCloudClient(httpClient, List.of(properties));
    }

    @Test
    void shouldDeleteApiKey() {
        mockDeletion(Mono.empty());

        StepVerifier.create(confluentCloudClient.deleteApiKey("cloud", "ABC1")).verifyComplete();
    }

    @Test
    void shouldCompleteWhenApiKeyIsAlreadyDeleted() {
        mockDeletion(Mono.error(new HttpClientResponseException("Not Found", HttpResponse.notFound())));

        StepVerifier.create(confluentCloudClient.deleteApiKey("cloud", "ABC1")).verifyComplete();
    }

    @Test
    void shouldFailWhenConfluentCloudRejectsApiKeyDeletion() {
        HttpClientResponseException error =
                new HttpClientResponseException("Forbidden", HttpResponse.status(HttpStatus.FORBIDDEN));
        mockDeletion(Mono.error(error));

        StepVerifier.create(confluentCloudClient.deleteApiKey("cloud", "ABC1"))
                .expectErrorSatisfies(actual -> assertEquals(error, actual))
                .verify();
    }

    private void mockDeletion(Publisher<Void> result) {
        when(httpClient.retrieve(
                        argThat((HttpRequest<Object> request) -> request.getMethod() == HttpMethod.DELETE
                                && "https://api.confluent.cloud/iam/v2/api-keys/ABC1"
                                        .equals(request.getUri().toString())
                                && request.getHeaders().contains(HttpHeaders.AUTHORIZATION)),
                        eq(Argument.VOID),
                        any(Argument.class)))
                .thenReturn(result);
    }
}
