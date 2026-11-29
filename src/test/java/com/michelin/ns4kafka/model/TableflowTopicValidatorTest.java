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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.michelin.ns4kafka.validation.FieldValidationException;
import com.michelin.ns4kafka.validation.ResourceValidator;
import com.michelin.ns4kafka.validation.TableflowTopicValidator;
import com.michelin.ns4kafka.validation.ValidationResult;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TableflowTopicValidatorTest {
    @Test
    void shouldValidateSnapshotRetentionAgainstNamespaceConstraints() {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("retentionMs", ResourceValidator.Range.between(86400000, 172800000)))
                .build();

        topic.getSpec().setRetentionMs(172800000L);
        assertFalse(validator.validate(topic).hasErrors());

        topic.getSpec().setRetentionMs(604800000L);
        assertTrue(validator.validate(topic).errors().getFirst().contains("retentionMs"));
    }

    @Test
    void shouldValidateSnapshotRetentionAgainstStringConstraints() {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("retentionMs", ResourceValidator.ValidString.in("86400000")))
                .build();

        topic.getSpec().setRetentionMs(86400000L);
        assertFalse(validator.validate(topic).hasErrors());

        topic.getSpec().setRetentionMs(604800000L);
        assertTrue(validator.validate(topic).errors().getFirst().contains("retentionMs"));
    }

    @Test
    void shouldValidateErrorHandlingModeAgainstNamespaceConstraints() {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("errorHandlingMode", ResourceValidator.ValidString.in("SUSPEND", "SKIP")))
                .build();

        topic.getSpec().setErrorHandlingMode(TableflowTopic.ErrorHandlingMode.SKIP);
        assertFalse(validator.validate(topic).hasErrors());

        topic.getSpec().setErrorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG);
        assertTrue(validator.validate(topic).errors().getFirst().contains("errorHandlingMode"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"DELTA", "OTHER", "iceberg"})
    void shouldRejectFormatsOutsideTheNamespaceAllowlist(String format) {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of(format))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of(
                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                .build();

        ValidationResult result = validator.validate(topic);

        assertEquals(1, result.errors().size());
        assertTrue(result.errors().getFirst().contains("tableFormats"));
        assertTrue(result.errors().getFirst().contains(format));
    }

    @ParameterizedTest
    @ValueSource(strings = {"ByobAws", "AzureDataLakeStorageGen2", "GoogleCloudStorage", "Custom", "managed", ""})
    void shouldRejectStorageOutsideTheNamespaceAllowlist(String storage) {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("ICEBERG"))
                        .storage(TableflowTopic.Storage.builder().kind(storage).build())
                        .build())
                .build();

        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of(
                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                .build();

        ValidationResult result = validator.validate(topic);

        assertEquals(1, result.errors().size());
        assertTrue(result.errors().getFirst().contains("storage.kind"));
    }

    @Test
    void shouldReportMissingRequiredConstraintValues() {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder().build())
                .build();

        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of(
                        "tableFormats", ResourceValidator.ValidList.in("ICEBERG"),
                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                .build();

        ValidationResult result = validator.validate(topic);

        assertEquals(2, result.errors().size());
    }

    @Test
    void shouldKeepSoftValidationFailuresAsWarnings() {
        TableflowTopic topic = TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(Set.of("DELTA"))
                        .storage(
                                TableflowTopic.Storage.builder().kind("Managed").build())
                        .build())
                .build();

        ResourceValidator.Validator softRule = (_, _) -> {
            throw new FieldValidationException("Prefer Iceberg", true);
        };

        ValidationResult result = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("tableFormats", softRule))
                .build()
                .validate(topic);

        assertEquals(List.of(), result.errors());
        assertEquals(List.of("Prefer Iceberg"), result.warnings());
    }
}
