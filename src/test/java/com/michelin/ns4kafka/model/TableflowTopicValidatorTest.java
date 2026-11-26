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
import io.micronaut.json.JsonMapper;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TableflowTopicValidatorTest {
    private static TableflowTopic topic(Set<String> formats, String storage) {
        return TableflowTopic.builder()
                .metadata(Resource.Metadata.builder().name("orders").build())
                .spec(TableflowTopic.TableflowTopicSpec.builder()
                        .tableFormats(formats)
                        .storage(
                                storage == null
                                        ? null
                                        : TableflowTopic.Storage.builder()
                                                .kind(storage)
                                                .build())
                        .build())
                .build();
    }

    private static TableflowTopicValidator validator(String... formats) {
        return TableflowTopicValidator.builder()
                .validationConstraints(Map.of(
                        "tableFormats", ResourceValidator.ValidList.in(formats),
                        "storage.kind", ResourceValidator.ValidString.in("Managed")))
                .build();
    }

    @Test
    void shouldAcceptValuesAllowedByTheNamespace() {
        assertFalse(validator("ICEBERG")
                .validate(topic(Set.of("ICEBERG"), "Managed"))
                .hasErrors());
    }

    @Test
    void shouldValidateSnapshotRetentionAgainstNamespaceConstraints() {
        TableflowTopic topic = topic(Set.of("ICEBERG"), "Managed");
        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("retentionMs", ResourceValidator.Range.between(86_400_000, 172_800_000)))
                .build();

        topic.getSpec().setRetentionMs(172_800_000L);
        assertFalse(validator.validate(topic).hasErrors());

        topic.getSpec().setRetentionMs(604_800_000L);
        assertTrue(validator.validate(topic).errors().getFirst().contains("retentionMs"));
    }

    @Test
    void shouldValidateErrorHandlingModeAgainstNamespaceConstraints() {
        TableflowTopic topic = topic(Set.of("ICEBERG"), "Managed");
        TableflowTopicValidator validator = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("errorHandlingMode", ResourceValidator.ValidString.in("SUSPEND", "SKIP")))
                .build();
        TableflowTopic.TableflowTopicSpec existingSpec = TableflowTopic.TableflowTopicSpec.builder()
                .errorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG)
                .build();

        topic.getSpec().setErrorHandlingMode(TableflowTopic.ErrorHandlingMode.SKIP);
        assertFalse(validator.validate(topic).hasErrors());

        topic.getSpec().setErrorHandlingMode(TableflowTopic.ErrorHandlingMode.LOG);
        assertTrue(validator.validate(topic).errors().getFirst().contains("errorHandlingMode"));

        topic.getSpec().setErrorHandlingMode(null);
        assertTrue(validator.validate(topic, existingSpec).errors().getFirst().contains("LOG"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"DELTA", "OTHER", "iceberg"})
    void shouldRejectFormatsOutsideTheNamespaceAllowlist(String format) {
        ValidationResult result = validator("ICEBERG").validate(topic(Set.of(format), "Managed"));

        assertEquals(1, result.errors().size());
        assertTrue(result.errors().getFirst().contains("tableFormats"));
        assertTrue(result.errors().getFirst().contains(format));
    }

    @ParameterizedTest
    @ValueSource(strings = {"ByobAws", "AzureDataLakeStorageGen2", "GoogleCloudStorage", "Custom", "managed", ""})
    void shouldRejectStorageOutsideTheNamespaceAllowlist(String storage) {
        ValidationResult result = validator("ICEBERG").validate(topic(Set.of("ICEBERG"), storage));

        assertEquals(1, result.errors().size());
        assertTrue(result.errors().getFirst().contains("storage.kind"));
    }

    @Test
    void shouldValidateEveryRequestedFormat() {
        assertTrue(validator("ICEBERG")
                .validate(topic(Set.of("ICEBERG", "DELTA"), "Managed"))
                .hasErrors());
        assertFalse(validator("ICEBERG", "DELTA")
                .validate(topic(Set.of("ICEBERG", "DELTA"), "Managed"))
                .hasErrors());
    }

    @Test
    void shouldUseConfiguredValuesRatherThanHardCodedDefaults() {
        TableflowTopicValidator delta = TableflowTopicValidator.builder()
                .validationConstraints(Map.of(
                        "tableFormats", ResourceValidator.ValidList.in("DELTA"),
                        "storage.kind", ResourceValidator.ValidString.in("ByobAws")))
                .build();

        assertFalse(delta.validate(topic(Set.of("DELTA"), "ByobAws")).hasErrors());
        assertEquals(
                2, delta.validate(topic(Set.of("ICEBERG"), "Managed")).errors().size());
    }

    @Test
    void shouldNotAddConstraintsWhenNoneAreConfigured() {
        ValidationResult result = TableflowTopicValidator.builder().build().validate(topic(Set.of("DELTA"), "ByobAws"));

        assertEquals(List.of(), result.errors());
        assertEquals(List.of(), result.warnings());
    }

    @Test
    void shouldReportMissingRequiredConstraintValues() {
        ValidationResult result = validator("ICEBERG").validate(topic(null, null));

        assertEquals(2, result.errors().size());
    }

    @Test
    void shouldKeepSoftValidationFailuresAsWarnings() {
        ResourceValidator.Validator softRule = (name, value) -> {
            throw new FieldValidationException("Prefer Iceberg", true);
        };
        ValidationResult result = TableflowTopicValidator.builder()
                .validationConstraints(Map.of("tableFormats", softRule))
                .build()
                .validate(topic(Set.of("DELTA"), "Managed"));

        assertEquals(List.of(), result.errors());
        assertEquals(List.of("Prefer Iceberg"), result.warnings());
    }

    @Test
    void shouldReadAndRoundTripNamespaceValidationRules() throws Exception {
        JsonMapper mapper = JsonMapper.createDefault();
        Namespace namespace = mapper.readValue("""
                {
                  "metadata": {"name": "sales", "cluster": "cloud"},
                  "spec": {
                    "kafkaUser": "user",
                    "tableflowTopicValidator": {
                      "validationConstraints": {
                        "tableFormats": {"validation-type": "ValidList", "validStrings": ["ICEBERG"]},
                        "storage.kind": {"validation-type": "ValidString", "validStrings": ["Managed"]}
                      }
                    }
                  }
                }
                """, Namespace.class);
        Namespace restored = mapper.readValue(mapper.writeValueAsBytes(namespace), Namespace.class);

        assertEquals(namespace, restored);
        TableflowTopicValidator restoredValidator = restored.getSpec().getTableflowTopicValidator();
        assertFalse(
                restoredValidator.validate(topic(Set.of("ICEBERG"), "Managed")).hasErrors());
        assertTrue(restoredValidator.validate(topic(Set.of("DELTA"), "Managed")).hasErrors());
        assertTrue(
                restoredValidator.validate(topic(Set.of("ICEBERG"), "ByobAws")).hasErrors());
    }
}
