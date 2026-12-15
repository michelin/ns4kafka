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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertLinesMatch;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.michelin.ns4kafka.model.AccessControlEntry;
import com.michelin.ns4kafka.model.Namespace;
import com.michelin.ns4kafka.model.Namespace.NamespaceSpec;
import com.michelin.ns4kafka.model.Resource;
import com.michelin.ns4kafka.model.TableflowTopic;
import com.michelin.ns4kafka.model.Topic;
import com.michelin.ns4kafka.property.ManagedClusterProperties;
import com.michelin.ns4kafka.repository.TableflowTopicRepository;
import com.michelin.ns4kafka.repository.TopicRepository;
import com.michelin.ns4kafka.service.executor.TopicAsyncExecutor;
import io.micronaut.context.ApplicationContext;
import io.micronaut.inject.qualifiers.Qualifiers;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TopicServiceTest {
    @Mock
    AclService aclService;

    @Mock
    TopicRepository topicRepository;

    @Mock
    TableflowTopicRepository tableflowTopicRepository;

    @Mock
    ApplicationContext applicationContext;

    @Mock
    TopicAsyncExecutor topicAsyncExecutor;

    @Mock
    List<ManagedClusterProperties> managedClusterProperties;

    @InjectMocks
    TopicService topicService;

    @Test
    void shouldFindByName() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .spec(NamespaceSpec.builder()
                        .connectClusters(List.of("local-name"))
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .namespace("namespace")
                        .name("ns-topic1")
                        .build())
                .build();

        when(topicRepository.findByName(any(), any())).thenReturn(Optional.of(topic));

        Optional<Topic> actualTopicPrefixed = topicService.findByName(ns, "ns-topic1");
        assertEquals(actualTopicPrefixed.orElse(Topic.builder().build()), topic);
    }

    @Test
    void shouldFindAllForNamespaceWhenEmpty() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .spec(NamespaceSpec.builder()
                        .connectClusters(List.of("local-name"))
                        .build())
                .build();

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(List.of());

        when(topicRepository.findAllForCluster("local")).thenReturn(List.of());

        assertTrue(topicService.findAllForNamespace(ns).isEmpty());
    }

    @Test
    void shouldFindAllForNamespaceWhenNoAcl() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .spec(NamespaceSpec.builder()
                        .connectClusters(List.of("local-name"))
                        .build())
                .build();

        Topic t1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic1").build())
                .build();

        Topic t2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();

        Topic t3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns1-topic1").build())
                .build();

        Topic t4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns2-topic1").build())
                .build();

        when(topicRepository.findAllForCluster("local")).thenReturn(List.of(t1, t2, t3, t4));

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(List.of());

        when(aclService.isResourceCoveredByAcls(any(), anyString())).thenReturn(false);

        assertTrue(topicService.findAllForNamespace(ns).isEmpty());
    }

    @Test
    void shouldFindAllForNamespaceWhenNoAclOnTopic() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .spec(NamespaceSpec.builder()
                        .connectClusters(List.of("local-name"))
                        .build())
                .build();

        Topic t1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic1").build())
                .build();

        Topic t2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();

        Topic t3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns1-topic1").build())
                .build();

        Topic t4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns2-topic1").build())
                .build();

        when(topicRepository.findAllForCluster("local")).thenReturn(List.of(t1, t2, t3, t4));

        // All Ns4Kafka access control entries are not for the topics
        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(List.of(
                        AccessControlEntry.builder()
                                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                        .permission(AccessControlEntry.Permission.OWNER)
                                        .grantedTo("namespace")
                                        .resourcePatternType(AccessControlEntry.ResourcePatternType.LITERAL)
                                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                        .resource("ns-topic5")
                                        .build())
                                .build(),
                        AccessControlEntry.builder()
                                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                        .permission(AccessControlEntry.Permission.OWNER)
                                        .grantedTo("namespace")
                                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                        .resource("ns0-")
                                        .build())
                                .build()));

        when(aclService.isResourceCoveredByAcls(any(), anyString())).thenReturn(false);

        assertTrue(topicService.findAllForNamespace(ns).isEmpty());
    }

    @Test
    void shouldFindAllForNamespace() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .spec(NamespaceSpec.builder()
                        .connectClusters(List.of("local-name"))
                        .build())
                .build();

        Topic t0 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns0-topic1").build())
                .build();

        Topic t1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic1").build())
                .build();

        Topic t2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();

        Topic t3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns1-topic1").build())
                .build();

        Topic t4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns2-topic1").build())
                .build();

        List<AccessControlEntry> acls = List.of(
                AccessControlEntry.builder()
                        .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                .permission(AccessControlEntry.Permission.OWNER)
                                .grantedTo("namespace")
                                .resourcePatternType(AccessControlEntry.ResourcePatternType.LITERAL)
                                .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                .resource("ns0-topic1")
                                .build())
                        .build(),
                AccessControlEntry.builder()
                        .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                .permission(AccessControlEntry.Permission.OWNER)
                                .grantedTo("namespace")
                                .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                                .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                .resource("ns-")
                                .build())
                        .build());

        when(topicRepository.findAllForCluster("local")).thenReturn(List.of(t0, t1, t2, t3, t4));
        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(aclService.isResourceCoveredByAcls(acls, "ns1-topic1")).thenReturn(false);
        when(aclService.isResourceCoveredByAcls(acls, "ns2-topic1")).thenReturn(false);
        when(aclService.isResourceCoveredByAcls(acls, "ns0-topic1")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "ns-topic1")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "ns-topic2")).thenReturn(true);

        assertEquals(List.of(t0, t1, t2), topicService.findAllForNamespace(ns));
    }

    @Test
    void shouldNotFindAnyCollidingTopic() throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .build();

        when(applicationContext.getBean(TopicAsyncExecutor.class, Qualifiers.byName("local")))
                .thenReturn(topicAsyncExecutor);
        when(topicAsyncExecutor.listBrokerTopicNames()).thenReturn(List.of("project2.topic", "project1.other"));

        assertTrue(topicService.findCollidingTopics(ns, topic).isEmpty());
    }

    @Test
    void shouldFindCollidingTopicWhenIdenticalName() throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .build();

        when(applicationContext.getBean(TopicAsyncExecutor.class, Qualifiers.byName("local")))
                .thenReturn(topicAsyncExecutor);
        when(topicAsyncExecutor.listBrokerTopicNames())
                .thenReturn(List.of("project1.topic", "project2.topic", "project1.other"));

        List<String> actual = topicService.findCollidingTopics(ns, topic);

        assertTrue(actual.isEmpty(), "Topic with exactly the same name should not interfere with collision check");
    }

    @Test
    void shouldFindCollidingTopicsWhenCollidingName()
            throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .build();

        when(applicationContext.getBean(TopicAsyncExecutor.class, Qualifiers.byName("local")))
                .thenReturn(topicAsyncExecutor);
        when(topicAsyncExecutor.listBrokerTopicNames()).thenReturn(List.of("project1_topic"));

        List<String> actual = topicService.findCollidingTopics(ns, topic);

        assertEquals(1, actual.size());
        assertLinesMatch(List.of("project1_topic"), actual);
    }

    @Test
    void shouldHandleInterruptedExceptionWhenFindingCollidingTopics()
            throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .build();

        when(applicationContext.getBean(TopicAsyncExecutor.class, Qualifiers.byName("local")))
                .thenReturn(topicAsyncExecutor);
        when(topicAsyncExecutor.listBrokerTopicNames()).thenThrow(new InterruptedException());

        assertThrows(InterruptedException.class, () -> topicService.findCollidingTopics(ns, topic));

        assertTrue(Thread.interrupted());
    }

    @Test
    void shouldHandleOtherExceptionWhenFindingCollidingTopics()
            throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .build();

        when(applicationContext.getBean(TopicAsyncExecutor.class, Qualifiers.byName("local")))
                .thenReturn(topicAsyncExecutor);
        when(topicAsyncExecutor.listBrokerTopicNames()).thenThrow(new RuntimeException("Unknown Error"));

        assertThrows(RuntimeException.class, () -> topicService.findCollidingTopics(ns, topic));
    }

    @Test
    void shouldFindTopicsWithNameParameter() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix.topic1").build())
                .build();

        Topic topic2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix.topic2").build())
                .build();

        Topic topic3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix.topic3").build())
                .build();

        Topic topic4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix2.topic").build())
                .build();

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder()
                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                        .permission(AccessControlEntry.Permission.OWNER)
                        .grantedTo("namespace")
                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                        .resource("prefix.")
                        .build())
                .build());

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(topicRepository.findAllForCluster("local")).thenReturn(List.of(topic1, topic2, topic3, topic4));
        when(aclService.isResourceCoveredByAcls(acls, "prefix.topic1")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "prefix.topic2")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "prefix.topic3")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "prefix2.topic")).thenReturn(false);

        assertEquals(List.of(topic1, topic2, topic3), topicService.findByWildcardName(ns, ""));
        assertEquals(List.of(topic2), topicService.findByWildcardName(ns, "prefix.topic2"));
        assertTrue(topicService.findByWildcardName(ns, "topic2.suffix").isEmpty()); // doesn't exist
        assertTrue(topicService.findByWildcardName(ns, "prefix2.topic").isEmpty()); // no acl
    }

    @Test
    void shouldFindTopicsWithWildcardNameParameter() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix1.topic1").build())
                .build();

        Topic topic2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix1.topic2").build())
                .build();

        Topic topic3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix1.topic3").build())
                .build();

        Topic topic4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix2.topic1").build())
                .build();

        Topic topic5 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("prefix2.topic2").build())
                .build();

        Topic topic6 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("topic1").build())
                .build();

        List<Topic> allTopics = List.of(topic1, topic2, topic3, topic4, topic5, topic6);

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(List.of(
                        AccessControlEntry.builder()
                                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                        .permission(AccessControlEntry.Permission.OWNER)
                                        .grantedTo("namespace")
                                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                        .resource("prefix1.")
                                        .build())
                                .build(),
                        AccessControlEntry.builder()
                                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                        .permission(AccessControlEntry.Permission.OWNER)
                                        .grantedTo("namespace")
                                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                        .resource("prefix2.")
                                        .build())
                                .build(),
                        AccessControlEntry.builder()
                                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                                        .permission(AccessControlEntry.Permission.OWNER)
                                        .grantedTo("namespace")
                                        .resourcePatternType(AccessControlEntry.ResourcePatternType.LITERAL)
                                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                                        .resource("topic1")
                                        .build())
                                .build()));
        when(topicRepository.findAllForCluster("local")).thenReturn(allTopics);
        when(aclService.isResourceCoveredByAcls(any(), any())).thenReturn(true);

        // Find one or multiple topics with wildcard
        assertEquals(List.of(topic1, topic2, topic3), topicService.findByWildcardName(ns, "prefix1.*"));
        assertEquals(List.of(topic1, topic2, topic3), topicService.findByWildcardName(ns, "prefix1.topic?"));
        assertEquals(List.of(topic1, topic4, topic6), topicService.findByWildcardName(ns, "*topic1"));
        assertEquals(List.of(topic1, topic4), topicService.findByWildcardName(ns, "*.topic1"));
        assertEquals(List.of(topic2, topic5), topicService.findByWildcardName(ns, "prefix?.topic2"));
        assertEquals(List.of(topic1, topic2, topic3, topic4, topic5), topicService.findByWildcardName(ns, "*.topic?"));
        assertEquals(List.of(topic1, topic4, topic6), topicService.findByWildcardName(ns, "*topic1*"));
        assertEquals(List.of(topic1, topic2, topic3, topic4, topic5), topicService.findByWildcardName(ns, "*.*"));
        assertEquals(allTopics, topicService.findByWildcardName(ns, "*"));
        assertEquals(allTopics, topicService.findByWildcardName(ns, "********"));
        assertEquals(List.of(topic6), topicService.findByWildcardName(ns, "??????")); // 6-characters topic

        // Find no topics with wildcard
        assertTrue(topicService.findByWildcardName(ns, "prefix3.*").isEmpty()); // no ACL
        assertTrue(topicService.findByWildcardName(ns, "prefix4.*").isEmpty()); // doesn't exist
        assertTrue(topicService.findByWildcardName(ns, "*.???").isEmpty());
        assertTrue(topicService.findByWildcardName(ns, ".*").isEmpty()); // .* is regex
        assertTrue(topicService.findByWildcardName(ns, "......").isEmpty()); // . is regex
    }

    @Test
    void shouldValidateDeleteRecords() {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .configs(Collections.singletonMap("cleanup.policy", "compact"))
                        .build())
                .build();

        List<String> actual = topicService.validateDeleteRecordsTopic(topic);

        assertEquals(1, actual.size());
        assertLinesMatch(
                List.of("Invalid \"delete records\" operation: cannot delete records on a compacted topic. "
                        + "Please delete and recreate the topic."),
                actual);
    }

    @Test
    void shouldValidateDeleteRecordsWhenEmptyCleanUpPolicy() {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("project1.topic").build())
                .spec(Topic.TopicSpec.builder().configs(Collections.emptyMap()).build())
                .build();

        List<String> actual = topicService.validateDeleteRecordsTopic(topic);

        assertEquals(0, actual.size());
    }

    @Test
    void shouldNotValidateUpdateTopicPartitions() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic existing = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("test.topic")
                        .namespace("test")
                        .cluster("local")
                        .build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy", "compact", "min.insync.replicas", "2", "retention.ms", "60000"))
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(6)
                        .configs(Map.of(
                                "cleanup.policy", "compact", "min.insync.replicas", "2", "retention.ms", "60000"))
                        .build())
                .build();

        when(managedClusterProperties.stream()).thenReturn(Stream.of());

        List<String> actual = topicService.validateTopicUpdate(ns, existing, topic);

        assertEquals(1, actual.size());
        assertLinesMatch(List.of("Invalid value \"6\" for field \"partitions\": value is immutable."), actual);
    }

    @Test
    void shouldNotValidateUpdateTopicReplicationFactor() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic existing = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy", "compact", "min.insync.replicas", "2", "retention.ms", "60000"))
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(6)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy", "compact", "min.insync.replicas", "2", "retention.ms", "60000"))
                        .build())
                .build();

        when(managedClusterProperties.stream()).thenReturn(Stream.of());

        List<String> actual = topicService.validateTopicUpdate(ns, existing, topic);

        assertEquals(1, actual.size());
        assertLinesMatch(List.of("Invalid value \"6\" for field \"replication.factor\": value is immutable."), actual);
    }

    @Test
    void shouldValidateUpdateTopicWhenEmptyCleanUpPolicy() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic existing = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of("min.insync.replicas", "2", "retention.ms", "60000"))
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of("min.insync.replicas", "2", "retention.ms", "70000"))
                        .build())
                .build();

        when(managedClusterProperties.stream())
                .thenReturn(Stream.of(
                        new ManagedClusterProperties("local", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD)));

        List<String> actual = topicService.validateTopicUpdate(ns, existing, topic);

        assertEquals(0, actual.size());
    }

    @ParameterizedTest
    @CsvSource(
            value = {
                "compact;delete;CONFLUENT_CLOUD",
                "delete;compact;CONFLUENT_CLOUD",
                "compact;delete,compact;CONFLUENT_CLOUD",
                "compact;delete, compact;CONFLUENT_CLOUD",
                "delete,compact;compact;CONFLUENT_CLOUD",
                "delete, compact;compact;CONFLUENT_CLOUD",
                "delete,compact;delete;CONFLUENT_CLOUD",
                "delete, compact;delete;CONFLUENT_CLOUD",
                "compact;delete;SELF_MANAGED",
                "delete;compact;SELF_MANAGED",
                "compact;delete,compact;SELF_MANAGED",
                "compact;delete, compact;SELF_MANAGED",
                "delete;delete,compact;SELF_MANAGED",
                "delete;delete, compact;SELF_MANAGED",
                "delete,compact;compact;SELF_MANAGED",
                "delete, compact;compact;SELF_MANAGED",
                "delete,compact;delete;SELF_MANAGED"
            },
            delimiterString = ";")
    void shouldValidateUpdateTopicCleanUpPolicy(
            String oldCleanUpPolicy, String newCleanUpPolicy, ManagedClusterProperties.KafkaProvider provider) {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic existing = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy",
                                oldCleanUpPolicy,
                                "min.insync.replicas",
                                "2",
                                "retention.ms",
                                "60000"))
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy",
                                newCleanUpPolicy,
                                "min.insync.replicas",
                                "2",
                                "retention.ms",
                                "60000"))
                        .build())
                .build();

        when(managedClusterProperties.stream()).thenReturn(Stream.of(new ManagedClusterProperties("local", provider)));

        List<String> actual = topicService.validateTopicUpdate(ns, existing, topic);

        assertEquals(0, actual.size());
    }

    @ParameterizedTest
    @CsvSource(
            value = {
                "delete;delete,compact;CONFLUENT_CLOUD",
                "delete;delete, compact;CONFLUENT_CLOUD",
                "delete;compact,delete;CONFLUENT_CLOUD",
                "delete;compact, delete;CONFLUENT_CLOUD"
            },
            delimiterString = ";")
    void shouldNotValidateUpdateTopicCleanUpPolicy(String oldCleanUpPolicy, String newCleanUpPolicy) {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic existing = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy",
                                oldCleanUpPolicy,
                                "min.insync.replicas",
                                "2",
                                "retention.ms",
                                "60000"))
                        .build())
                .build();

        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder().name("test.topic").build())
                .spec(Topic.TopicSpec.builder()
                        .replicationFactor(3)
                        .partitions(3)
                        .configs(Map.of(
                                "cleanup.policy",
                                newCleanUpPolicy,
                                "min.insync.replicas",
                                "2",
                                "retention.ms",
                                "60000"))
                        .build())
                .build();

        when(managedClusterProperties.stream())
                .thenReturn(Stream.of(
                        new ManagedClusterProperties("local", ManagedClusterProperties.KafkaProvider.CONFLUENT_CLOUD)));

        List<String> actual = topicService.validateTopicUpdate(ns, existing, topic);

        assertEquals(1, actual.size());
        assertLinesMatch(
                List.of("Invalid value \"" + newCleanUpPolicy
                        + "\" for field \"cleanup.policy\": altering topic configuration "
                        + "from \"delete\" to \"compact\" and \"delete\" is not currently supported in Confluent Cloud. "
                        + "Please create a new topic instead."),
                actual);
    }

    @Test
    void shouldFindAllTopics() {
        Topic t1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic1").build())
                .build();

        Topic t2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();

        Topic t3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns1-topic1").build())
                .build();

        Topic t4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns2-topic1").build())
                .build();

        when(topicRepository.findAll()).thenReturn(List.of(t1, t2, t3, t4));

        Collection<Topic> topics = topicService.findAll();
        assertEquals(4, topics.size());
    }

    @Test
    void shouldFindAllTopicsByPhase() {
        Topic pending = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic1")
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .build();

        Topic success = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic2")
                        .status(Resource.Metadata.Status.ofSuccess())
                        .build())
                .build();

        Topic noStatus = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic3").build())
                .build();

        when(topicRepository.findAll()).thenReturn(List.of(pending, success, noStatus));

        assertEquals(List.of(pending), topicService.findAllByPhase(Resource.Metadata.Phase.PENDING));
        assertEquals(List.of(), topicService.findAllByPhase(Resource.Metadata.Phase.DELETING));
    }

    @Test
    void shouldFindAllTopicsWhenNoPhaseGiven() {
        Topic pending = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic1")
                        .status(Resource.Metadata.Status.ofPending())
                        .build())
                .build();

        Topic noStatus = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();

        when(topicRepository.findAll()).thenReturn(List.of(pending, noStatus));

        assertEquals(List.of(pending, noStatus), topicService.findAllByPhase(null));
    }

    @Test
    void shouldDeleteTopic() throws ExecutionException, InterruptedException, TimeoutException {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic1")
                        .cluster("cluster")
                        .build())
                .build();

        when(applicationContext.getBean(eq(TopicAsyncExecutor.class), any())).thenReturn(topicAsyncExecutor);

        topicService.delete(topic);

        verify(topicRepository).delete(topic);
        verify(topicAsyncExecutor).deleteTopics(List.of(topic));
    }

    @Test
    void shouldDeleteMultipleTopicsAndTheirAssociatedTableflowTopics()
            throws ExecutionException, InterruptedException, TimeoutException {
        Topic topic1 = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic1")
                        .cluster("cluster")
                        .build())
                .build();

        Topic topic2 = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic2")
                        .cluster("cluster")
                        .build())
                .build();

        List<Topic> topics = List.of(topic1, topic2);
        TableflowTopic tableflowTopic =
                TableflowTopic.builder().metadata(topic2.getMetadata()).build();

        when(applicationContext.getBean(eq(TopicAsyncExecutor.class), any())).thenReturn(topicAsyncExecutor);
        when(tableflowTopicRepository.findByName("cluster", "ns-topic1")).thenReturn(Optional.empty());
        when(tableflowTopicRepository.findByName("cluster", "ns-topic2")).thenReturn(Optional.of(tableflowTopic));

        topicService.deleteTopics(topics);

        verify(topicAsyncExecutor).deleteTopics(topics);
        verify(topicRepository).delete(topic1);
        verify(topicRepository).delete(topic2);
        verify(tableflowTopicRepository).delete(tableflowTopic);
    }

    @Test
    void shouldKeepTopicAndTableflowTopicWhenKafkaDeletionFails()
            throws ExecutionException, InterruptedException, TimeoutException {
        Topic topic = Topic.builder()
                .metadata(Resource.Metadata.builder()
                        .name("ns-topic1")
                        .cluster("cluster")
                        .build())
                .build();

        when(applicationContext.getBean(eq(TopicAsyncExecutor.class), any())).thenReturn(topicAsyncExecutor);
        doThrow(TimeoutException.class).when(topicAsyncExecutor).deleteTopics(List.of(topic));

        assertThrows(TimeoutException.class, () -> topicService.delete(topic));

        verifyNoInteractions(topicRepository, tableflowTopicRepository);
    }

    @Test
    void shouldListUnsynchronizedTopicNames() throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic t1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic1").build())
                .build();

        Topic t2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();

        Topic t3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns1-topic").build())
                .build();

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder()
                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                        .permission(AccessControlEntry.Permission.OWNER)
                        .grantedTo("namespace")
                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                        .resource("ns-")
                        .build())
                .build());

        when(applicationContext.getBean(eq(TopicAsyncExecutor.class), any())).thenReturn(topicAsyncExecutor);
        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);

        when(topicAsyncExecutor.listBrokerTopicNames())
                .thenReturn(List.of(
                        t1.getMetadata().getName(),
                        t2.getMetadata().getName(),
                        t3.getMetadata().getName()));
        when(topicRepository.findByName(any(), any())).thenReturn(Optional.empty());
        when(aclService.isResourceCoveredByAcls(acls, t1.getMetadata().getName()))
                .thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, t2.getMetadata().getName()))
                .thenReturn(false);
        when(aclService.isResourceCoveredByAcls(acls, t3.getMetadata().getName()))
                .thenReturn(false);
        when(topicAsyncExecutor.collectBrokerTopicsFromNames(
                        List.of(t1.getMetadata().getName())))
                .thenReturn(Map.of(t1.getMetadata().getName(), t1));

        List<Topic> actual = topicService.listUnsynchronizedTopicsByWildcardName(ns, "*");

        assertEquals(1, actual.size());
        assertTrue(actual.contains(t1));
    }

    @Test
    void shouldListUnsynchronizedTopicNamesWithWildcardParameter()
            throws ExecutionException, InterruptedException, TimeoutException {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic t1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns1-topic1").build())
                .build();
        Topic t2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .build();
        Topic t3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-not-import").build())
                .build();

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder()
                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                        .permission(AccessControlEntry.Permission.OWNER)
                        .grantedTo("namespace")
                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                        .resource("ns-")
                        .build())
                .build());

        when(applicationContext.getBean(eq(TopicAsyncExecutor.class), any())).thenReturn(topicAsyncExecutor);
        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);

        when(topicAsyncExecutor.listBrokerTopicNames())
                .thenReturn(List.of(
                        t1.getMetadata().getName(),
                        t2.getMetadata().getName(),
                        t3.getMetadata().getName()));
        when(aclService.isResourceCoveredByAcls(acls, t1.getMetadata().getName()))
                .thenReturn(false);
        when(aclService.isResourceCoveredByAcls(acls, t2.getMetadata().getName()))
                .thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, t3.getMetadata().getName()))
                .thenReturn(true);
        when(topicAsyncExecutor.collectBrokerTopicsFromNames(
                        List.of(t2.getMetadata().getName())))
                .thenReturn(Map.of(t2.getMetadata().getName(), t2));

        List<Topic> actual = topicService.listUnsynchronizedTopicsByWildcardName(ns, "ns-topic*");

        assertEquals(1, actual.size());
        assertTrue(actual.contains(t2));
    }

    @Test
    void shouldListTopicsWithNameAndTagsParameters() {
        Namespace ns = Namespace.builder()
                .metadata(Resource.Metadata.builder()
                        .name("namespace")
                        .cluster("local")
                        .build())
                .build();

        Topic topic1 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic1").build())
                .spec(Topic.TopicSpec.builder().tags(List.of("PII", "PROD")).build())
                .build();

        Topic topic2 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic2").build())
                .spec(Topic.TopicSpec.builder().tags(List.of("OPS")).build())
                .build();

        Topic topic3 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-other3").build())
                .spec(Topic.TopicSpec.builder().tags(List.of("GDPR")).build())
                .build();

        Topic topic4 = Topic.builder()
                .metadata(Resource.Metadata.builder().name("ns-topic4").build())
                .spec(Topic.TopicSpec.builder().build())
                .build();

        List<AccessControlEntry> acls = List.of(AccessControlEntry.builder()
                .spec(AccessControlEntry.AccessControlEntrySpec.builder()
                        .permission(AccessControlEntry.Permission.OWNER)
                        .grantedTo("namespace")
                        .resourcePatternType(AccessControlEntry.ResourcePatternType.PREFIXED)
                        .resourceType(AccessControlEntry.ResourceType.TOPIC)
                        .resource("ns-")
                        .build())
                .build());

        when(aclService.findResourceOwnerGrantedToNamespace(ns, AccessControlEntry.ResourceType.TOPIC))
                .thenReturn(acls);
        when(topicRepository.findAllForCluster("local")).thenReturn(List.of(topic1, topic2, topic3, topic4));
        when(aclService.isResourceCoveredByAcls(acls, "ns-topic1")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "ns-topic2")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "ns-other3")).thenReturn(true);
        when(aclService.isResourceCoveredByAcls(acls, "ns-topic4")).thenReturn(true);

        assertEquals(List.of(topic1, topic2, topic3, topic4), topicService.findByWildcardNameAndTags(ns, "*", null));
        assertEquals(
                List.of(topic1, topic2, topic3, topic4), topicService.findByWildcardNameAndTags(ns, "*", List.of()));
        assertEquals(List.of(topic1), topicService.findByWildcardNameAndTags(ns, "*", List.of("pii")));
        assertEquals(List.of(topic1, topic3), topicService.findByWildcardNameAndTags(ns, "*", List.of("PII", "GDPR")));
        assertEquals(List.of(topic1), topicService.findByWildcardNameAndTags(ns, "ns-topic*", List.of("PII", "GDPR")));
        assertEquals(
                List.of(topic1, topic2, topic3, topic4),
                topicService.findByWildcardNameAndTags(ns, "*", List.of(" ", "")));
        assertEquals(
                List.of(topic1, topic3), topicService.findByWildcardNameAndTags(ns, "*", List.of(" PII", "", "GDPR ")));
        assertTrue(topicService
                .findByWildcardNameAndTags(ns, "*", List.of("MISSING"))
                .isEmpty());
    }
}
