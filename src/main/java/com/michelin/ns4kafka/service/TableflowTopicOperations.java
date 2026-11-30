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

import com.michelin.ns4kafka.model.TableflowTopic;
import jakarta.inject.Singleton;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

/** Orders executor and delete operations on the same stored Tableflow topic in this instance. */
@Singleton
public class TableflowTopicOperations {
    private final Map<String, Sinks.Empty<Void>> pending = new ConcurrentHashMap<>();

    /**
     * Run after any earlier operation for this cluster and topic has finished.
     *
     * @param topic The Tableflow topic
     * @param operation The operation to perform
     * @param <T> The result type
     * @return The result of the operation
     */
    public <T> Mono<T> run(TableflowTopic topic, Supplier<Mono<T>> operation) {
        return Mono.defer(() -> {
            String key =
                    topic.getMetadata().getCluster() + "/" + topic.getMetadata().getName();
            Sinks.Empty<Void> finished = Sinks.empty();
            Sinks.Empty<Void> previous = pending.put(key, finished);
            Mono<Void> ready = previous == null ? Mono.empty() : previous.asMono();
            return ready.then(Mono.defer(operation))
                    .doFinally(_ -> {
                        pending.remove(key, finished);
                        finished.tryEmitEmpty();
                    })
                    // Finish the provider and store writes even if the requesting client disconnects.
                    .cache();
        });
    }
}
