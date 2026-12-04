/*
 *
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
 *
 */

package org.apache.flink.connector.elasticsearch.sink;

import org.apache.flink.connector.base.sink.writer.TestSinkInitContext;
import org.apache.flink.connector.base.sink.writer.config.AsyncSinkWriterConfiguration;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.IndexOperation;
import co.elastic.clients.elasticsearch.core.bulk.OperationType;
import co.elastic.clients.transport.ElasticsearchTransport;
import org.apache.http.HttpHost;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Elasticsearch8DlqTimeoutTest {
    @Test
    void conversionFailureGoesToDlqWhileValidEntriesStillReachElasticsearch() throws Exception {
        var context = new TestSinkInitContext();
        MockProducer<String, String> producer =
                new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
        List<BulkRequest> requests = new ArrayList<>();
        var success =
                new BulkResponseItem.Builder()
                        .operationType(OperationType.Index)
                        .index("users")
                        .id("good")
                        .status(201)
                        .build();
        var response = new BulkResponse.Builder().errors(false).took(1).items(success).build();
        NetworkConfig network =
                new NetworkConfig(
                        List.of(new HttpHost("localhost", 9200)),
                        null,
                        null,
                        Collections.emptyList(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        null) {
                    @Override
                    public ElasticsearchAsyncClient createEsClient() {
                        return new ElasticsearchAsyncClient((ElasticsearchTransport) null) {
                            @Override
                            public CompletableFuture<BulkResponse> bulk(BulkRequest request) {
                                requests.add(request);
                                return CompletableFuture.completedFuture(response);
                            }
                        };
                    }
                };
        Operation conversionFailure =
                Operation.conversionFailure(
                        Map.of("id", "bad", "value", "original"), "invalid index expression");
        Operation validOperation =
                new Operation(
                        new IndexOperation.Builder<Map<String, String>>()
                                .index("users")
                                .id("good")
                                .document(Map.of("value", "valid"))
                                .build());

        try (var writer =
                new Elasticsearch8AsyncWriter<Operation>(
                        (value, ignored) -> value,
                        context,
                        2,
                        1,
                        10,
                        1024 * 1024,
                        60000,
                        1024 * 1024,
                        network,
                        Collections.emptyList(),
                        VersionConflictPolicy.FAIL,
                        new KafkaDlqPublisher("dlq", producer))) {
            writer.write(conversionFailure, null);
            writer.write(validOperation, null);

            assertThat(requests).hasSize(1);
            assertThat(requests.get(0).operations()).hasSize(1);
            assertThat(producer.history()).hasSize(1);
            assertThat(producer.history().get(0).value()).contains("record_conversion", "original");
            producer.completeNext();
        }
    }

    @Test
    void pendingKafkaAcknowledgementCannotBeBypassedByRequestTimeout() throws Exception {
        var context = new TestSinkInitContext();
        MockProducer<String, String> producer =
                new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
        var failure =
                new BulkResponseItem.Builder()
                        .operationType(OperationType.Index)
                        .index("users")
                        .id("42")
                        .status(400)
                        .error(e -> e.type("mapper_parsing_exception").reason("bad age"))
                        .build();
        var response = new BulkResponse.Builder().errors(true).took(1).items(failure).build();
        NetworkConfig network =
                new NetworkConfig(
                        List.of(new HttpHost("localhost", 9200)),
                        null,
                        null,
                        Collections.emptyList(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        null) {
                    @Override
                    public ElasticsearchAsyncClient createEsClient() {
                        return new ElasticsearchAsyncClient((ElasticsearchTransport) null) {
                            @Override
                            public CompletableFuture<BulkResponse> bulk(BulkRequest request) {
                                return CompletableFuture.completedFuture(response);
                            }
                        };
                    }
                };
        Operation operation =
                new Operation(
                        new IndexOperation.Builder<Map<String, String>>()
                                .index("users")
                                .id("42")
                                .document(Map.of("age", "bad"))
                                .build());
        try (var writer =
                new Elasticsearch8AsyncWriter<Operation>(
                        (value, ignored) -> value,
                        context,
                        1,
                        1,
                        10,
                        1024 * 1024,
                        60000,
                        1024 * 1024,
                        network,
                        Collections.emptyList(),
                        VersionConflictPolicy.FAIL,
                        new KafkaDlqPublisher("dlq", producer))) {
            writer.write(operation, null);
            assertThat(producer.history()).hasSize(1);
            context.getTestProcessingTimeService()
                    .advance(AsyncSinkWriterConfiguration.DEFAULT_REQUEST_TIMEOUT_MS + 1);
            assertThatThrownBy(
                            () -> {
                                while (context.getMailboxExecutor().tryYield()) {
                                    // Timeout handling schedules the fatal exception in a separate
                                    // mailbox action.
                                }
                            })
                    .hasStackTraceContaining("timeout");
            assertThat(producer.history()).hasSize(1);
        }
    }
}
