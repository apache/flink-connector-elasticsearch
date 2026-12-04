/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.elasticsearch.sink;

import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.CreateOperation;
import co.elastic.clients.elasticsearch.core.bulk.IndexOperation;
import co.elastic.clients.elasticsearch.core.bulk.OperationType;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import co.elastic.clients.json.JsonData;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaDlqPublisherTest {
    @Test
    void serializesDocumentAndErrorAsStringsAndWaitsForAcknowledgement() throws Exception {
        MockProducer<String, String> producer =
                new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
        try (KafkaDlqPublisher publisher = new KafkaDlqPublisher("dlq", producer)) {
            String value = "Tiếng Việt \"quoted\"\nnext line";
            Operation operation =
                    new Operation(
                            new IndexOperation.Builder<Map<String, String>>()
                                    .index("users")
                                    .id("42")
                                    .document(Map.of("name", value))
                                    .build());
            var pending = publisher.send(operation, failure());
            assertThat(pending).isNotDone();
            var record = producer.history().get(0);
            assertThat(record.topic()).isEqualTo("dlq");
            assertThat(record.key()).isEqualTo("42");
            ObjectMapper mapper = new ObjectMapper();
            var json = mapper.readTree(record.value());
            assertThat(json.size()).isEqualTo(3);
            assertThat(json.get("step").asText()).isEqualTo("destination_write");
            assertThat(json.get("value").isTextual()).isTrue();
            assertThat(mapper.readTree(json.get("value").asText()).get("name").asText())
                    .isEqualTo(value);
            assertThat(json.get("error_message").asText())
                    .contains(
                            "400", "mapper_parsing_exception", "bad \"age\"\nline", "users", "42");
            producer.completeNext();
            assertThat(pending).isCompleted();
        }
        assertThat(producer.closed()).isTrue();
    }

    @Test
    void failedKafkaAcknowledgementIsPropagated() {
        MockProducer<String, String> producer =
                new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
        try (KafkaDlqPublisher publisher = new KafkaDlqPublisher("dlq", producer)) {
            var pending =
                    publisher.send(
                            new Operation(
                                    new CreateOperation.Builder<Map<String, Integer>>()
                                            .index("users")
                                            .document(Map.of("age", 3))
                                            .build()),
                            failure());
            RuntimeException unavailable = new RuntimeException("Kafka unavailable");
            producer.errorNext(unavailable);
            assertThatThrownBy(pending::join).hasCause(unavailable);
        }
    }

    @Test
    void extractsUpdateDocumentAndSupportsJsonData() throws Exception {
        MockProducer<String, String> producer =
                new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
        try (KafkaDlqPublisher publisher = new KafkaDlqPublisher("dlq", producer)) {
            var operation =
                    new Operation(
                            new UpdateOperation.Builder<JsonData, JsonData>()
                                    .index("users")
                                    .id("42")
                                    .action(a -> a.doc(JsonData.fromJson("{\"age\":\"bad\"}")))
                                    .build());
            publisher.send(operation, failure()).join();
            var mapper = new ObjectMapper();
            var payload = mapper.readTree(producer.history().get(0).value());
            assertThat(mapper.readTree(payload.get("value").asText()).get("age").asText())
                    .isEqualTo("bad");
        }
    }

    @Test
    void configValidatesAndCopiesProperties() {
        Properties properties = new Properties();
        assertThatThrownBy(() -> new KafkaDlqConfig("dlq", properties))
                .hasMessageContaining("bootstrap.servers");
        properties.setProperty("bootstrap.servers", "localhost:9092");
        assertThatThrownBy(() -> new KafkaDlqConfig(" ", properties)).hasMessageContaining("topic");
        assertThatThrownBy(() -> new KafkaDlqConfig("dlq", properties, " "))
                .hasMessageContaining("value field");
        KafkaDlqConfig config = new KafkaDlqConfig("dlq", properties, "source_payload");
        assertThat(config.getValueField()).isEqualTo("source_payload");
        assertThat(new KafkaDlqConfig("dlq", properties).getValueField()).isNull();
        properties.clear();
        config.getProperties().clear();
        assertThat(config.getProperties().getProperty("bootstrap.servers"))
                .isEqualTo("localhost:9092");
    }

    @Test
    void publishesSelectedFieldVerbatimAndPreservesNull() throws Exception {
        MockProducer<String, String> producer =
                new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
        try (KafkaDlqPublisher publisher =
                new KafkaDlqPublisher("dlq", producer, "source_payload")) {
            Map<String, String> document = new HashMap<>();
            String raw = "Tiếng Việt \"quoted\"\n{\"age\":\"bad\"}";
            document.put("source_payload", raw);
            document.put("other", "not selected");
            var operation =
                    new Operation(
                            new IndexOperation.Builder<Map<String, String>>()
                                    .index("users")
                                    .document(document)
                                    .build());
            publisher.send(operation, failure()).join();
            var mapper = new ObjectMapper();
            var payload = mapper.readTree(producer.history().get(0).value());
            assertThat(payload.get("value").asText()).isEqualTo(raw);
            assertThat(payload.get("step").asText()).isEqualTo("destination_write");
            assertThat(payload.get("error_message").asText()).contains("mapper_parsing_exception");
            document.put("source_payload", null);
            publisher.send(operation, failure()).join();
            assertThat(mapper.readTree(producer.history().get(1).value()).get("value").isNull())
                    .isTrue();
        }
    }

    @Test
    void rejectsInvalidSelectedFieldWithoutPublishing() {
        MockProducer<String, String> producer =
                new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
        try (KafkaDlqPublisher publisher =
                new KafkaDlqPublisher("dlq", producer, "source_payload")) {
            for (Object document :
                    new Object[] {Map.of("other", "value"), Map.of("source_payload", 42), "raw"}) {
                var operation =
                        new Operation(
                                new IndexOperation.Builder<Object>()
                                        .index("users")
                                        .document(document)
                                        .build());
                assertThatThrownBy(() -> publisher.send(operation, failure()).join())
                        .hasCauseInstanceOf(IllegalArgumentException.class);
            }
            assertThat(producer.history()).isEmpty();
        }
    }

    private static BulkResponseItem failure() {
        return new BulkResponseItem.Builder()
                .operationType(OperationType.Index)
                .index("users")
                .id("42")
                .status(400)
                .error(e -> e.type("mapper_parsing_exception").reason("bad \"age\"\nline"))
                .build();
    }
}
