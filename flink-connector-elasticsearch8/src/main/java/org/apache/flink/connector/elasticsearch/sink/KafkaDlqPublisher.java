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

import org.apache.flink.annotation.Internal;

import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.json.JsonpSerializable;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.StringWriter;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Publishes failed documents and completes only after Kafka acknowledges the record. */
@Internal
final class KafkaDlqPublisher implements AutoCloseable {
    private final String topic;
    private final String valueField;
    private final Producer<String, String> producer;
    private final ObjectMapper mapper = NetworkConfig.createObjectMapper();
    private final JacksonJsonpMapper jsonpMapper = new JacksonJsonpMapper(mapper);

    KafkaDlqPublisher(KafkaDlqConfig config) {
        this(config.getTopic(), createProducer(config), config.getValueField());
    }

    KafkaDlqPublisher(String topic, Producer<String, String> producer) {
        this(topic, producer, null);
    }

    KafkaDlqPublisher(String topic, Producer<String, String> producer, String valueField) {
        this.valueField = valueField;
        this.topic = topic;
        this.producer = producer;
    }

    private static Producer<String, String> createProducer(KafkaDlqConfig config) {
        var properties = config.getProperties();
        properties.setProperty(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(properties);
    }

    CompletableFuture<Void> send(Operation operation, BulkResponseItem failure) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            BulkOperation bulk = new BulkOperation(operation.getBulkOperationVariant());
            Object document;
            switch (bulk._kind()) {
                case Index:
                    document = bulk.index().document();
                    break;
                case Create:
                    document = bulk.create().document();
                    break;
                case Update:
                    if (bulk.update().action() == null) {
                        throw new IllegalArgumentException(
                                "Cannot extract document from binary update");
                    }
                    document = bulk.update().action().doc();
                    if (document == null) {
                        document = bulk.update().action().upsert();
                    }
                    if (document == null) {
                        throw new IllegalArgumentException(
                                "Cannot extract document from script-only update");
                    }
                    break;
                default:
                    throw new IllegalArgumentException("DLQ supports document operations only");
            }
            String value;
            if (valueField != null) {
                if (!(document instanceof Map)) {
                    throw new IllegalArgumentException(
                            "sink.dlq.value-field requires a Map document: " + valueField);
                }
                Map<?, ?> fields = (Map<?, ?>) document;
                if (!fields.containsKey(valueField)) {
                    throw new IllegalArgumentException(
                            "DLQ value field is missing from document: " + valueField);
                }
                Object selected = fields.get(valueField);
                if (selected != null && !(selected instanceof String)) {
                    throw new IllegalArgumentException(
                            "DLQ value field must contain a String or null: " + valueField);
                }
                value = (String) selected;
            } else if (document instanceof JsonpSerializable) {
                StringWriter out = new StringWriter();
                try (var generator = jsonpMapper.jsonProvider().createGenerator(out)) {
                    ((JsonpSerializable) document).serialize(generator, jsonpMapper);
                }
                value = out.toString();
            } else {
                value = mapper.writeValueAsString(document);
            }
            var payload = mapper.createObjectNode();
            payload.put("value", value);
            payload.put("error_message", Elasticsearch8AsyncWriter.failureSummary(failure));
            payload.put("step", "destination_write");
            producer.send(
                    new ProducerRecord<>(topic, failure.id(), mapper.writeValueAsString(payload)),
                    (metadata, error) -> {
                        if (error == null) {
                            result.complete(null);
                        } else {
                            result.completeExceptionally(error);
                        }
                    });
        } catch (Exception error) {
            result.completeExceptionally(error);
        }
        return result;
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(30));
    }
}
