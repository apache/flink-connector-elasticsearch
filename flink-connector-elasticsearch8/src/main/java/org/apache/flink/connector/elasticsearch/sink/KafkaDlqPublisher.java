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
import co.elastic.clients.util.BinaryData;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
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
        configureRetryProperties(properties);
        return new KafkaProducer<>(properties);
    }

    static void configureRetryProperties(java.util.Properties properties) {
        properties.putIfAbsent(ProducerConfig.RETRIES_CONFIG, "3");
        properties.putIfAbsent(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
    }

    CompletableFuture<Void> send(Operation operation, BulkResponseItem failure) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            BulkOperation bulk = new BulkOperation(operation.getBulkOperationVariant());
            Object document = document(bulk);
            publish(
                    "destination_write",
                    bulk._kind().name().toLowerCase(java.util.Locale.ROOT),
                    index(bulk),
                    id(bulk),
                    serializeValue(document),
                    serializeBulkOperation(bulk),
                    failure.status(),
                    failure.error().type(),
                    failure.error().reason(),
                    Elasticsearch8AsyncWriter.failureSummary(failure),
                    null,
                    null,
                    result);
        } catch (Exception error) {
            result.completeExceptionally(error);
        }
        return result;
    }

    CompletableFuture<Void> sendConversionFailure(Operation operation) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            Map<String, Object> document = operation.getConversionFailureDocument();
            publish(
                    "record_conversion",
                    operation.getConversionFailureAction(),
                    null,
                    null,
                    serializeValue(document),
                    null,
                    null,
                    "record_conversion",
                    operation.getConversionFailureMessage(),
                    operation.getConversionFailureMessage(),
                    mapper.writeValueAsString(document),
                    operation.getConversionFailureSourceRowKind(),
                    result);
        } catch (Exception error) {
            result.completeExceptionally(error);
        }
        return result;
    }

    private void publish(
            String stage,
            String operation,
            String index,
            String id,
            String value,
            String operationJson,
            Integer status,
            String errorType,
            String errorReason,
            String errorMessage,
            String sourceDocument,
            String sourceRowKind,
            CompletableFuture<Void> result)
            throws Exception {
        String dlqId =
                stableId(
                        stage,
                        operation,
                        index,
                        id,
                        canonicalJson(value),
                        canonicalNdJson(operationJson),
                        canonicalJson(sourceDocument),
                        status == null ? "" : status.toString(),
                        errorType,
                        sourceRowKind);
        ObjectNode payload = mapper.createObjectNode();
        payload.put("payload_version", 1);
        payload.put("dlq_id", dlqId);
        payload.put("stage", stage);
        payload.put("step", stage);
        payload.put("operation", operation);
        putNullable(payload, "index", index);
        putNullable(payload, "id", id);
        putNullable(payload, "value", value);
        putNullable(payload, "operation_json", operationJson);
        putNullable(payload, "source_document", sourceDocument);
        putNullable(payload, "source_row_kind", sourceRowKind);
        if (status == null) {
            payload.putNull("http_status");
        } else {
            payload.put("http_status", status);
        }
        putNullable(payload, "error_type", errorType);
        putNullable(payload, "error_reason", errorReason);
        payload.put("error_message", errorMessage);
        payload.put("occurred_at", Instant.now().toString());
        producer.send(
                new ProducerRecord<>(topic, dlqId, mapper.writeValueAsString(payload)),
                (metadata, error) -> {
                    if (error == null) {
                        result.complete(null);
                    } else {
                        result.completeExceptionally(error);
                    }
                });
    }

    private Object document(BulkOperation bulk) {
        switch (bulk._kind()) {
            case Index:
                return bulk.index().document();
            case Create:
                return bulk.create().document();
            case Update:
                if (bulk.update().action() == null) {
                    return null;
                }
                Object document = bulk.update().action().doc();
                return document == null ? bulk.update().action().upsert() : document;
            case Delete:
                return null;
            default:
                throw new IllegalArgumentException("Unsupported Elasticsearch operation");
        }
    }

    private String serializeValue(Object document) throws Exception {
        if (document == null) {
            if (valueField != null) {
                throw new IllegalArgumentException(
                        "sink.dlq.value-field requires an operation document: " + valueField);
            }
            return null;
        }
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
            return (String) selected;
        }
        if (document instanceof JsonpSerializable) {
            StringWriter out = new StringWriter();
            try (var generator = jsonpMapper.jsonProvider().createGenerator(out)) {
                ((JsonpSerializable) document).serialize(generator, jsonpMapper);
            }
            return out.toString();
        }
        return mapper.writeValueAsString(document);
    }

    private String serializeBulkOperation(BulkOperation operation) throws Exception {
        StringBuilder serialized = new StringBuilder();
        var serializables = operation._serializables();
        while (serializables.hasNext()) {
            Object value = serializables.next();
            if (value == null) {
                continue;
            }
            if (serialized.length() > 0) {
                serialized.append('\n');
            }
            serialized.append(serializeJsonValue(value));
        }
        if (serialized.length() > 0) {
            serialized.append('\n');
        }
        return serialized.toString();
    }

    private String serializeJsonValue(Object value) throws Exception {
        if (value instanceof BinaryData) {
            try (var input = ((BinaryData) value).asInputStream()) {
                return new String(input.readAllBytes(), StandardCharsets.UTF_8);
            }
        }
        if (value instanceof JsonpSerializable) {
            StringWriter out = new StringWriter();
            try (var generator = jsonpMapper.jsonProvider().createGenerator(out)) {
                ((JsonpSerializable) value).serialize(generator, jsonpMapper);
            }
            return out.toString();
        }
        return mapper.writeValueAsString(value);
    }

    private static String index(BulkOperation operation) {
        switch (operation._kind()) {
            case Index:
                return operation.index().index();
            case Create:
                return operation.create().index();
            case Update:
                return operation.update().index();
            case Delete:
                return operation.delete().index();
            default:
                return null;
        }
    }

    private static String id(BulkOperation operation) {
        switch (operation._kind()) {
            case Index:
                return operation.index().id();
            case Create:
                return operation.create().id();
            case Update:
                return operation.update().id();
            case Delete:
                return operation.delete().id();
            default:
                return null;
        }
    }

    private static void putNullable(
            com.fasterxml.jackson.databind.node.ObjectNode payload, String key, String value) {
        if (value == null) {
            payload.putNull(key);
        } else {
            payload.put(key, value);
        }
    }

    private static String stableId(String... values) throws NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        for (String value : values) {
            digest.update((value == null ? "" : value).getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
        }
        byte[] hash = digest.digest();
        char[] hexadecimal = new char[hash.length * 2];
        for (int i = 0; i < hash.length; i++) {
            int value = hash[i] & 0xff;
            hexadecimal[i * 2] = Character.forDigit(value >>> 4, 16);
            hexadecimal[i * 2 + 1] = Character.forDigit(value & 0x0f, 16);
        }
        return new String(hexadecimal);
    }

    private String canonicalNdJson(String ndJson) {
        if (ndJson == null) {
            return "";
        }
        String[] lines = ndJson.split("\\n", -1);
        StringBuilder canonical = new StringBuilder();
        for (String line : lines) {
            if (canonical.length() > 0) {
                canonical.append('\n');
            }
            canonical.append(canonicalJson(line));
        }
        return canonical.toString();
    }

    private String canonicalJson(String json) {
        if (json == null) {
            return "";
        }
        try {
            return mapper.writeValueAsString(canonicalize(mapper.readTree(json)));
        } catch (Exception notJson) {
            return json;
        }
    }

    private JsonNode canonicalize(JsonNode node) {
        if (node.isObject()) {
            ObjectNode sorted = mapper.createObjectNode();
            TreeMap<String, JsonNode> fields = new TreeMap<>();
            node.fields().forEachRemaining(entry -> fields.put(entry.getKey(), entry.getValue()));
            fields.forEach((key, value) -> sorted.set(key, canonicalize(value)));
            return sorted;
        }
        if (node.isArray()) {
            var array = mapper.createArrayNode();
            node.forEach(value -> array.add(canonicalize(value)));
            return array;
        }
        return node;
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(30));
    }
}
