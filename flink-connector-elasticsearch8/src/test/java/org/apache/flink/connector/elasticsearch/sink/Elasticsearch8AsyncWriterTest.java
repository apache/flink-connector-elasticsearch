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

import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.OperationType;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import org.apache.http.ConnectionClosedException;
import org.apache.http.NoHttpResponseException;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLException;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;

class Elasticsearch8AsyncWriterTest {

    @Test
    void classifiesOnlyTransientBulkFailuresAsRetryable() {
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientBulkFailure(
                                failedItem(400, "document_parsing_exception")))
                .isFalse();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientBulkFailure(
                                failedItem(429, "es_rejected_execution_exception")))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientBulkFailure(
                                failedItem(503, "unavailable_shards_exception")))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientBulkFailure(
                                failedItem(400, "timeout_exception")))
                .isTrue();
    }

    @Test
    void classifiesNestedNetworkFailuresAsRetryable() {
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new CompletionException(new ConnectException("unavailable"))))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new RuntimeException(new SocketException("connection reset"))))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new NoHttpResponseException("ES closed connection")))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new ConnectionClosedException("ES closed connection")))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new IllegalArgumentException("invalid request")))
                .isFalse();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new IOException("unclassified io failure")))
                .isFalse();
    }

    @Test
    void retriesSocketAndDnsFailuresButDoesNotRetryTlsFailures() {
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new SocketException("connection reset")))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new UnknownHostException("temporary dns failure")))
                .isTrue();
        assertThat(
                        Elasticsearch8AsyncWriter.isTransientTransportFailure(
                                new SSLException("certificate validation failed")))
                .isFalse();
        SocketException socketFailure = new SocketException("socket failed");
        socketFailure.initCause(new SSLException("bad certificate"));
        assertThat(Elasticsearch8AsyncWriter.isTransientTransportFailure(socketFailure)).isFalse();
    }

    @Test
    void classifiesBulkFailuresByDisposition() {
        assertThat(
                        Elasticsearch8AsyncWriter.classifyBulkFailure(
                                failedItem(429, "es_rejected_execution_exception"),
                                VersionConflictPolicy.FAIL,
                                true))
                .isEqualTo(Elasticsearch8AsyncWriter.FailureDisposition.RETRY);
        assertThat(
                        Elasticsearch8AsyncWriter.classifyBulkFailure(
                                failedItem(400, "mapper_parsing_exception"),
                                VersionConflictPolicy.FAIL,
                                true))
                .isEqualTo(Elasticsearch8AsyncWriter.FailureDisposition.DEAD_LETTER);
        assertThat(
                        Elasticsearch8AsyncWriter.classifyBulkFailure(
                                failedItem(403, "security_exception"),
                                VersionConflictPolicy.FAIL,
                                true))
                .isEqualTo(Elasticsearch8AsyncWriter.FailureDisposition.FATAL);
        assertThat(
                        Elasticsearch8AsyncWriter.classifyBulkFailure(
                                failedItem(
                                        OperationType.Update,
                                        "id",
                                        409,
                                        "version_conflict_engine_exception"),
                                VersionConflictPolicy.IGNORE,
                                true))
                .isEqualTo(Elasticsearch8AsyncWriter.FailureDisposition.IGNORE);
    }

    @Test
    void ignorePolicyDropsOnlyVersionConflictsAndRetriesTransientFailures() {
        Operation conflicted = update("conflicted");
        Operation retryable = update("retryable");
        BulkResponse response =
                new BulkResponse.Builder()
                        .errors(true)
                        .took(1)
                        .items(
                                failedItem(
                                        OperationType.Update,
                                        "conflicted",
                                        409,
                                        "version_conflict_engine_exception"),
                                failedItem(
                                        OperationType.Update,
                                        "retryable",
                                        429,
                                        "es_rejected_execution_exception"))
                        .build();
        Elasticsearch8AsyncWriter.BulkFailureClassification result =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(conflicted, retryable), response, VersionConflictPolicy.IGNORE);

        assertThat(result.retryableItems).containsExactly(retryable);
        assertThat(result.ignoredCount).isEqualTo(1);
        assertThat(result.firstDeterministicFailure).isNull();
    }

    @Test
    void failPolicyKeepsVersionConflictFatal() {
        BulkResponseItem conflict =
                failedItem(
                        OperationType.Update,
                        "conflicted",
                        409,
                        "version_conflict_engine_exception");
        BulkResponse response =
                new BulkResponse.Builder().errors(true).took(1).items(conflict).build();

        Elasticsearch8AsyncWriter.BulkFailureClassification result =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(update("conflicted")), response, VersionConflictPolicy.FAIL);

        assertThat(result.firstDeterministicFailure).isEqualTo(conflict);
        assertThat(result.ignoredCount).isZero();
    }

    @Test
    void ignorePolicyCompletesWhenEveryFailureIsAnUpdateVersionConflict() {
        BulkResponseItem conflict =
                failedItem(
                        OperationType.Update,
                        "conflicted",
                        409,
                        "version_conflict_engine_exception");
        BulkResponse response =
                new BulkResponse.Builder().errors(true).took(1).items(conflict).build();

        Elasticsearch8AsyncWriter.BulkFailureClassification result =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(update("conflicted")), response, VersionConflictPolicy.IGNORE);

        assertThat(result.retryableItems).isEmpty();
        assertThat(result.firstDeterministicFailure).isNull();
        assertThat(result.ignoredCount).isEqualTo(1);
        assertThat(result.failureCount).isEqualTo(1);
    }

    @Test
    void ignorePolicyDoesNotDropOtherConflicts() {
        BulkResponseItem indexConflict =
                failedItem(OperationType.Index, "index", 409, "version_conflict_engine_exception");
        BulkResponseItem otherUpdateConflict =
                failedItem(OperationType.Update, "update", 409, "other_conflict");
        BulkResponse response =
                new BulkResponse.Builder()
                        .errors(true)
                        .took(1)
                        .items(indexConflict, otherUpdateConflict)
                        .build();

        Elasticsearch8AsyncWriter.BulkFailureClassification result =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(update("index"), update("update")),
                        response,
                        VersionConflictPolicy.IGNORE);

        assertThat(result.firstDeterministicFailure).isEqualTo(indexConflict);
        assertThat(result.ignoredCount).isZero();
    }

    @Test
    void routesOnlyDocumentErrorsToDlqWhenEnabled() {
        Operation bad = update("bad");
        Operation busy = update("busy");
        Operation denied = update("denied");
        BulkResponseItem deniedItem = failedItem(403, "security_exception");
        BulkResponse response =
                new BulkResponse.Builder()
                        .errors(true)
                        .took(1)
                        .items(
                                failedItem(400, "document_parsing_exception"),
                                failedItem(429, "es_rejected_execution_exception"),
                                deniedItem)
                        .build();
        Elasticsearch8AsyncWriter.BulkFailureClassification result =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(bad, busy, denied), response, VersionConflictPolicy.IGNORE, true);
        assertThat(result.dlqItems).containsExactly(bad);
        assertThat(result.dlqFailures).hasSize(1);
        assertThat(result.retryableItems).containsExactly(busy);
        assertThat(result.firstDeterministicFailure).isEqualTo(deniedItem);
    }

    @Test
    void disabledDlqKeepsDocumentFailureFatal() {
        BulkResponseItem bad = failedItem(400, "mapper_parsing_exception");
        BulkResponse response = new BulkResponse.Builder().errors(true).took(1).items(bad).build();
        var result =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(update("bad")), response, VersionConflictPolicy.FAIL);
        assertThat(result.firstDeterministicFailure).isEqualTo(bad);
    }

    @Test
    void waitsForDlqBeforeReturningRetryableEntries() {
        var failures = new Elasticsearch8AsyncWriter.BulkFailureClassification();
        Operation busy = update("busy");
        failures.retryableItems.add(busy);
        java.util.concurrent.CompletableFuture<Void> ack =
                new java.util.concurrent.CompletableFuture<>();
        var handler = new RecordingResultHandler();
        Elasticsearch8AsyncWriter.completeAfterDlq(failures, ack, handler);
        assertThat(handler.completed).isFalse();
        assertThat(handler.retries).isEmpty();
        assertThat(handler.failure).isNull();
        ack.complete(null);
        assertThat(handler.retries).containsExactly(busy);
        assertThat(handler.failure).isNull();
    }

    @Test
    void kafkaFailureFailsWriterBeforeCompletingBatch() {
        var failures = new Elasticsearch8AsyncWriter.BulkFailureClassification();
        java.util.concurrent.CompletableFuture<Void> ack =
                new java.util.concurrent.CompletableFuture<>();
        var handler = new RecordingResultHandler();
        Elasticsearch8AsyncWriter.completeAfterDlq(failures, ack, handler);
        assertThat(handler.completed).isFalse();
        ack.completeExceptionally(new IOException("Kafka unavailable"));
        assertThat(handler.failure).hasMessageContaining("Kafka DLQ");
        assertThat(handler.completed).isFalse();
        assertThat(handler.retries).isEmpty();
    }

    private static class RecordingResultHandler
            implements org.apache.flink.connector.base.sink.writer.ResultHandler<Operation> {
        boolean completed;
        Exception failure;
        java.util.List<Operation> retries = java.util.Collections.emptyList();

        @Override
        public void complete() {
            completed = true;
        }

        @Override
        public void completeExceptionally(Exception error) {
            failure = error;
        }

        @Override
        public void retryForEntries(java.util.List<Operation> entries) {
            retries = entries;
        }
    }

    @Test
    void documentErrorAllowlistExcludesOperationalAndUnknownErrors() {
        for (String type :
                List.of(
                        "mapper_parsing_exception",
                        "document_parsing_exception",
                        "strict_dynamic_mapping_exception",
                        "parse_exception",
                        "json_parse_exception",
                        "script_exception")) {
            assertThat(Elasticsearch8AsyncWriter.isDocumentFailure(failedItem(400, type))).isTrue();
        }
        for (String type :
                List.of(
                        "security_exception",
                        "index_not_found_exception",
                        "illegal_argument_exception",
                        "unknown_exception")) {
            assertThat(Elasticsearch8AsyncWriter.isDocumentFailure(failedItem(400, type)))
                    .isFalse();
        }
        assertThat(
                        Elasticsearch8AsyncWriter.isDocumentFailure(
                                failedItem(429, "mapper_parsing_exception")))
                .isFalse();
        var conflict =
                failedItem(OperationType.Update, "id", 409, "version_conflict_engine_exception");
        var response = new BulkResponse.Builder().errors(true).took(1).items(conflict).build();
        assertThat(
                        Elasticsearch8AsyncWriter.classifyFailedResponse(
                                        List.of(update("id")),
                                        response,
                                        VersionConflictPolicy.FAIL,
                                        true)
                                .firstDeterministicFailure)
                .isEqualTo(conflict);
        assertThat(
                        Elasticsearch8AsyncWriter.classifyFailedResponse(
                                        List.of(update("id")),
                                        response,
                                        VersionConflictPolicy.IGNORE,
                                        true)
                                .dlqItems)
                .isEmpty();
    }

    @Test
    void mixedBulkRoutesOnlyTheFailedDocument() {
        Operation good = update("good");
        Operation bad = update("bad");
        Operation busy = update("busy");
        var response =
                new BulkResponse.Builder()
                        .errors(true)
                        .took(1)
                        .items(
                                new BulkResponseItem.Builder()
                                        .operationType(OperationType.Index)
                                        .index("test-index")
                                        .status(201)
                                        .build(),
                                failedItem(400, "mapper_parsing_exception"),
                                failedItem(429, "es_rejected_execution_exception"))
                        .build();
        var failures =
                Elasticsearch8AsyncWriter.classifyFailedResponse(
                        List.of(good, bad, busy), response, VersionConflictPolicy.FAIL, true);
        assertThat(failures.dlqItems).containsExactly(bad);
        assertThat(failures.retryableItems).containsExactly(busy);
        assertThat(failures.firstDeterministicFailure).isNull();
    }

    private static Operation update(String id) {
        return new Operation(
                new UpdateOperation.Builder<Map<String, String>, Map<String, String>>()
                        .index("test-index")
                        .id(id)
                        .action(action -> action.doc(Map.of("value", id)))
                        .build());
    }

    private static BulkResponseItem failedItem(
            OperationType operationType, String id, int status, String errorType) {
        return new BulkResponseItem.Builder()
                .operationType(operationType)
                .index("test-index")
                .id(id)
                .status(status)
                .error(error -> error.type(errorType).reason("test failure"))
                .build();
    }

    private static BulkResponseItem failedItem(int status, String errorType) {
        return failedItem(OperationType.Index, "test-id", status, errorType);
    }
}
