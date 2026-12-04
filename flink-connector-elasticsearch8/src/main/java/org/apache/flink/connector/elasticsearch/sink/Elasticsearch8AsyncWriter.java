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

import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.sink.writer.AsyncSinkWriter;
import org.apache.flink.connector.base.sink.writer.BufferedRequestState;
import org.apache.flink.connector.base.sink.writer.ElementConverter;
import org.apache.flink.connector.base.sink.writer.ResultHandler;
import org.apache.flink.connector.base.sink.writer.config.AsyncSinkWriterConfiguration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.util.FlinkRuntimeException;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.OperationType;
import org.apache.http.ConnectionClosedException;
import org.apache.http.NoHttpResponseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLException;

import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Elasticsearch8AsyncWriter Apache Flink's Async Sink Writer that submits Operations into an
 * Elasticsearch cluster.
 *
 * @param <InputT> type of Operations
 */
public class Elasticsearch8AsyncWriter<InputT> extends AsyncSinkWriter<InputT, Operation> {
    private static final Logger LOG = LoggerFactory.getLogger(Elasticsearch8AsyncWriter.class);

    private final ElasticsearchAsyncClient esClient;

    private boolean close = false;

    private final Counter numRecordsOutErrorsCounter;

    /**
     * A counter to track number of records that are returned by Elasticsearch as failed and then
     * retried by this writer.
     */
    private final Counter numRecordsSendPartialFailureCounter;

    /** A counter to track the number of bulk requests that are sent to Elasticsearch. */
    private final Counter numRequestSubmittedCounter;

    private final Counter numVersionConflictsIgnoredCounter;

    private final VersionConflictPolicy versionConflictPolicy;

    private final OperationSerializer operationSerializer;
    private final KafkaDlqPublisher dlqPublisher;

    public Elasticsearch8AsyncWriter(
            ElementConverter<InputT, Operation> elementConverter,
            WriterInitContext context,
            int maxBatchSize,
            int maxInFlightRequests,
            int maxBufferedRequests,
            long maxBatchSizeInBytes,
            long maxTimeInBufferMS,
            long maxRecordSizeInBytes,
            NetworkConfig networkConfig,
            Collection<BufferedRequestState<Operation>> state) {
        this(
                elementConverter,
                context,
                maxBatchSize,
                maxInFlightRequests,
                maxBufferedRequests,
                maxBatchSizeInBytes,
                maxTimeInBufferMS,
                maxRecordSizeInBytes,
                networkConfig,
                state,
                VersionConflictPolicy.FAIL);
    }

    public Elasticsearch8AsyncWriter(
            ElementConverter<InputT, Operation> elementConverter,
            WriterInitContext context,
            int maxBatchSize,
            int maxInFlightRequests,
            int maxBufferedRequests,
            long maxBatchSizeInBytes,
            long maxTimeInBufferMS,
            long maxRecordSizeInBytes,
            NetworkConfig networkConfig,
            Collection<BufferedRequestState<Operation>> state,
            VersionConflictPolicy versionConflictPolicy) {
        this(
                elementConverter,
                context,
                maxBatchSize,
                maxInFlightRequests,
                maxBufferedRequests,
                maxBatchSizeInBytes,
                maxTimeInBufferMS,
                maxRecordSizeInBytes,
                networkConfig,
                state,
                versionConflictPolicy,
                (KafkaDlqConfig) null);
    }

    public Elasticsearch8AsyncWriter(
            ElementConverter<InputT, Operation> elementConverter,
            WriterInitContext context,
            int maxBatchSize,
            int maxInFlightRequests,
            int maxBufferedRequests,
            long maxBatchSizeInBytes,
            long maxTimeInBufferMS,
            long maxRecordSizeInBytes,
            NetworkConfig networkConfig,
            Collection<BufferedRequestState<Operation>> state,
            VersionConflictPolicy versionConflictPolicy,
            KafkaDlqConfig dlqConfig) {
        this(
                elementConverter,
                context,
                maxBatchSize,
                maxInFlightRequests,
                maxBufferedRequests,
                maxBatchSizeInBytes,
                maxTimeInBufferMS,
                maxRecordSizeInBytes,
                networkConfig,
                state,
                versionConflictPolicy,
                dlqConfig == null ? null : new KafkaDlqPublisher(dlqConfig));
    }

    Elasticsearch8AsyncWriter(
            ElementConverter<InputT, Operation> elementConverter,
            WriterInitContext context,
            int maxBatchSize,
            int maxInFlightRequests,
            int maxBufferedRequests,
            long maxBatchSizeInBytes,
            long maxTimeInBufferMS,
            long maxRecordSizeInBytes,
            NetworkConfig networkConfig,
            Collection<BufferedRequestState<Operation>> state,
            VersionConflictPolicy versionConflictPolicy,
            KafkaDlqPublisher dlqPublisher) {
        super(
                elementConverter,
                context,
                AsyncSinkWriterConfiguration.builder()
                        .setMaxBatchSize(maxBatchSize)
                        .setMaxBatchSizeInBytes(maxBatchSizeInBytes)
                        .setMaxInFlightRequests(maxInFlightRequests)
                        .setMaxBufferedRequests(maxBufferedRequests)
                        .setMaxTimeInBufferMS(maxTimeInBufferMS)
                        .setMaxRecordSizeInBytes(maxRecordSizeInBytes)
                        // Retrying on timeout could bypass an outstanding Kafka acknowledgement.
                        .setFailOnTimeout(dlqPublisher != null)
                        .build(),
                state);

        this.esClient = networkConfig.createEsClient();
        final SinkWriterMetricGroup metricGroup = context.metricGroup();
        checkNotNull(metricGroup);

        this.numRecordsOutErrorsCounter = metricGroup.getNumRecordsOutErrorsCounter();
        this.numRecordsSendPartialFailureCounter =
                metricGroup.counter("numRecordsSendPartialFailure");
        this.numRequestSubmittedCounter = metricGroup.counter("numRequestSubmitted");
        this.numVersionConflictsIgnoredCounter = metricGroup.counter("numVersionConflictsIgnored");
        this.versionConflictPolicy = checkNotNull(versionConflictPolicy);
        this.operationSerializer = new OperationSerializer();
        this.dlqPublisher = dlqPublisher;
    }

    @Override
    protected void submitRequestEntries(
            List<Operation> requestEntries, ResultHandler<Operation> resultHandler) {
        List<Operation> elasticsearchEntries = new ArrayList<>(requestEntries.size());
        List<CompletableFuture<Void>> conversionAcknowledgements = new ArrayList<>();
        for (Operation operation : requestEntries) {
            if (!operation.isConversionFailure()) {
                elasticsearchEntries.add(operation);
                continue;
            }
            numRecordsOutErrorsCounter.inc();
            if (dlqPublisher == null) {
                resultHandler.completeExceptionally(
                        new FlinkRuntimeException(
                                "Elasticsearch record conversion failed and DLQ is disabled: "
                                        + operation.getConversionFailureMessage()));
                return;
            }
            conversionAcknowledgements.add(dlqPublisher.sendConversionFailure(operation));
        }
        CompletableFuture<Void> conversionAcknowledgement =
                CompletableFuture.allOf(
                        conversionAcknowledgements.toArray(new CompletableFuture<?>[0]));

        if (elasticsearchEntries.isEmpty()) {
            completeAfterDlq(
                    new BulkFailureClassification(), conversionAcknowledgement, resultHandler);
            return;
        }

        numRequestSubmittedCounter.inc();
        LOG.debug("submitRequestEntries with {} items", elasticsearchEntries.size());

        BulkRequest.Builder br = new BulkRequest.Builder();
        for (Operation operation : elasticsearchEntries) {
            br.operations(new BulkOperation(operation.getBulkOperationVariant()));
        }

        esClient.bulk(br.build())
                .whenComplete(
                        (response, error) -> {
                            try {
                                if (error != null) {
                                    handleFailedRequest(
                                            elasticsearchEntries,
                                            conversionAcknowledgement,
                                            resultHandler,
                                            error);
                                } else if (response.errors()) {
                                    handlePartiallyFailedRequest(
                                            elasticsearchEntries,
                                            conversionAcknowledgement,
                                            resultHandler,
                                            response);
                                } else {
                                    handleSuccessfulRequest(
                                            conversionAcknowledgement, resultHandler, response);
                                }
                            } catch (Exception callbackError) {
                                resultHandler.completeExceptionally(
                                        new FlinkRuntimeException(
                                                "Failed to handle Elasticsearch bulk response",
                                                callbackError));
                            }
                        });
    }

    private void handleFailedRequest(
            List<Operation> requestEntries,
            CompletableFuture<Void> priorAcknowledgements,
            ResultHandler<Operation> resultHandler,
            Throwable error) {
        Throwable rootCause = unwrap(error);
        LOG.warn(
                "Elasticsearch bulk transport failure: operations={}, errorType={}, reason={}",
                requestEntries.size(),
                rootCause.getClass().getName(),
                rootCause.getMessage(),
                rootCause);
        numRecordsOutErrorsCounter.inc(requestEntries.size());

        if (classifyTransportFailure(rootCause) == FailureDisposition.RETRY) {
            BulkFailureClassification failures = new BulkFailureClassification();
            failures.retryableItems.addAll(requestEntries);
            completeAfterDlq(failures, priorAcknowledgements, resultHandler);
            return;
        }

        resultHandler.completeExceptionally(
                new FlinkRuntimeException(
                        "Non-retryable Elasticsearch bulk transport failure", rootCause));
    }

    private void handlePartiallyFailedRequest(
            List<Operation> requestEntries,
            CompletableFuture<Void> priorAcknowledgements,
            ResultHandler<Operation> resultHandler,
            BulkResponse response) {
        LOG.debug("The BulkRequest has failed partially. Response: {}", response);
        BulkFailureClassification failures =
                classifyFailedResponse(
                        requestEntries, response, versionConflictPolicy, dlqPublisher != null);
        numRecordsOutErrorsCounter.inc(failures.failureCount);
        numRecordsSendPartialFailureCounter.inc(failures.retryableItems.size());
        numVersionConflictsIgnoredCounter.inc(failures.ignoredCount);
        LOG.info(
                "The BulkRequest with {} operation(s) has {} failure(s), of which {} are "
                        + "retryable and {} version conflict(s) ignored. It took {}ms",
                requestEntries.size(),
                failures.failureCount,
                failures.retryableItems.size(),
                failures.ignoredCount,
                response.took());

        if (failures.firstIgnoredFailure != null) {
            LOG.warn(
                    "Ignored {} Elasticsearch update version conflict(s); first ignored item: {}",
                    failures.ignoredCount,
                    failureSummary(failures.firstIgnoredFailure));
        }
        if (failures.firstFailedItem != null) {
            logFailedBulkItem(failures.firstFailedItem);
        }
        if (failures.firstDeterministicFailure != null) {
            resultHandler.completeExceptionally(
                    new FlinkRuntimeException(
                            "Non-retryable Elasticsearch bulk item failure: "
                                    + failureSummary(failures.firstDeterministicFailure)));
            return;
        }
        CompletableFuture<?>[] acknowledgements =
                new CompletableFuture<?>[failures.dlqItems.size() + 1];
        acknowledgements[0] = priorAcknowledgements;
        for (int i = 0; i < failures.dlqItems.size(); i++) {
            acknowledgements[i + 1] =
                    dlqPublisher.send(failures.dlqItems.get(i), failures.dlqFailures.get(i));
        }
        completeAfterDlq(failures, CompletableFuture.allOf(acknowledgements), resultHandler);
    }

    static void completeAfterDlq(
            BulkFailureClassification failures,
            CompletableFuture<Void> acknowledgement,
            ResultHandler<Operation> resultHandler) {
        acknowledgement.whenComplete(
                (ignored, error) -> {
                    if (error != null) {
                        resultHandler.completeExceptionally(
                                new FlinkRuntimeException(
                                        "Failed to publish Elasticsearch document to Kafka DLQ",
                                        error));
                    } else if (failures.retryableItems.isEmpty()) {
                        resultHandler.complete();
                    } else {
                        resultHandler.retryForEntries(failures.retryableItems);
                    }
                });
    }

    static BulkFailureClassification classifyFailedResponse(
            List<Operation> requestEntries,
            BulkResponse response,
            VersionConflictPolicy versionConflictPolicy) {
        return classifyFailedResponse(requestEntries, response, versionConflictPolicy, false);
    }

    static BulkFailureClassification classifyFailedResponse(
            List<Operation> requestEntries,
            BulkResponse response,
            VersionConflictPolicy versionConflictPolicy,
            boolean dlqEnabled) {
        if (response.items().size() != requestEntries.size()) {
            throw new IllegalStateException(
                    "Elasticsearch bulk response item count does not match request");
        }
        BulkFailureClassification failures = new BulkFailureClassification();
        for (int i = 0; i < response.items().size(); i++) {
            BulkResponseItem item = response.items().get(i);
            if (item.error() == null) {
                continue;
            }
            failures.failureCount++;
            FailureDisposition disposition =
                    classifyBulkFailure(item, versionConflictPolicy, dlqEnabled);
            if (disposition == FailureDisposition.IGNORE) {
                failures.ignoredCount++;
                if (failures.firstIgnoredFailure == null) {
                    failures.firstIgnoredFailure = item;
                }
                continue;
            }
            if (failures.firstFailedItem == null) {
                failures.firstFailedItem = item;
            }
            switch (disposition) {
                case RETRY:
                    failures.retryableItems.add(requestEntries.get(i));
                    break;
                case DEAD_LETTER:
                    failures.dlqItems.add(requestEntries.get(i));
                    failures.dlqFailures.add(item);
                    break;
                case FATAL:
                    if (failures.firstDeterministicFailure == null) {
                        failures.firstDeterministicFailure = item;
                    }
                    break;
                case IGNORE:
                    break;
            }
        }
        return failures;
    }

    static final class BulkFailureClassification {
        final ArrayList<Operation> retryableItems = new ArrayList<>();
        final ArrayList<Operation> dlqItems = new ArrayList<>();
        final ArrayList<BulkResponseItem> dlqFailures = new ArrayList<>();
        BulkResponseItem firstFailedItem;
        BulkResponseItem firstDeterministicFailure;
        BulkResponseItem firstIgnoredFailure;
        int failureCount;
        int ignoredCount;
    }

    private static void logFailedBulkItem(BulkResponseItem item) {
        LOG.error(
                "Elasticsearch bulk item failed: index={}, id={}, httpStatus={}, "
                        + "errorType={}, reason={}",
                item.index(),
                item.id(),
                item.status(),
                item.error().type(),
                item.error().reason());
    }

    static String failureSummary(BulkResponseItem item) {
        return String.format(
                "index=%s, id=%s, httpStatus=%d, errorType=%s, reason=%s",
                item.index(), item.id(), item.status(), item.error().type(), item.error().reason());
    }

    static boolean isDocumentFailure(BulkResponseItem item) {
        if (item.status() != 400
                || item.error() == null
                || item.operationType() == OperationType.Delete) {
            return false;
        }
        String type = item.error().type();
        return "mapper_parsing_exception".equals(type)
                || "document_parsing_exception".equals(type)
                || "strict_dynamic_mapping_exception".equals(type)
                || "parse_exception".equals(type)
                || "json_parse_exception".equals(type)
                || "script_exception".equals(type);
    }

    static boolean isTransientBulkFailure(BulkResponseItem item) {
        int status = item.status();
        if (status == 408
                || status == 429
                || status == 500
                || status == 502
                || status == 503
                || status == 504) {
            return true;
        }
        String errorType =
                item.error().type() == null ? "" : item.error().type().toLowerCase(Locale.ROOT);
        return errorType.equals("es_rejected_execution_exception")
                || errorType.equals("timeout_exception")
                || errorType.equals("receive_timeout_transport_exception")
                || errorType.equals("connect_transport_exception")
                || errorType.equals("unavailable_shards_exception");
    }

    static FailureDisposition classifyBulkFailure(
            BulkResponseItem item,
            VersionConflictPolicy versionConflictPolicy,
            boolean dlqEnabled) {
        if (versionConflictPolicy == VersionConflictPolicy.IGNORE
                && item.operationType() == OperationType.Update
                && item.status() == 409
                && item.error() != null
                && "version_conflict_engine_exception".equals(item.error().type())) {
            return FailureDisposition.IGNORE;
        }
        if (isTransientBulkFailure(item)) {
            return FailureDisposition.RETRY;
        }
        if (dlqEnabled && isDocumentFailure(item)) {
            return FailureDisposition.DEAD_LETTER;
        }
        return FailureDisposition.FATAL;
    }

    static boolean isTransientTransportFailure(Throwable error) {
        return classifyTransportFailure(error) == FailureDisposition.RETRY;
    }

    static FailureDisposition classifyTransportFailure(Throwable error) {
        Throwable current = error;
        boolean retryableTransportFailure = false;
        while (current != null) {
            if (current instanceof SSLException) {
                return FailureDisposition.FATAL;
            }
            if (current instanceof ConnectException
                    || current instanceof NoRouteToHostException
                    || current instanceof SocketTimeoutException
                    || current instanceof SocketException
                    || current instanceof UnknownHostException
                    || current instanceof NoHttpResponseException
                    || current instanceof ConnectionClosedException) {
                retryableTransportFailure = true;
            }
            current = current.getCause();
        }
        return retryableTransportFailure ? FailureDisposition.RETRY : FailureDisposition.FATAL;
    }

    enum FailureDisposition {
        RETRY,
        DEAD_LETTER,
        FATAL,
        IGNORE
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private void handleSuccessfulRequest(
            CompletableFuture<Void> priorAcknowledgements,
            ResultHandler<Operation> resultHandler,
            BulkResponse response) {
        LOG.debug(
                "The BulkRequest of {} operation(s) completed successfully. It took {}ms",
                response.items().size(),
                response.took());
        completeAfterDlq(new BulkFailureClassification(), priorAcknowledgements, resultHandler);
    }

    @Override
    protected long getSizeInBytes(Operation requestEntry) {
        return operationSerializer.size(requestEntry);
    }

    @Override
    public void close() {
        if (!close) {
            close = true;
            try {
                if (dlqPublisher != null) {
                    dlqPublisher.close();
                }
            } finally {
                try {
                    if (esClient != null && esClient._transport() != null) {
                        esClient._transport().close();
                    }
                } catch (IOException e) {
                    LOG.warn("Failed to close Elasticsearch transport during sink close", e);
                }
            }
        }
    }
}
