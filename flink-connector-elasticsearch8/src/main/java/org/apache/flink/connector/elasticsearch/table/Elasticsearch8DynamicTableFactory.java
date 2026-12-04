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

package org.apache.flink.connector.elasticsearch.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.connector.base.table.AsyncDynamicTableSinkFactory;
import org.apache.flink.connector.elasticsearch.sink.KafkaDlqConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DeserializationFormatFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.SerializationFormatFactory;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.util.StringUtils;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.BULK_FLUSH_INTERVAL_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.BULK_FLUSH_MAX_ACTIONS_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.BULK_FLUSH_MAX_BUFFERED_ACTIONS_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.BULK_FLUSH_MAX_IN_FLIGHT_ACTIONS_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.BULK_FLUSH_MAX_SIZE_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.CONNECTION_PATH_PREFIX_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.CONNECTION_REQUEST_TIMEOUT;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.CONNECTION_TIMEOUT;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.DELIVERY_GUARANTEE_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.FORMAT_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.HOSTS_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.INDEX_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.KEY_DELIMITER_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.MAX_RECORD_SIZE_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.MAX_RETRIES;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.NUM_CANDIDATES;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.PASSWORD_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.RETRY_ON_CONFLICT_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.SOCKET_TIMEOUT;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.SSL_CERTIFICATE_FINGERPRINT;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.USERNAME_OPTION;
import static org.apache.flink.connector.elasticsearch.table.Elasticsearch8ConnectorOptions.VERSION_CONFLICT_POLICY_OPTION;
import static org.apache.flink.connector.elasticsearch.utils.StringUtils.capitalizeFirst;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.CACHE_TYPE;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_MAX_ROWS;
import static org.apache.flink.table.factories.FactoryUtil.SINK_PARALLELISM;

/**
 * A factory for discovering both {@link Elasticsearch8DynamicSource} (lookup / vector search) and
 * {@link ElasticSearch8AsyncDynamicSink} under the same {@code elasticsearch-8} identifier.
 */
@Internal
public class Elasticsearch8DynamicTableFactory extends AsyncDynamicTableSinkFactory
        implements DynamicTableSourceFactory {
    private static final String IDENTIFIER = "elasticsearch-8";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);

        final DecodingFormat<DeserializationSchema<RowData>> format =
                helper.discoverDecodingFormat(DeserializationFormatFactory.class, FORMAT_OPTION);

        Elasticsearch8Configuration config = getConfiguration(helper);
        helper.validate();
        validateConfiguration(config);

        return new Elasticsearch8DynamicSource(
                format, config, context.getPhysicalRowDataType(), capitalizeFirst(IDENTIFIER));
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        List<LogicalTypeWithIndex> primaryKeyLogicalTypesWithIndex =
                getPrimaryKeyLogicalTypesWithIndex(context);

        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);
        EncodingFormat<SerializationSchema<RowData>> format =
                helper.discoverEncodingFormat(SerializationFormatFactory.class, FORMAT_OPTION);

        Elasticsearch8Configuration config = getConfiguration(helper);
        helper.validate();
        validateConfiguration(config);

        KafkaDlqConfig dlqConfig = config.getDlqConfig();
        if (dlqConfig != null && dlqConfig.getValueField() != null) {
            String valueField = dlqConfig.getValueField();
            Column column =
                    context.getCatalogTable()
                            .getResolvedSchema()
                            .getColumn(valueField)
                            .filter(Column::isPhysical)
                            .orElseThrow(
                                    () ->
                                            new ValidationException(
                                                    "sink.dlq.value-field must reference a physical column: "
                                                            + valueField));
            LogicalTypeRoot typeRoot = column.getDataType().getLogicalType().getTypeRoot();
            validate(
                    typeRoot == LogicalTypeRoot.CHAR || typeRoot == LogicalTypeRoot.VARCHAR,
                    () -> "sink.dlq.value-field must reference a STRING column: " + valueField);
        }

        return new ElasticSearch8AsyncDynamicSink.ElasticSearch8AsyncDynamicSinkBuilder()
                .setConfig(config)
                .setFormat(format)
                .setPrimaryKeyLogicalTypesWithIndex(primaryKeyLogicalTypesWithIndex)
                .setPhysicalRowDataType(context.getPhysicalRowDataType())
                .setLocalTimeZoneId(getLocalTimeZoneId(context.getConfiguration()))
                .setSummaryString(capitalizeFirst(IDENTIFIER))
                .build();
    }

    Elasticsearch8Configuration getConfiguration(FactoryUtil.TableFactoryHelper helper) {
        return new Elasticsearch8Configuration(helper.getOptions());
    }

    void validateConfiguration(Elasticsearch8Configuration config) {
        config.getDlqConfig(); // validate DLQ without creating a Kafka client
        config.getHosts(); // validate hosts
        validate(
                config.getIndex().length() >= 1,
                () -> String.format("'%s' must not be empty", INDEX_OPTION.key()));
        int maxActions = config.getBulkFlushMaxActions();
        validate(
                maxActions >= 1,
                () ->
                        String.format(
                                "'%s' must be at least 1. Got: %s",
                                BULK_FLUSH_MAX_ACTIONS_OPTION.key(), maxActions));
        long maxSize = config.getBulkFlushMaxByteSize().getBytes();
        long mb1 = 1024 * 1024;
        validate(
                maxSize >= mb1 && maxSize % mb1 == 0,
                () ->
                        String.format(
                                "'%s' must be in MB granularity. Got: %s",
                                BULK_FLUSH_MAX_SIZE_OPTION.key(),
                                config.getBulkFlushMaxByteSize().toHumanReadableString()));
        long maxRecordSize = config.getMaxRecordSize().getBytes();
        validate(
                maxRecordSize > 0,
                () ->
                        String.format(
                                "'%s' must be greater than 0. Got: %s bytes",
                                MAX_RECORD_SIZE_OPTION.key(), maxRecordSize));
        validate(
                maxRecordSize <= maxSize,
                () ->
                        String.format(
                                "'%s' must not exceed '%s'. Got: %s bytes and %s bytes",
                                MAX_RECORD_SIZE_OPTION.key(),
                                BULK_FLUSH_MAX_SIZE_OPTION.key(),
                                maxRecordSize,
                                maxSize));
        int retryOnConflict = config.getRetryOnConflict();
        validate(
                retryOnConflict >= 0,
                () ->
                        String.format(
                                "'%s' must be non-negative. Got: %s",
                                RETRY_ON_CONFLICT_OPTION.key(), retryOnConflict));
        if (config.getUsername().isPresent()
                && !StringUtils.isNullOrWhitespaceOnly(config.getUsername().get())) {
            validate(
                    config.getPassword().isPresent()
                            && !StringUtils.isNullOrWhitespaceOnly(config.getPassword().get()),
                    () ->
                            String.format(
                                    "'%s' and '%s' must be set at the same time. Got: username '%s' and password '%s'",
                                    USERNAME_OPTION.key(),
                                    PASSWORD_OPTION.key(),
                                    config.getUsername().get(),
                                    config.getPassword().orElse("")));
        }
    }

    static void validate(boolean condition, Supplier<String> message) {
        if (!condition) {
            throw new ValidationException(message.get());
        }
    }

    ZoneId getLocalTimeZoneId(ReadableConfig readableConfig) {
        final String zone = readableConfig.get(TableConfigOptions.LOCAL_TIME_ZONE);

        return TableConfigOptions.LOCAL_TIME_ZONE.defaultValue().equals(zone)
                ? ZoneId.systemDefault()
                : ZoneId.of(zone);
    }

    List<LogicalTypeWithIndex> getPrimaryKeyLogicalTypesWithIndex(Context context) {
        DataType physicalRowDataType = context.getPhysicalRowDataType();
        int[] primaryKeyIndexes = context.getPrimaryKeyIndexes();
        if (primaryKeyIndexes.length != 0) {
            DataType pkDataType = Projection.of(primaryKeyIndexes).project(physicalRowDataType);
            ElasticsearchValidationUtils.validatePrimaryKey(pkDataType);
        }

        ResolvedSchema resolvedSchema = context.getCatalogTable().getResolvedSchema();
        return Arrays.stream(primaryKeyIndexes)
                .mapToObj(
                        index -> {
                            Optional<Column> column = resolvedSchema.getColumn(index);
                            if (!column.isPresent()) {
                                throw new IllegalStateException(
                                        String.format(
                                                "No primary key column found with index '%s'.",
                                                index));
                            }
                            LogicalType logicalType = column.get().getDataType().getLogicalType();
                            return new LogicalTypeWithIndex(index, logicalType);
                        })
                .collect(Collectors.toList());
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Stream.of(HOSTS_OPTION, INDEX_OPTION).collect(Collectors.toSet());
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Stream.of(
                        KEY_DELIMITER_OPTION,
                        BULK_FLUSH_MAX_ACTIONS_OPTION,
                        BULK_FLUSH_MAX_BUFFERED_ACTIONS_OPTION,
                        BULK_FLUSH_MAX_IN_FLIGHT_ACTIONS_OPTION,
                        BULK_FLUSH_MAX_SIZE_OPTION,
                        MAX_RECORD_SIZE_OPTION,
                        RETRY_ON_CONFLICT_OPTION,
                        VERSION_CONFLICT_POLICY_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_ENABLED_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_TOPIC_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_VALUE_FIELD_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_KAFKA_PROPERTIES_OPTION,
                        BULK_FLUSH_INTERVAL_OPTION,
                        CONNECTION_PATH_PREFIX_OPTION,
                        CONNECTION_REQUEST_TIMEOUT,
                        CONNECTION_TIMEOUT,
                        SOCKET_TIMEOUT,
                        FORMAT_OPTION,
                        DELIVERY_GUARANTEE_OPTION,
                        PASSWORD_OPTION,
                        USERNAME_OPTION,
                        SINK_PARALLELISM,
                        CACHE_TYPE,
                        PARTIAL_CACHE_EXPIRE_AFTER_ACCESS,
                        PARTIAL_CACHE_EXPIRE_AFTER_WRITE,
                        PARTIAL_CACHE_MAX_ROWS,
                        PARTIAL_CACHE_CACHE_MISSING_KEY,
                        MAX_RETRIES,
                        NUM_CANDIDATES,
                        SSL_CERTIFICATE_FINGERPRINT)
                .collect(Collectors.toSet());
    }

    @Override
    public Set<ConfigOption<?>> forwardOptions() {
        return Stream.of(
                        HOSTS_OPTION,
                        INDEX_OPTION,
                        PASSWORD_OPTION,
                        USERNAME_OPTION,
                        KEY_DELIMITER_OPTION,
                        BULK_FLUSH_MAX_ACTIONS_OPTION,
                        BULK_FLUSH_MAX_BUFFERED_ACTIONS_OPTION,
                        BULK_FLUSH_MAX_IN_FLIGHT_ACTIONS_OPTION,
                        BULK_FLUSH_MAX_SIZE_OPTION,
                        MAX_RECORD_SIZE_OPTION,
                        RETRY_ON_CONFLICT_OPTION,
                        VERSION_CONFLICT_POLICY_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_ENABLED_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_TOPIC_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_VALUE_FIELD_OPTION,
                        Elasticsearch8ConnectorOptions.DLQ_KAFKA_PROPERTIES_OPTION,
                        BULK_FLUSH_INTERVAL_OPTION,
                        CONNECTION_PATH_PREFIX_OPTION,
                        CONNECTION_REQUEST_TIMEOUT,
                        CONNECTION_TIMEOUT,
                        SOCKET_TIMEOUT,
                        SSL_CERTIFICATE_FINGERPRINT)
                .collect(Collectors.toSet());
    }
}
