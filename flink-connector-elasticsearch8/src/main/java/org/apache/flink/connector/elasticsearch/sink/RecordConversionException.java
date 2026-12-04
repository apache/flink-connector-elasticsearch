/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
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

import org.apache.flink.annotation.Internal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.LinkedHashMap;
import java.util.Map;

/** A per-record conversion failure with the converted source document retained for DLQ. */
@Internal
public final class RecordConversionException extends RuntimeException {
    private static final ObjectMapper MAPPER = NetworkConfig.createObjectMapper();

    private final Map<String, Object> sourceDocument;
    private final String sourceRowKind;

    public RecordConversionException(Map<String, Object> sourceDocument, RuntimeException cause) {
        this(sourceDocument, null, cause);
    }

    public RecordConversionException(
            Map<String, Object> sourceDocument, String sourceRowKind, RuntimeException cause) {
        super(
                "Record conversion failed while building Elasticsearch operation: "
                        + cause.getMessage(),
                cause);
        this.sourceDocument = new LinkedHashMap<>(sourceDocument);
        this.sourceRowKind = sourceRowKind;
    }

    public Map<String, Object> getSourceDocument() {
        return new LinkedHashMap<>(sourceDocument);
    }

    public String getSourceRowKind() {
        return sourceRowKind;
    }

    @Override
    public String getMessage() {
        try {
            return super.getMessage() + ": " + MAPPER.writeValueAsString(sourceDocument);
        } catch (JsonProcessingException serializationError) {
            return super.getMessage() + ": source document serialization failed";
        }
    }
}
