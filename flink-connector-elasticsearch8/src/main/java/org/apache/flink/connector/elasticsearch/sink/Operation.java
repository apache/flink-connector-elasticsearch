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

import co.elastic.clients.elasticsearch.core.bulk.BulkOperationVariant;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** A single stream element which contains a BulkOperationVariant. */
public class Operation implements Serializable {
    private static final long serialVersionUID = 1L;

    private final BulkOperationVariant bulkOperationVariant;

    public Operation(BulkOperationVariant bulkOperation) {
        this.bulkOperationVariant = Objects.requireNonNull(bulkOperation);
    }

    public static Operation conversionFailure(
            Map<String, Object> sourceDocument, String errorMessage) {
        return conversionFailure(sourceDocument, errorMessage, null);
    }

    public static Operation conversionFailure(
            Map<String, Object> sourceDocument, String errorMessage, String sourceRowKind) {
        return new Operation(
                new ConversionFailureVariant(sourceDocument, errorMessage, sourceRowKind));
    }

    public BulkOperationVariant getBulkOperationVariant() {
        if (isConversionFailure()) {
            throw new IllegalStateException("Conversion failure has no bulk operation");
        }
        return bulkOperationVariant;
    }

    public boolean isConversionFailure() {
        return bulkOperationVariant instanceof ConversionFailureVariant;
    }

    public Map<String, Object> getConversionFailureDocument() {
        if (!isConversionFailure()) {
            throw new IllegalStateException("Operation has no conversion failure");
        }
        return new LinkedHashMap<>(
                ((ConversionFailureVariant) bulkOperationVariant).sourceDocument);
    }

    public String getConversionFailureMessage() {
        if (!isConversionFailure()) {
            throw new IllegalStateException("Operation has no conversion failure");
        }
        return ((ConversionFailureVariant) bulkOperationVariant).errorMessage;
    }

    public String getConversionFailureSourceRowKind() {
        if (!isConversionFailure()) {
            throw new IllegalStateException("Operation has no conversion failure");
        }
        return ((ConversionFailureVariant) bulkOperationVariant).sourceRowKind;
    }

    public String getConversionFailureAction() {
        String rowKind = getConversionFailureSourceRowKind();
        if (rowKind == null) {
            return "conversion";
        }
        switch (rowKind) {
            case "INSERT":
                return "index";
            case "UPDATE_AFTER":
                return "update";
            case "UPDATE_BEFORE":
            case "DELETE":
                return "delete";
            default:
                return "conversion";
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(bulkOperationVariant);
    }

    @Override
    public String toString() {
        return "Operation{" + "bulkOperationVariant=" + bulkOperationVariant + '}';
    }

    private static final class ConversionFailureVariant
            implements BulkOperationVariant, Serializable {
        private static final long serialVersionUID = 1L;

        private final Map<String, Object> sourceDocument;
        private final String errorMessage;
        private final String sourceRowKind;

        private ConversionFailureVariant(
                Map<String, Object> sourceDocument, String errorMessage, String sourceRowKind) {
            this.sourceDocument = new LinkedHashMap<>(sourceDocument);
            this.errorMessage = Objects.requireNonNull(errorMessage);
            this.sourceRowKind = sourceRowKind;
        }

        @Override
        public co.elastic.clients.elasticsearch.core.bulk.BulkOperation.Kind _bulkOperationKind() {
            throw new IllegalStateException("Conversion failure has no bulk operation kind");
        }
    }
}
