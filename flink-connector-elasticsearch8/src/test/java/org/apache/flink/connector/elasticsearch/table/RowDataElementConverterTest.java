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

package org.apache.flink.connector.elasticsearch.table;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowDataElementConverterTest {

    @Test
    void preservesConvertedDocumentWhenIndexGenerationFails() {
        var dataType =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.INT()),
                        DataTypes.FIELD("value", DataTypes.STRING()));
        var converter =
                new RowDataElementConverter(
                        dataType,
                        row -> {
                            throw new IllegalArgumentException("invalid index expression");
                        },
                        row -> "42",
                        0);

        assertThatThrownBy(
                        () ->
                                converter.apply(
                                        GenericRowData.of(42, StringData.fromString("bad")), null))
                .hasMessageContaining("Record conversion")
                .hasMessageContaining("{\"id\":42,\"value\":\"bad\"}")
                .hasRootCauseMessage("invalid index expression");
    }
}
