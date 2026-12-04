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

import java.io.Serializable;
import java.util.Properties;

import static org.apache.flink.util.Preconditions.checkArgument;

/** Serializable configuration; Kafka clients are created only inside the writer. */
@Internal
public final class KafkaDlqConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String topic;
    private final Properties properties;
    private final String valueField;

    public KafkaDlqConfig(String topic, Properties properties) {
        this(topic, properties, null);
    }

    public KafkaDlqConfig(String topic, Properties properties, String valueField) {
        checkArgument(
                valueField == null || !valueField.trim().isEmpty(),
                "DLQ value field must not be empty");
        checkArgument(topic != null && !topic.trim().isEmpty(), "DLQ topic must not be empty");
        checkArgument(
                properties != null
                        && !properties.getProperty("bootstrap.servers", "").trim().isEmpty(),
                "DLQ Kafka properties must include bootstrap.servers");
        this.topic = topic;
        this.valueField = valueField;
        this.properties = new Properties();
        this.properties.putAll(properties);
    }

    public String getTopic() {
        return topic;
    }

    public String getValueField() {
        return valueField;
    }

    public Properties getProperties() {
        Properties copy = new Properties();
        copy.putAll(properties);
        return copy;
    }
}
