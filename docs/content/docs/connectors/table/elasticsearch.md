---
title: Elasticsearch
weight: 7
type: docs
aliases:
  - /dev/table/connectors/elasticsearch.html
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Elasticsearch SQL Connector

{{< label "Sink: Batch" >}}
{{< label "Sink: Streaming Append & Upsert Mode" >}}

The Elasticsearch connector allows for writing into an index of the Elasticsearch engine. This document describes how to setup the Elasticsearch Connector to run SQL queries against Elasticsearch.

The connector can operate in upsert mode for exchanging UPDATE/DELETE messages with the external system using the primary key defined on the DDL.

If no primary key is defined on the DDL, the connector can only operate in append mode for exchanging INSERT only messages with external system.

Dependencies
------------

{{< sql_connector_download_table "elastic" >}}

The Elasticsearch connector is not part of the binary distribution.
See how to link with it for cluster execution [here]({{< ref "docs/dev/configuration/overview" >}}).

How to create an Elasticsearch table
----------------

The example below shows how to create an Elasticsearch sink table:

```sql
CREATE TABLE myUserTable (
  user_id STRING,
  user_name STRING,
  uv BIGINT,
  pv BIGINT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'elasticsearch-7',
  'hosts' = 'http://localhost:9200',
  'index' = 'users'
);
```

Connector Options
----------------

<table class="table table-bordered">
    <thead>
      <tr>
        <th class="text-left" style="width: 25%">Option</th>
        <th class="text-center" style="width: 8%">Required</th>
        <th class="text-center" style="width: 8%">Forwarded</th>
        <th class="text-center" style="width: 7%">Default</th>
        <th class="text-center" style="width: 10%">Type</th>
        <th class="text-center" style="width: 42%">Description</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td><h5>connector</h5></td>
      <td>required</td>
      <td>no</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Specify what connector to use, valid values are:
      <ul>
      <li><code>elasticsearch-6</code>: connect to Elasticsearch 6.x cluster.</li>
      <li><code>elasticsearch-7</code>: connect to Elasticsearch 7.x cluster.</li>
      <li><code>elasticsearch-8</code>: connect to Elasticsearch 8.x cluster.</li>
      </ul></td>
    </tr>
    <tr>
      <td><h5>hosts</h5></td>
      <td>required</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>One or more Elasticsearch hosts to connect to, e.g. <code>'http://host_name:9092;http://host_name:9093'</code>.</td>
    </tr>
    <tr>
      <td><h5>index</h5></td>
      <td>required</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Elasticsearch index for every record. Can be a static index (e.g. <code>'myIndex'</code>) or
       a dynamic index (e.g. <code>'index-{log_ts|yyyy-MM-dd}'</code>).
       See the following <a href="#dynamic-index">Dynamic Index</a> section for more details.</td>
    </tr>
    <tr>
      <td><h5>document-type</h5></td>
      <td>required in 6.x</td>
      <td>yes in 6.x</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Elasticsearch document type. Not necessary anymore in <code>elasticsearch-7</code> and <code>elasticsearch-8</code>.</td>
    </tr>
    <tr>
      <td><h5>document-id.key-delimiter</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">_</td>
      <td>String</td>
      <td>Delimiter for composite keys ("_" by default), e.g., "$" would result in IDs "KEY1$KEY2$KEY3".</td>
    </tr>
    <tr>
      <td><h5>username</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Username used to connect to Elasticsearch instance. Please notice that Elasticsearch doesn't pre-bundled security feature, but you can enable it by following the <a href="https://www.elastic.co/guide/en/elasticsearch/reference/master/configuring-security.html">guideline</a> to secure an Elasticsearch cluster.</td>
    </tr>
    <tr>
      <td><h5>password</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Password used to connect to Elasticsearch instance. If <code>username</code> is configured, this option must be configured with non-empty string as well.</td>
    </tr>
    <tr>
      <td><h5>failure-handler</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">fail</td>
      <td>String</td>
      <td>Failure handling strategy in case a request to Elasticsearch fails. Valid strategies are:
      <ul>
        <li><code>fail</code>: throws an exception if a request fails and thus causes a job failure.</li>
        <li><code>ignore</code>: ignores failures and drops the request.</li>
        <li><code>retry-rejected</code>: re-adds requests that have failed due to queue capacity saturation.</li>
        <li>custom class name: for failure handling with a ActionRequestFailureHandler subclass.</li>
      </ul>
      </td>
    </tr>
    <tr>
      <td><h5>sink.flush-on-checkpoint</h5></td>
      <td>optional</td>
      <td></td>
      <td style="word-wrap: break-word;">true</td>
      <td>Boolean</td>
      <td>Flush on checkpoint or not. When disabled, a sink will not wait for all pending action requests
       to be acknowledged by Elasticsearch on checkpoints. Thus, a sink does NOT provide any strong
       guarantees for at-least-once delivery of action requests.
      </td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.max-actions</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">1000</td>
      <td>Integer</td>
      <td>Maximum number of buffered actions per bulk request.
      Can be set to <code>'-1'</code> to disable it (must be greater than 0 in <code>elasticsearch 8</code>).
      </td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.max-size</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">2mb</td>
      <td>MemorySize</td>
      <td>Maximum size in memory of buffered actions per bulk request. Must be in MB granularity.
      Can be set to <code>'-1'</code> to disable it (must be greater than 0 in <code>elasticsearch 8</code>).
      </td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.interval</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">1s</td>
      <td>Duration</td>
      <td>The interval to flush buffered actions.
        Can be set to <code>'-1'</code> to disable it (must be greater than 0 in <code>elasticsearch 8</code>). Note, both <code>'sink.bulk-flush.max-size'</code> and <code>'sink.bulk-flush.max-actions'</code>
        can be set to <code>'0'</code> with the flush interval set allowing for complete async processing of buffered actions (not supported in <code>elasticsearch 8</code>, as its underlying async sink requires all flush parameters to be positive).
      </td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.max-buffered-actions</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">10000</td>
      <td>Integer</td>
      <td>The maximum number of records that may be buffered in the sink and must be greater than <code>sink.bulk-flush.max-actions</code>. Note that this option is ONLY supported in <code>elasticsearch-8</code>.</td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.max-in-flight-actions</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">50</td>
      <td>Integer</td>
      <td>The maximum number of in flight requests allowed. Note that this option is ONLY supported in <code>elasticsearch-8</code>.</td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.backoff.strategy</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">DISABLED</td>
      <td>String</td>
      <td>Specify how to perform retries if any flush actions failed due to a temporary request error. Valid strategies are:
      <ul>
        <li><code>DISABLED</code>: no retry performed, i.e. fail after the first request error.</li>
        <li><code>CONSTANT</code>: wait for backoff delay between retries.</li>
        <li><code>EXPONENTIAL</code>: initially wait for backoff delay and increase exponentially between retries.</li>
      </ul>
        Note that this option is NOT supported in <code>elasticsearch-8</code>.
      </td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.backoff.max-retries</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>Maximum number of backoff retries. Note that this option is NOT supported in <code>elasticsearch-8</code>.</td>
    </tr>
    <tr>
      <td><h5>sink.bulk-flush.backoff.delay</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Duration</td>
      <td>Delay between each backoff attempt. For <code>CONSTANT</code> backoff, this is simply the delay between each retry. For <code>EXPONENTIAL</code> backoff, this is the initial base delay. Note that this option is NOT supported in <code>elasticsearch-8</code>.</td>
    </tr>
    <tr>
      <td><h5>ssl.certificate-fingerprint</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>The HTTP CA certificate SHA-256 fingerprint used to verify the HTTPS connection. Note that this option is ONLY supported in <code>elasticsearch-8</code>.</td>
    </tr>
    <tr>
      <td><h5>connection.path-prefix</h5></td>
      <td>optional</td>
      <td>yes</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Prefix string to be added to every REST communication, e.g., <code>'/v1'</code>.</td>
    </tr>
    <tr>
      <td><h5>format</h5></td>
      <td>optional</td>
      <td>no</td>
      <td style="word-wrap: break-word;">json</td>
      <td>String</td>
      <td>Elasticsearch connector supports to specify a format. The format must produce a valid json document.
       By default uses built-in <code>'json'</code> format. Please refer to <a href="{{< ref "docs/connectors/table/formats/overview" >}}">JSON Format</a> page for more details.
      </td>
    </tr>
    </tbody>
</table>

Features
----------------

### Key Handling

The Elasticsearch sink can work in either upsert mode or append mode, depending on whether a primary key is defined.
If a primary key is defined, the Elasticsearch sink works in upsert mode which can consume queries containing UPDATE/DELETE messages.
If a primary key is not defined, the Elasticsearch sink works in append mode which can only consume queries containing INSERT only messages.

In the Elasticsearch connector, the primary key is used to calculate the Elasticsearch document id, which is a string of up to 512 bytes. It cannot have whitespaces.
The Elasticsearch connector generates a document ID string for every row by concatenating all primary key fields in the order defined in the DDL using a key delimiter specified by `document-id.key-delimiter`.
Certain types are not allowed as a primary key field as they do not have a good string representation, e.g. `BYTES`, `ROW`, `ARRAY`, `MAP`, etc.
If no primary key is specified, Elasticsearch will generate a document id automatically.

See [CREATE TABLE DDL]({{< ref "docs/dev/table/sql/create" >}}#create-table) for more details about the PRIMARY KEY syntax.

### Dynamic Index

The Elasticsearch sink supports both static index and dynamic index.

If you want to have a static index, the `index` option value should be a plain string, e.g. `'myusers'`, all the records will be consistently written into "myusers" index.

If you want to have a dynamic index, you can use `{field_name}` to reference a field value in the record to dynamically generate a target index.
You can also use `'{field_name|date_format_string}'` to convert a field value of `TIMESTAMP/DATE/TIME` type into the format specified by the `date_format_string`.
The `date_format_string` is compatible with Java's [DateTimeFormatter](https://docs.oracle.com/javase/8/docs/api/index.html).
For example, if the option value is `'myusers-{log_ts|yyyy-MM-dd}'`, then a record with `log_ts` field value `2020-03-27 12:25:55` will be written into "myusers-2020-03-27" index.

You can also use `'{now()|date_format_string}'` to convert the current system time to the format specified by `date_format_string`. The corresponding time type of `now()` is `TIMESTAMP_WITH_LTZ`.
When formatting the system time as a string, the time zone configured in the session through `table.local-time-zone` will be used. You can use `NOW()`, `now()`, `CURRENT_TIMESTAMP`, `current_timestamp`.

**NOTE:**  When using the dynamic index generated by the current system time, for changelog stream, there is no guarantee that the records with the same primary key can generate the same index name.
Therefore, the dynamic index based on the system time can only support append only stream.

Data Type Mapping
----------------

Elasticsearch stores document in a JSON string. So the data type mapping is between Flink data type and JSON data type.
Flink uses built-in `'json'` format for Elasticsearch connector. Please refer to [JSON Format]({{< ref "docs/connectors/table/formats/json" >}}) page for more type mapping details.

{{< top >}}


## Elasticsearch 8 Kafka dead-letter queue

The Elasticsearch 8 SQL sink can send permanent document failures to Kafka instead of failing the job.
This is disabled by default. Add these options to an `elasticsearch-8` sink table:

```sql
'sink.dlq.enabled' = 'true',
'sink.dlq.topic' = 'elasticsearch-errors',
'sink.dlq.kafka.properties.bootstrap.servers' = 'kafka:9092',
'sink.dlq.kafka.properties.client.id' = 'elasticsearch-dlq'
```

Additional Kafka producer settings (including authentication, TLS and timeouts) use the
`sink.dlq.kafka.properties.` prefix. Both the topic and `bootstrap.servers` are required when enabled.
DLQ settings with `sink.dlq.enabled = false` are rejected to prevent accidental misconfiguration.
The producer uses string serializers and forces `acks=all`.

Each Kafka value is UTF-8 JSON with a versioned envelope. The legacy `value`, `error_message`, and
`step` fields remain available; additional fields identify the failure stage and preserve enough
information for a separate redrive consumer:

```json
{"payload_version":1,"dlq_id":"...","stage":"destination_write","step":"destination_write","operation":"index","index":"users","id":"123","value":"{\"id\":\"123\",\"age\":\"bad\"}","operation_json":"{\"index\":{...}}","source_document":null,"http_status":400,"error_type":"mapper_parsing_exception","error_reason":"failed to parse age","error_message":"...","occurred_at":"..."}
```

`value` contains the document sent to Elasticsearch, serialized as a string. For updates this is
`doc`, or `upsert` when no `doc` exists. `operation_json` contains the complete Elasticsearch bulk
operation as newline-delimited JSON, including its metadata and action body, so scripts are retained
even when `value` is null. `source_document` carries a document when failure happens while the
connector constructs an operation. For conversion failures, `source_row_kind` preserves the
original Flink changelog kind and `operation` describes the corresponding index, update or delete
action when known. Kafka key and `dlq_id` use a deterministic hash of canonicalized failure content;
a Flink replay can still publish a duplicate. `error_message` keeps
the human-readable summary. Set `sink.dlq.value-field` to select a string field from the physical
document as the `value`; without it the full document remains the value. A missing field or a
non-string field fails the write to avoid silently losing payload data. Operations without a
document have `value: null` when no field is configured, and cannot use `value-field`.

Only HTTP 400 document-operation failures with these error types are eligible:
`mapper_parsing_exception`, `document_parsing_exception`, `strict_dynamic_mapping_exception`,
`parse_exception`, `json_parse_exception`, and `script_exception`.
Unrecognized errors, authentication failures, missing indices or pipelines remain fatal. Errors
while constructing an individual Elasticsearch operation are sent to DLQ when a recoverable source
document is available; failures before the connector can construct that document remain fatal.
Script-only updates retain their full operation in `operation_json` and can be routed to DLQ.
Delete-operation HTTP 400 failures remain fatal because delete operations are not part of the HTTP 400
document-failure allowlist. Other delete failures use the same transient transport and response
retry/fatal classification described below. Conversion-stage failures preserve whether the source changelog row was
a delete. Existing handling of 409 version conflicts is unchanged. HTTP 429 and other transient
responses are retried and never go to DLQ. Connection refused, reset, DNS, socket timeouts, and
server-closed HTTP connections are retryable transport errors; TLS failures are fatal. With DLQ enabled, exceeding the async writer
request timeout fails the writer instead of requeuing the whole batch, so a pending Kafka
acknowledgement cannot be bypassed by a successful Elasticsearch retry.

The producer defaults to three retries and a 120 second delivery timeout; explicit properties under
`sink.dlq.kafka.properties.` override these defaults. The sink waits for Kafka acknowledgements
before completing the bulk request (or retrying transient items from that batch), so flushing for a
checkpoint also waits for pending DLQ writes. Kafka send failures fail the writer. DLQ delivery is
at least once: recovery can replay documents and produce duplicate DLQ records. There is no atomic
transaction across Elasticsearch, Kafka and Flink. The connector does not automatically redrive DLQ
records; consumers should use `operation_json` and deduplicate by `dlq_id` where appropriate.
