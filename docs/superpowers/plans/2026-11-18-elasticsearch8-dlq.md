# Elasticsearch 8 Kafka DLQ implementation plan

Scope approved in conversation: permanent document errors go to Kafka as JSON string fields value and error_message. Keep 429 retries, transport handling and 409 policy unchanged. Kafka failure fails the writer; completion waits for Kafka acknowledgement. Disabled by default.

- [x] Add validated SQL options and serializable DLQ configuration, propagate through builder/sink/restore.
- [x] Add Kafka publisher using Elasticsearch JSON mapper; test escaping and acknowledgement/failure.
- [x] Route allowlisted data failures in mixed bulk responses; preserve retries and fatal configuration errors. Test writer completion ordering.
- [x] Document configuration and at-least-once delivery, format/check/test, build SQL fat jar with relocated Kafka dependencies.

Implementation decisions: sink.dlq.enabled=false; sink.dlq.topic; sink.dlq.kafka.properties (map, including bootstrap.servers). Only HTTP 400 mapping/parser/strict mapping and script_exception failures route to DLQ; unknown/configuration errors remain fatal. SQL conversion failures remain fatal because they precede bulk submission. Changes made in existing checkout to preserve the user's active context; do not modify existing .gitignore or ArchUnit edits.

Progress: 22 targeted tests passed; full initial package passed (57 module unit tests). Independent review found a timeout race. Added a real-writer regression test with pending MockProducer acknowledgement; RED reproduced a timeout retry without failure. Fix: enable failOnTimeout only when DLQ is enabled. This can fail long-running ES requests sooner with DLQ enabled, while explicit 429 responses still retry. No existing user edits were modified. Final full package verification passed: 58 Elasticsearch8 unit tests, zero failures/errors; formatting and checkstyle passed; SQL fat JAR contains relocated Kafka client and DLQ classes. No Docker integration tests were run.
