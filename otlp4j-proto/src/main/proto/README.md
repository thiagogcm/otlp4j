# Bundled OTLP schemas

The `opentelemetry/` subtree mirrors the checked-out upstream [opentelemetry-proto](https://github.com/open-telemetry/opentelemetry-proto) schema source. It includes common and resource data, traces, metrics, logs, experimental `v1development` profiles, and collector-service definitions.

Do not hand-edit files inside the mirror. Keep project-specific notes in this file and use the [schema-generation workflow](../../../../docs/development.md#generate-protocol-sources) to refresh and generate sources. Preserve the mirrored files' upstream Apache License 2.0 headers.

Only tests use the generated classes, to check otlp4j against the protobuf library. Applications use the public [domain model](../../../../docs/model.md) and [payload contracts](../../../../docs/public-api.md#core-contracts).
