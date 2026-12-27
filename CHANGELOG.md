# Changelog

Each release has a section here; the release workflow publishes it as the release notes.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed

- MCP: every tool states all four behaviour hints, and `produce_message` is now marked destructive

## [0.1.1]

### Added

- `/metrics`: `ottla_group_lag_seconds`, the age of the oldest record a share group has not finished, per topic.
  Needs `READ` on the topic; a topic that could not be read has no sample

### Fixed

- "Load older" and "Load newer" in Messages showed no new rows when the table fitted the screen without a scroll
- The Helm chart's pod did not start (`CreateContainerConfigError`): the image named its user instead of numbering it

## [0.1.0]

The first release.

### Added

- Topics: list, create, clone, recreate, delete, configure, add partitions, purge, change the replication
  factor, plan and run partition reassignments, sample statistics, catalog metadata and Markdown docs
- Messages: read forward, backward or live over SSE, across several topics at once; seek by offset or time;
  CEL filters; SQL over recent records; produce; copy between topics and clusters; CSV and JSON export
- Serdes: string, base64, hex, integers, UUID, Avro, Protobuf (raw, `.proto` files, Schema Registry, Buf),
  JSON Schema (validated on produce), MessagePack, CBOR, Smile, XML, MirrorMaker 2 and Kafka's internal
  topics, and WebAssembly plugins
- Schema registries: Confluent-compatible (Confluent, Redpanda, Apicurio, Karapace) with contexts, and AWS Glue
- Consumer groups: classic, consumer, share and streams; members, offsets, lag; reset with preview, delete
- Cluster: brokers, configs, log directories, KRaft quorum, features, ACLs, SCRAM users, quotas,
  transactions, client metrics, health checks, Cruise Control
- Integrations: Kafka Connect, ksqlDB, OpenDataDiscovery, Prometheus, alert webhooks
- Access: password, LDAP/AD, OIDC (Cognito, Google, GitHub), proxy headers; roles; API tokens;
  audit log; data masking; read-only clusters
- Connections: PLAINTEXT, TLS, mTLS, SASL PLAIN, SCRAM, OAUTHBEARER, AWS MSK IAM, GCP and Azure IAM
- A remote MCP server with OAuth, a command-line client and `ottla apply`
- Post-quantum key exchange (X25519MLKEM768) on outgoing TLS, where the other side supports it
- SLSA provenance, SBOMs and third-party licences with each release

### Not yet tried against the real service

Tested with emulators or stand-ins only: AWS MSK IAM, AWS Glue, GCP and Azure IAM, Active Directory, and sign-in with
Cognito, Google and GitHub.
