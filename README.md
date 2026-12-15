# ottla

A web UI for Apache Kafka in a single binary: no JVM, about 10 MB of memory when idle. The same binary
is also a command-line client and a remote MCP server.

Supports Kafka 3.9 and later, including share groups, streams groups and the KIP-848 consumer protocol.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/messages-dark.png">
  <img alt="Messages of the topic orders, filtered with a CEL expression, one record opened as JSON" src="docs/screenshots/messages-light.png">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/topics-dark.png">
  <img alt="Topics with their labels, owners, message counts and sizes" src="docs/screenshots/topics-light.png" width="49%">
</picture>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/group-dark.png">
  <img alt="A consumer group with its lag over time and its offsets by partition" src="docs/screenshots/group-light.png" width="49%">
</picture>

## Features

- **Topics**: list, create, delete, configure, add partitions, purge records, reassign partitions, sample statistics
- **Messages**: read forward, backward or live over SSE; seek by offset or time; CEL filters; produce; CSV export
- **Serdes**: string, base64, hex, integers, UUID, Avro, Protobuf (raw, `.proto` files, registry), JSON Schema,
  MessagePack, Kafka's internal topics, and your own as WebAssembly plugins
- **Consumer groups**: classic, consumer, share and streams; members, offsets, lag; reset and delete
- **Cluster**: brokers, configs, log directories, ACLs, SCRAM users, quotas, transactions
- **Integrations**: Schema Registry, Kafka Connect, ksqlDB, OpenDataDiscovery
- **Metrics**: `/metrics` for Prometheus, broker JMX exporter scraping, graphs in the UI
- **Access**: password, LDAP/AD or OIDC sign-in (Cognito, Google, GitHub); roles; API tokens; audit log; data masking
- **Connections**: PLAINTEXT, TLS, mTLS, SASL PLAIN, SCRAM, OAUTHBEARER, AWS MSK IAM

## Quick start

Write an `ottla.toml`; [Configuration](#configuration) has more.

```toml
listen = "0.0.0.0:8080"

[[clusters]]
name = "local"
bootstrap = "kafka:9092"
```

This has no sign-in: whoever reaches the port has full access. Add [`[auth]`](#configuration) before others can reach it.

### Docker

```sh
docker run -p 127.0.0.1:8080:8080 -v ./ottla.toml:/etc/ottla/ottla.toml:ro ghcr.io/ottla-project/ottla:0.1.0
```

Then open http://localhost:8080. The image is for amd64 and arm64.

### Kubernetes

```sh
git clone https://github.com/ottla-project/ottla && cd ottla
helm install ottla deploy/helm/ottla --set image.repository=ghcr.io/ottla-project/ottla --set image.tag=0.1.0 \
  --set-file config=/path/to/ottla.toml
```

The published chart 0.1.0 (`oci://ghcr.io/ottla-project/charts/ottla`) does not start its pod; the next release fixes it.

See [values.yaml](deploy/helm/ottla/values.yaml) for the rest, such as secrets and the ingress.

### Binary

[Releases](https://github.com/ottla-project/ottla/releases) have archives for Linux (x86_64 and aarch64, glibc 2.35 or
later) and macOS (Apple silicon):

```sh
curl -fL https://github.com/ottla-project/ottla/releases/download/v0.1.0/ottla-0.1.0-aarch64-apple-darwin.tar.gz | tar xz
./ottla-0.1.0-aarch64-apple-darwin/ottla      # reads ./ottla.toml
```

Each release has SLSA Build Level 3 provenance and SBOMs; [RELEASING.md](RELEASING.md#verifying-a-release) says how to
verify them.

### From source

Needs Rust (stable), Node 22 and pnpm. The server embeds the frontend, so build that first.

```sh
(cd web && pnpm install && pnpm build)
cargo build --release -p ottla-server
./target/release/ottla          # this repository's ottla.toml: localhost:9092, served on http://127.0.0.1:8080
```

## Configuration

One TOML file: `$OTTLA_CONFIG`, or `ottla.toml` in the working directory. `${NAME}` is replaced with that
environment variable, so secrets can stay out of the file. [ottla.toml](ottla.toml) documents every setting.

```toml
listen = "0.0.0.0:8080"

[[clusters]]
name = "prod"
bootstrap = "kafka-1:9093,kafka-2:9093"
schema_registry = { url = "http://schema-registry:8081" }

[clusters.sasl]
mechanism = "scram-sha-512"
username = "ottla"
password = "${KAFKA_PASSWORD}"

[clusters.tls]          # present = TLS with the system roots

[auth]
type = "form"
[[auth.users]]
name = "admin"
password_hash = "$argon2id$..."   # echo 'secret' | ottla hash-password

[[roles]]
name = "admin"
subjects = ["user:admin"]         # or group:<name> from OIDC or LDAP
clusters = ["*"]
[[roles.permissions]]
resource = "topic"
actions = ["*"]
```

Without `[auth]` everyone has full access. With it, a user sees only what a role grants.

## Command line

```sh
ottla new-token                               # on the server: a token and its hash for [[auth.tokens]]
ottla login https://ottla.example.com --token <token> --cluster prod
ottla topics -q orders
ottla consume orders -n 50 --filter 'value.amount > 100'
ottla consume orders --follow
echo '{"id":1}' | ottla produce orders -k 1
ottla api GET /clusters/prod/acls
```

`ottla --help` lists the rest.

## API and MCP

- REST under `/api`; the OpenAPI document is at `/api/openapi.json` and in [openapi.json](openapi.json).
- MCP at `POST /mcp` (Streamable HTTP), with an API token or an OAuth access token from the OIDC issuer.
  Tools run under the caller's roles and are read-only unless `[mcp] write = true`.

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cd web
pnpm dev          # frontend with hot reload
pnpm gen:api      # regenerate the API client in src/client after changing the API
pnpm e2e          # browser tests; needs a broker at $E2E_BOOTSTRAP (default localhost:9092)
```

| Path | |
|---|---|
| `crates/kafka` | Kafka access behind the `KafkaBackend` trait ([krafka](https://github.com/hupe1980/krafka)) |
| `crates/serde` | Serdes and the WebAssembly plugin host |
| `crates/integr` | Schema Registry, Kafka Connect and ksqlDB clients |
| `crates/server` | HTTP API, auth, MCP, CLI; the `ottla` binary |
| `web` | SolidJS frontend |
| `deploy/helm` | Helm chart |

## License

Apache-2.0
