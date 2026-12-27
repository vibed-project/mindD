# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
mindD is pre-1.0: proto shapes under `proto/mindd/*/v1` may still change between
minor versions.

## [Unreleased]

## [0.4.0] - 2026-12-27

Scoped tokens for orchestrators and workload identity: further token issuers
with key-prefix scope, audience checks and `Admin/WhoAmI`, so that a system
such as hiveD can mint each agent a narrow token; optional SPIFFE workload
identity, with a token-only port for callers that hold no SVID; TLS for the
HTTP/JSON gateway; and the context plane (`mindd-ingest`, `mindd-context`) as
previews in the release archives and the image. It also fixes how policy
applies to artifact uploads. **Everyone on 0.3.0 should upgrade; read the
upgrade notes first.**

### Upgrading from 0.3.0

Check these before you replace a running server.

- **Policy rules that match on `namespace` now apply to `Artifact/Put`.** An
  upload that your rules did not reach before may now be denied or rate
  limited, and under `default: deny` an upload needs a namespace `allow` rule.
  A refused upload returns the policy's status instead of `InvalidArgument`.
- **A bare `inspect` grant no longer reaches `admin.inspect`.** Reissue any
  token that relied on it with `admin.inspect` (or `admin.*`).
- **PASETO tokens are refused before their `nbf` time** (one minute of clock
  skew allowed). Tokens minted by `mindctl` carry no future `nbf` and are not
  affected; check tokens from other issuers.
- **`mindctl mcp` tools return JSON objects** with declared output schemas, and
  `kv_get` returns `{found, value, version}`. A host or prompt that parsed the
  old text answers must adapt.
- **`mindctl token issue` without `--ops`** now grants
  `kv.get,kv.put,kv.delete,kv.scan` instead of the bare verbs.
- **Access-log lines name the caller** (`tenant`, `agent`, `subject`,
  `token_id`, `issuer`). Logs can hold personal data if your tokens name
  people: review who reads them and how long you keep them.
- **`s3` artifact driver:** existing configuration keeps working on the new
  AWS SDK client. An `access_key_env` or `secret_key_env` that names an empty
  variable is now a startup error: set the variable, or drop both keys to use
  the AWS default credential chain.
- **Postgres:** no new migration. Schema changes now run under one advisory
  lock; recorded versions are unchanged, so a 0.3.0 server runs against the
  same database if you roll back.
- **Building from source** (`go install`, `make build`) needs Go 1.27.
- **Helm:** the chart is 0.4.0 and its default image tag `v0.4.0`. If you set
  `image.tag` yourself, update it. The image now also holds `mindd-ingest` and
  `mindd-context`.
- Everything else that is new is off by default: `auth.issuers`,
  `auth.audience`, `auth.strict_ops`, `tenant_isolation_required`,
  `server.http.tls`, `server.spiffe` and `server.spiffe.token_only`. Tokens
  without `key_prefixes` behave as before. Protos changed only additively.

### Added

- `auth.audience` and `auth.issuers[].audience` (default empty: not checked).
  When set, a token of that issuer must carry that `aud`, or a list holding
  it, so a token minted for another service is refused. `mindctl token issue
  --audience` mints one. See
  [Audience](website/docs/concepts/capabilities.md#audience).
- Optional SPIFFE workload identity, `server.spiffe` (off by default). mindD
  takes its X.509-SVID from the Workload API and serves the gRPC listener and
  the HTTP/JSON gateway over mTLS, admitting only the SPIFFE IDs in
  `allowed_peers`; SVIDs rotate without a restart. The IDs in `admins` may call
  the Admin service without a token. Data calls still need a capability
  token. `mindd-context` and `mindd-ingest` connect with `mindd.tls.spiffe`.
  The Helm chart gains `extraVolumes` and `extraVolumeMounts` for mindd. See
  [SPIFFE workload identity](website/docs/ops/spiffe.md).
- `server.spiffe.token_only` (off by default): a SPIFFE-mode mindD can also
  serve callers that have no SVID, such as hiveD Cells, on their own gRPC port
  (`grpc_tcp`), HTTP/JSON port (`http_addr`) or both. These serve TLS, with
  mindD's SVID or the files in `token_only.tls`, and ask for no client
  certificate. Every call there needs a capability token, `admins` never
  applies, and access log lines carry `listener`. The mTLS listeners still
  refuse every peer without an allowed SVID. See
  [Callers without an SVID](website/docs/ops/spiffe.md#callers-without-an-svid).
- TLS and mTLS for the HTTP/JSON gateway: `server.http.tls`, with the same
  keys as `server.grpc.tls`. Unset, the gateway serves plaintext as before.
  See [TLS and mTLS](website/docs/ops/tls.md#the-httpjson-gateway).
- Both listeners read their certificate, key and client CA again when the files
  change, so a rotated certificate is served without a restart.
- mindD warns at startup when `tenant_isolation` is off and `auth.issuers`
  trusts tokens for more than one tenant, and once at runtime when a token for
  a second tenant arrives. `tenant_isolation_required: true` refuses to start
  in the first case instead. A config without `auth.issuers`, or whose issuers
  name one tenant, starts and serves as before. See
  [Security](website/docs/security.md).
- `mindd-context` checks each caller's token with mindD's `Admin/WhoAmI`
  before doing any work, so a refused token fails at once: `UNAUTHENTICATED`
  over gRPC and HTTP, `401` with `error="invalid_token"` on `/mcp`. Accepted
  tokens are cached by hash for at most 60 seconds and never past their expiry;
  new metric `mindd_context_token_checks_total{result}`. Against an older mindD
  the check is skipped. See [Context](website/docs/ops/context.md#calling-it).
- `observability.metrics.tenant_label` (default `false`) adds a `tenant` label
  to `mindd.op.duration`.
- `auth.issuers` lets systems other than `mindctl` mint tokens with their own
  key, PASETO or JWT. A token is accepted only under the name its key is
  configured for, for the tenants that issuer may assert (`tenants`) and up to
  its `max_ttl`. Reloaded on SIGHUP. `mindctl token issue --issuer` mints as a
  configured issuer. See
  [Token issuers](website/docs/concepts/capabilities.md#token-issuers).
- `Admin/WhoAmI` returns what the caller's own token allows (tenant, agent,
  subject, issuer, expiry, namespaces, ops, key prefixes), whether the server
  isolates tenants, and which token restrictions it enforces, so that an issuer
  can check before it relies on `key_prefixes`. Any valid token may call it; it
  needs no op and policy rules do not apply. `mindctl whoami`, and
  `admin.who_am_i()` / `admin.whoAmI()` in the SDKs. See
  [Admin](website/docs/blocks/admin.md#whoami).
- Tokens can name a subject, the principal the agent acts for, apart from the
  agent: `mindctl token issue --subject`. Without one the subject is the agent,
  as before.
- Key-prefix scope for capability tokens (#64): the optional claim
  `key_prefixes` confines a token to keys under given prefixes, in every
  namespace (a list) or per namespace pattern (an object). Enforced on `kv`
  (keys), `lease` (lease keys), `artifact` (ids), `episodic` (session ids),
  `semantic` (record ids) and `graph` (node and edge ids; an edge needs both
  endpoints in scope too): a call on a key outside the prefixes is
  `PermissionDenied`, and `Scan`, `List`, `Range`, `Tail`, `Search`,
  `Neighbors`, `Traverse` and `ListDerived` are clipped to them. `Expire` in
  episodic and semantic is refused for a confined token. `mindctl token issue
  --key-prefix` and `--key-prefix-for` mint such tokens. Tokens without the
  claim behave as before. See
  [Capability tokens](website/docs/concepts/capabilities.md#key-prefix-scope).

- `auth.strict_ops` (default `false`, reloaded on SIGHUP) rejects every token
  that grants a bare verb (`get`) instead of `<block>.<verb>`, `<block>.*` or
  `*`. The default turns on at 1.0. See
  [Capability tokens](website/docs/concepts/capabilities.md#strict-op-matching).
- `server.grpc.reflection` (default `true`) lets a shared deployment switch
  off the gRPC reflection service, which serves the schema without a token.

- `mindd-ingest` (preview), the intake half of the context plane: a client of
  mindD that reads documents from sources, stores the raw bytes and what it
  makes of them, with `derived_from` lineage, and repairs itself after a crash.
  Commands `validate [--sample N]`, `sync <source>` and `run`; Prometheus
  metrics; its own scoped token. The binary is
  in the release archives and the container image, and the Helm chart can run
  it with `ingest.enabled` (off by default), reaching the release's own
  `mindd` in plaintext unless `tls.enabled`. See
  [Ingest](website/docs/ops/ingest.md).

- `mindd-ingest` connector `push`: a system sends its documents with
  `PUT`/`DELETE /v1/sources/{source}/items/{id}` on the new `listen.http`
  address (TLS with `listen.tls`), authenticated by a per-source bearer secret
  from the environment. A push is processed while the sender waits; the answer
  says `indexed`, `unchanged`, `deleted`, `failed` (422) or `retry` (503), and
  retrying is the sender's job. `run` serves push sources and never syncs them;
  `validate` requires `listen.http` for them. The Helm chart adds a port, a
  readiness probe and an ingest Service when `ingest.config.listen.http` is
  set. See [Ingest](website/docs/ops/ingest.md#push-documents-sent-over-http).

- `mindd-ingest` connector `git`: a branch or tag of a repository, over
  HTTPS (token from the environment), SSH (key and `known_hosts`, always
  checked) or `file://`, in pure Go with no git binary. Each pass makes a
  shallow fetch and lists the commit's tree; a file's revision is its blob
  hash, so an unchanged file is not reprocessed and removed or renamed files
  are retired. Engines now close their connector, so a temporary clone is
  removed when a command ends. See [Ingest](website/docs/ops/ingest.md#git-a-repository).

- `mindd-ingest` connectors `fs` (a directory tree, confined to its root,
  symbolic links skipped) and `s3` (a bucket of any S3-compatible store), and
  the `text` pipeline: plain text and Markdown cut into passages of about 400
  tokens, structure first, each with its heading path and a `lines=` locator in
  its `derived_from` reference. Files or objects that disappear from a source
  are retired; a pass that lists nothing while items are indexed fails instead.
  The Helm chart takes `ingest.extraEnv`, `ingest.extraVolumes` and
  `ingest.extraVolumeMounts` for connector credentials and mounted files.

- The `mindd-ingest` `text` pipeline reads HTML, PDF, DOCX and PPTX as well,
  each passage with a locator into its document (`block=`, `page=`,
  `paragraph=`, `slide=`). HTML is read without navigation and other
  boilerplate; PDF through PDFium compiled to WebAssembly (no cgo), with
  running headers and footers dropped and a `pdf_timeout` per document. A PDF
  without a text layer is parked as failed. The fs and s3 connectors take these
  formats by default.

- `mindd-context` (preview), the serving half of the context plane: one
  `mindd.context.v1.Context/Recall` call over gRPC or HTTP/JSON reads the
  semantic, graph, episodic and kv lanes at once, fuses them by reciprocal
  rank, keeps only the newest revision of each document and packs the result
  into an item and token budget, each item with its reference, origin and
  lineage. It holds no credential: every read carries the caller's own token,
  so a narrower token gets the part of the bundle it may read, with warnings
  for the rest. In the release archives and the container image.

- `mindd-context` serves MCP at `/mcp` on its HTTP listener: streamable HTTP,
  stateless, every protocol revision from 2024-11-05 to 2026-07-28, each
  request with its caller's own token (`Authorization: Bearer`, `401` with a
  `WWW-Authenticate` challenge without one). Tools: `context_recall`,
  `memory_remember` and `memory_forget` in a configured memory namespace, and
  the eight tools of `mindctl mcp`. Every tool declares output schemas and
  read-only, destructive and idempotent hints. Browser origins must be in
  `mcp.allowed_origins`; bodies are limited to 1 MiB. See
  [Context](website/docs/ops/context.md#mcp).

- docker compose: a `context` profile runs `mindd-ingest` on a SeaweedFS
  bucket and `mindd-context` beside mindd, and `scripts/e2e-m1.sh` (`make
  e2e`, and a CI job) checks the M1 exit criterion on it: a PDF and a Markdown
  file dropped into the bucket are recalled over MCP with their source
  documents, limited by the caller's token. See
  [Quickstart](website/docs/quickstart.md).

- Helm: `context.enabled` runs `mindd-context` as a Deployment and Service from
  the same image, with `context.config` rendered into `context.yaml` and an
  optional serving certificate. See [Helm](website/docs/deploy/helm.md).
  See [Context](website/docs/ops/context.md).

- Releases are signed with Sigstore cosign (keyless): the container image (the
  multi-arch index and every platform image, by digest) and `checksums.txt`,
  which covers every archive, with a `checksums.txt.sigstore.json` bundle.
  See [Install → Verify signatures](website/docs/install.md#verify-signatures).

### Fixed

- The HTTP/JSON gateway works when `server.grpc.tls` is set. It dialled the
  gRPC listener without TLS and failed; it now reaches the server in process,
  so it needs no client certificate either.
- Postgres drivers make their schema changes under one advisory lock. Replicas
  that started together against an empty or older database could fail with
  `duplicate key value violates unique constraint "pg_type_typname_nsp_index"`
  (or `pg_extension_name_index`) and exit. The migration runners of kv,
  episodic and lease are now one shared runner; recorded versions are unchanged.

### Changed

- Access-log lines and spans name the caller of every call with a verified
  token: `tenant`, `agent`, `subject`, `token_id` and `issuer`, plus `block`,
  `op` and `namespace`. Streaming calls now carry their namespace in the log,
  the span and `mindd.op.duration`. Logs can
  now hold personal data if your tokens name people. See
  [Observability](website/docs/ops/observability.md#logs).
- `mindctl token issue` mints `kv.get,kv.put,kv.delete,kv.scan` when `--ops`
  is not given, instead of the verb-only `get,put,delete,scan`, and warns when
  `--ops` holds a bare verb.
- `mindctl mcp`: every tool now returns structured content, a JSON object
  matching a declared output schema, with the same JSON as text. `kv_get`
  returns `{found, value, version}` instead of the raw value or
  `(not found)`, and `kv_put`, `semantic_upsert` and `episodic_append` return
  objects instead of sentences. `episodic_range` now fails when the stream
  breaks part-way instead of returning the events read so far as the whole
  range, and cancelling a call in the host now cancels the request to mindD.
  See [MCP server](website/docs/clients/mcp.md).

- The `s3` artifact driver and the `s3` ingest connector use the AWS SDK for
  Go v2 in place of their previous S3 client library, so mindD depends on no
  single store vendor. Existing configuration keeps working: `endpoint` is
  still `host[:port]`, buckets are still addressed path style except on AWS,
  Google Cloud Storage and Aliyun OSS endpoints, and without `region` the
  bucket's region is still read from the store. Requests carry checksums only
  where S3 requires them, and uploads go up as plain signed parts of at least
  16 MiB, so stores that reject the SDK's default checksum trailers work.
- The `s3` artifact driver no longer requires `access_key` and `secret_key`:
  with neither set it uses the AWS default credential chain (environment,
  shared config, EKS web identity, ECS or EC2 instance role). An
  `access_key_env` or `secret_key_env` that names an empty variable is now a
  startup error. See [Artifact](website/docs/blocks/artifact.md#configuration).

### Security

- Policy rules that match on `namespace` now apply to `Artifact/Put`. The
  upload's namespace sits in its first message's `init` part, where the policy
  check did not look, so up to 0.3.0 such rules never matched an upload: a
  token covering an artifact namespace could store and replace artifacts there
  although a rule denied it, rate limits keyed on namespace did not count
  uploads, and under `default: deny` a namespace `allow` rule did not admit
  them. Token scope was always enforced. A refused upload now returns the
  policy's status instead of `InvalidArgument`.

- PASETO tokens are refused before their `nbf` time, as JWTs already were; the
  claim used to be ignored, so a token minted for later use worked at once. One
  minute of clock skew is allowed, and a malformed `nbf` is refused. Tokens
  minted by `mindctl` are not affected.

- A bare `inspect` grant no longer reaches `admin.inspect`: the Admin service's
  cross-namespace introspection now needs `admin.inspect`, `admin.*` or `*`.
  Up to 0.3.0 a token minted with `--ops inspect` for leases also gained it.
  A token that relied on that must be reissued with `admin.inspect`.
- `golang.org/x/net` 0.62.0 → 0.64.0 (GO-2026-7051, in IDNA host name
  handling), reachable from the OpenAI-compatible embedder's HTTP client.
  OpenTelemetry 1.47 → 1.48 alongside, with the resource's semantic
  conventions moved to schema 1.45 to match the SDK.
- `github.com/klauspost/compress` 1.20.1 → 1.20.2 (GO-2026-6865, a panic on
  two-block frames). No mindD code calls the affected function; updated so
  govulncheck stays clean.

### Known limitations

- **Capability ops still match on the bare verb** for the ops that predate
  0.2.0, unless `auth.strict_ops` is on.
- **`tenant_isolation` defaults to false.**
- Leases compare an application-clock expiry with the database clock, and
  expired leases are never reclaimed from storage.
- The gRPC reflection service is on by default and exempt from auth.
- The check for namespaces sharing a semantic table compares connection
  strings.
- The Helm chart's Service does not expose the `server.spiffe.token_only`
  ports.
- `mindd-ingest` and `mindd-context` are previews: their configuration, the
  `mindd.context.v1` API and the MCP tools may still change.

## [0.3.0] - 2026-12-06

Lineage on episodic events and artifacts, and dependency updates that fix
vulnerabilities reachable from the gRPC server. **Everyone on 0.2.0 should
upgrade.**

### Upgrading from 0.2.0

- The Postgres episodic driver applies migration 6 at startup, unless you
  skip migrations, in which case apply it before upgrading. It adds a column
  with a constant default, so existing rows are not rewritten. A 0.2.0 server
  ignores the column if you roll back.
- Nothing else changes in configuration, tokens or the API.

### Security

- **Vulnerable dependencies reachable from the server**, found with
  govulncheck and fixed by updating:
  - `google.golang.org/grpc` 1.81.0 → 1.84.0: a request without an authority
    or Host header could panic the server (GO-2026-6443); fragmented HTTP/2
    DATA frames could exhaust its memory (GO-2026-6348); GO-2026-6061.
  - `golang.org/x/net` 0.52.0 → 0.60.0: HTTP/2 crash, memory and CPU
    exhaustion issues (GO-2026-6603, -6611, -6612, -6617).
  - `golang.org/x/text` 0.35.0 → 0.42.0 (GO-2026-5970, GO-2026-6629).
  - OpenTelemetry 1.43.0 → 1.47.0 (GO-2026-6505, GO-2026-6974).
- Release binaries and images are built with the latest Go 1.26 patch, and CI
  and the release fail on any vulnerability the code reaches.

### Added

- Episodic events and artifacts store `derived_from`: every driver (memory,
  Postgres, fs, S3) saves it on `Append` / `Put` and returns it on every read.
  Up to 16 references, validated like the other blocks; a malformed one is
  `InvalidArgument`. See [Lineage](website/docs/concepts/lineage.md).
  Reverse lookup for these two blocks is not available yet.
- The Postgres episodic driver adds a `derived_from jsonb NOT NULL DEFAULT '[]'`
  column (migration 6). Existing events read as having no references, and a
  server on 0.2.0 ignores the column if you roll back.

### Fixed

- The S3 artifact driver now stores the SHA-256: `Stat` and `List` report the
  digest, where they returned an empty one before. The service records it with
  a conditional self-copy of the object once the upload finishes. Objects
  larger than 5 GiB (the limit of one copy) and objects written by 0.2.0 or
  earlier still report none; the `Put` response always carried it.

### Changed

- A request that sets `derived_from` on an episodic `Append` or an artifact
  `Put` is stored, not refused with `Unimplemented`. A server on 0.2.0 or
  earlier still refuses it, so clients that need the field should check the
  server version.
- The S3 artifact driver keeps `derived_from` in the object's user metadata and
  refuses (`InvalidArgument`) a list whose encoding exceeds 1280 bytes, since S3
  allows 2 KiB of user metadata per object in total.

## [0.2.0] - 2026-11-29

Semantic documents and lineage, a Go client, and security fixes. **Everyone on
0.1.0 should upgrade; read the upgrade notes first.**

### Upgrading from 0.1.0

Check these before you replace a running server.

- **`mindd` may refuse to start.** It does when two semantic namespaces on one
  Postgres database would use the same table. If both have been in use, that
  table holds the records of both, and renaming a namespace does not separate
  them: load separate namespaces again from a trusted source. See **Security**.
- **`Semantic/Expire` without a filter now matches every record on Postgres**,
  up to `max_rows`, including for hard delete. It used to match only records
  written without metadata. Check every caller that sends no filter.
- **Namespace and `cap` policy rules now apply to streaming RPCs.** A call that
  your rules did not reach before may now be denied or rate limited.
- **The first start changes the Postgres schema.** It adds columns to semantic
  and graph tables and builds indexes, including any that were missing for
  semantic namespaces of 52 characters or more. On large tables this delays the
  start and blocks writes.
- **Rolling back:** 0.1.0 runs against the upgraded database, but brings its
  bugs back, and a record it rewrites keeps the document fields and
  `derived_from` that 0.2.0 stored.
- **Docker Compose** now uses SeaweedFS in place of MinIO and starts with an
  empty store. Artifacts kept by the old stack are not carried over.
- **Helm:** the chart's default image tag, `0.1.0`, was never published, so a
  default install could not pull its image. It is now `v0.2.0`. If you set
  `image.tag` yourself, update it.

### Security

- **Two semantic namespaces could share one Postgres table, bypassing
  namespace-scoped authorization**
  ([GHSA-4r47-v2f8-9x27](https://github.com/vibed-project/mindD/security/advisories/GHSA-4r47-v2f8-9x27);
  affects 0.1.0). The table name is `semantic_<namespace>` with `-` turned into
  `_`, matched without regard to case and cut at 63 bytes, so for example
  `team-a` and `team_a` shared a table, and a token for one namespace could
  read, change and delete the other's records through its own. `mindd` now
  refuses to start when two namespaces configured with the same database
  connection string would use one table. It does not separate records already
  mixed, and does not detect two different strings that reach one database.

- **Namespace-scoped policy rules now apply to streaming RPCs.** `PolicyStream`
  built its hook with an empty `Namespace`, because the namespace arrives in
  the stream's first message rather than in the interceptor's arguments. A rule
  such as `deny namespace: ["secret-*"]` — the shape used in
  `configs/example.yaml` — therefore never matched `KV/Scan`,
  `Episodic/Range`, `Episodic/Tail`, `Artifact/Put`, `Artifact/Get` or
  `Artifact/List`, and those calls fell through to the default effect. `cap`
  rules were inert on the same methods for the same reason.

  The decision is now deferred to the first `RecvMsg`, where the request is
  available and the hook is populated exactly as the unary path does. It is
  evaluated once per RPC, not once per message: a `rate_limit` rule consumes a
  bucket token per evaluation, so a per-message check would charge a streaming
  call many times over. A handler that reports success without ever receiving
  a message now fails closed rather than reading as an allow.

  Note this only affected the *policy engine*. The capability token's own
  namespace pattern was, and is, enforced on every RPC inside each service.

### Added

- ADR-0004 places data intake and context serving in a planned context plane,
  outside the sidecar.
- CI rejects incompatible proto changes, stale generated stubs, RPCs with no
  policy mapping, and context-plane imports of sidecar internals.
- Tokens accept a block wildcard: `kv.*` grants every op in the `kv` block.
- The `semantic.get` and `semantic.scan` ops, for the new reads by id. A
  verb-only grant (`get`, `scan`) does not match them; they need the dotted
  form, `semantic.*` or `*`. Verb-only grants of existing ops are unchanged.
- A Go client, `pkg/client`, with token sources, per-call tokens, stream and
  artifact helpers, and retries for reads. `mindctl` uses it, so its read
  commands and MCP tools now retry when the server is unavailable.
- Wire definitions for lineage and documents: `mindd.common.v1.Ref`,
  `derived_from` on semantic records, graph nodes and edges, episodic events and
  artifacts, document fields on semantic records, and the `Get`, `MultiGet`,
  `Scan` and `ListDerived` RPCs. On episodic events and artifacts,
  `derived_from` is **not implemented yet:** a request that sets it is refused
  with `Unimplemented`, so that nothing is silently ignored. Earlier servers
  ignore the new fields without an error: an `Expire` restricted only by `doc_id` can
  reach records outside the document, so restrict its `filter` as well.
- Semantic documents: `Get`, `MultiGet` and `Scan`; the `doc_id`,
  `chunk_index`, `uri`, `content_type` and `modality` record fields; `doc_id` on
  `Search` and `Expire`; and `modalities` on `Search`. Both drivers implement
  them, and the Python, TypeScript and Go clients wrap them. Postgres adds the
  columns and two indexes at startup. Building the indexes on a large table
  delays that start and blocks writes to it meanwhile. Drivers written outside
  this repository must add `Get` and `Scan`.
- Lineage for semantic records and graph nodes and edges: `derived_from` is
  stored and returned, and `Semantic/ListDerived` and `Graph/ListDerived` list
  what names a source, in pages. `internal/lineage` holds the reference type.
  Both drivers of each block implement it, and the Python and TypeScript
  clients wrap the lookups. Postgres adds a `derived_from` column and a GIN
  index to each semantic table, `graph_nodes` and `graph_edges` at startup.
  Building the indexes on large tables delays that start and blocks writes to
  them meanwhile. Drivers written outside this repository must add
  `ListDerived` (semantic), or `DerivedNodes` and `DerivedEdges` (graph).

### Changed

- Code generator versions are pinned, so regenerating stubs without a proto
  change produces no diff. The Go plugins no longer need to be installed.

### Fixed

- The semantic Postgres driver now creates every index for long namespace
  names. Index names were built from the table name, which Postgres cuts at 63
  bytes, so from 52 characters of namespace some indexes were silently
  skipped, and from 54 all of them but the primary key, including the vector
  and full-text indexes. Existing indexes are kept. **The first start after
  upgrading builds the missing ones**: on a large table that delays the start
  and blocks writes to it meanwhile. Namespaces of up to 51 characters are not
  affected.
- `Semantic/Expire` with no filter now matches every record on Postgres, as
  documented and as the memory driver does. It used to match **only records
  written without metadata**. A request without a filter, which used to change
  fewer records or none, can now change up to `max_rows` of any, including by
  hard delete. Check any such caller before upgrading.
- The memory semantic driver keeps `created_at` when a record is upserted again,
  as the Postgres driver does.
- `make proto-python` used the newest protobuf plugin, which raised the
  runtime the generated stubs require above the minimum that
  `sdk/python/pyproject.toml` declares.
- Neither SDK shipped its license text. Both declare Apache-2.0, whose §4(a)
  requires the license to travel with each distribution and §4(d) the NOTICE;
  the built wheel, sdist and npm tarball contained neither. Both packages now
  carry `LICENSE` and `NOTICE`.
- The Python SDK declared the `Typing :: Typed` classifier but shipped no
  PEP 561 marker, so every consumer's type checker silently ignored its
  annotations:

  ```
  error: Skipping analyzing "mindd.kv.v1": module is installed,
         but missing library stubs or py.typed marker  [import-untyped]
  ```

  `src/mindd/py.typed` is now included in the wheel.

### Known limitations

- **Capability ops match on the bare verb**, except `semantic.get` and
  `semantic.scan`. A token minted with `--ops inspect` for the `lease` block
  also satisfies `admin.inspect`, which is not namespace scoped. Mint
  fully-qualified ops.
- **`tenant_isolation` defaults to false.**
- **The access log and traces carry no principal.**
- `artifact` on s3 does not persist `sha256` or `size`.
- Leases compare an application-clock expiry with the database clock, and
  expired leases are never reclaimed from storage.
- The gRPC reflection service is registered unconditionally and is exempt from
  auth.
- The HTTP/JSON gateway does not serve the graph or admin services.
- `derived_from` is not stored on episodic events or artifacts; a request that
  sets it is refused.
- The check for namespaces sharing a semantic table compares connection
  strings. It does not see another server using the same database.

## [0.1.0] - 2026-08-23

First tagged release. All six memory blocks work over their documented
backends, with a gRPC API, an HTTP/JSON mirror, PASETO/JWT capability tokens,
a policy engine, OpenTelemetry tracing and Prometheus metrics.

### Blocks and drivers

| Block | Purpose | Drivers |
|---|---|---|
| `kv` | Typed, TTL'd key-value | memory, postgres |
| `episodic` | Append-only event log with Range + Tail | memory, postgres |
| `semantic` | Embed-and-search; bitemporal and revisable | memory, postgres (pgvector) |
| `artifact` | Blob storage with metadata | memory, fs, s3/minio |
| `lease` | Distributed locks with TTL | memory, postgres |
| `graph` | Typed nodes/edges with bounded traversal | memory, postgres |

### Security

- **Artifact ids are validated on every path.** The `fs` driver applied its id
  regex only in `Put` and `List`, so `Stat`, `Open`, `Delete` and `PatchMeta`
  built filesystem paths straight from the caller's id: a capability scoped to
  one namespace could read and delete files anywhere the process could reach.
  Validation now lives in `internal/artifact/validate.go` and is applied in the
  `fs` driver's `paths()`, in the `s3` driver's key construction, and at the
  RPC boundary. `.` and `..` are rejected explicitly — they match the id
  character class and are exactly what `filepath.Join` treats as traversal.
- **The Helm chart no longer ships a default signing key.** It previously
  defaulted `config.auth.paseto.public_key_hex` to this repository's
  development key, whose private half is published alongside it, together with
  `policy.default: allow` — so a default `helm install` accepted tokens anyone
  who had read the repo could mint, for any tenant. The chart now fails at
  template time if the key is unset, and also if it is set to that known
  keypair.
- **Tenant isolation works on the `fs` artifact driver.** The qualified
  `<tenant>\x1f<namespace>` form was rejected by the old namespace regex, so
  `Put` and `List` failed for every tenant-isolated deployment while the
  unvalidated read paths traversed freely.

### Fixed

- `kv` on postgres lost version increments under concurrent create.
  `SELECT ... FOR UPDATE` takes no lock when the row does not exist, so
  concurrent first writers all computed version 1 and the `ON CONFLICT` branch
  wrote that stale value instead of incrementing. Measured 4979 and 4991 of
  5000 across two runs of the block's own conformance case, which had never
  been executed by CI.
- `internal/version` falls back to `debug.ReadBuildInfo()`, so a binary from
  `go install ...@v0.1.0` reports the tagged version instead of `dev`.
- The Dockerfile gave BuildKit's `TARGETOS`/`TARGETARCH` defaults, which
  shadows the per-platform values it injects — every platform cross-compiled to
  amd64, so an arm64-labelled image contained x86-64 binaries.
- Python SDK dependency floors were below what the committed stubs require.
  `protobuf>=7.35` raised `VersionError` (gencode is 7.36) and `grpcio>=1.60`
  raised `TypeError` on stub construction (`_registered_method` landed in
  1.63). Both verified against real installs and raised.
- TypeScript SDK required `@bufbuild/protobuf ^2.2.0`, but the generated code
  imports `@bufbuild/protobuf/codegenv2`, whose exports entry first appears in
  2.5.0.

### Added

- **Tag-triggered server releases** (`.github/workflows/release.yml`). Pushing
  `v*` re-runs vet, unit, integration and lint against the tagged commit, then
  publishes a semver-tagged multi-arch image to GHCR alongside `:latest` and
  attaches cross-platform `mindd`/`mindctl` binaries plus `checksums.txt` to a
  GitHub Release. Previously a tag fired no workflow at all.
- **CI runs the integration suite.** Every production driver — postgres for
  kv/episodic/semantic/graph/lease and s3 for artifact — sits behind the
  `integration` build tag, so before this the only storage code CI had ever
  executed was the in-memory drivers.
- Container images carry `org.opencontainers.image.*` labels.
- CI builds and tests both SDKs. The Python job installs at the declared
  dependency floors and constructs a gRPC stub, which is what catches a stale
  floor or a regenerated-but-incompatible proto stub. (The SDK's own pytest
  suite is skipped without a live server, so it currently proves only that the
  suite imports.)
- This changelog, and `SECURITY.md`.

### Known limitations

- **The policy engine does not see the namespace on streaming RPCs.**
  `KV/Scan`, `Episodic/Range`, `Episodic/Tail`, `Artifact/Put`, `Artifact/Get`
  and `Artifact/List` reach the policy hook with an empty namespace, so a rule
  like `deny namespace: ["secret-*"]` does not match them and they fall through
  to the default effect. Namespace-scoped deny rules are only reliable on unary
  RPCs in this release. *(Fixed in 0.2.0.)*
- **Capability ops match on the bare verb.** A token minted with `--ops inspect`
  for the `lease` block also satisfies `admin.inspect`, which is not namespace
  scoped and exposes cross-namespace introspection. Mint tokens with
  fully-qualified ops (`kv.get`, not `get`) until this is tightened.
- **`tenant_isolation` defaults to false**, meaning every tenant shares one
  physical store and only the token's namespace pattern separates them.
- **The access log and traces carry no principal.** The observability
  interceptor runs above auth, so no request is attributed to a tenant, agent
  or token id.
- `artifact` on s3 does not persist `sha256` or `size` (the metadata patch hook
  is unimplemented for that driver), so `Stat`/`List` report an empty digest.
- Leases derive expiry from the application clock and compare it against the
  database clock; clock skew between the two can expire or extend a lease.
- Expired leases are never reclaimed from storage.
- The gRPC reflection service is registered unconditionally and is exempt from
  auth, so an exposed sidecar reveals its schema to unauthenticated callers.

[Unreleased]: https://github.com/vibed-project/mindD/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/vibed-project/mindD/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/vibed-project/mindD/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/vibed-project/mindD/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/vibed-project/mindD/releases/tag/v0.1.0
