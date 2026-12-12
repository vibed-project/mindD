---
title: Ingest (preview)
sidebar_position: 4
---

# Ingest (preview)

`mindd-ingest` is the intake half of the [context plane](../concepts/architecture.md):
it reads documents from sources and stores them, and what it makes of them, in
mindD. It is a **client** of mindD. It never touches a database or a driver; it
calls the same gRPC API as any agent, with a token of its own.

:::note Preview
The binary, its config and its metrics are in place. **No connector or
pipeline ships yet**, so a build today knows no `connector:` or `pipeline:` name
and `validate` says so. Connectors for directories and S3 and the text, Markdown
and PDF pipelines come next. The binary ships in the release archives and in the
container image, and the Helm chart can run it (see below).
:::

## What it does to a document

For every item a source reports as new or changed:

1. stores the raw bytes as an artifact, which is the lineage anchor;
2. extracts and shapes them into chunks, and optionally graph nodes and edges;
3. upserts the chunks as semantic records, at most 64 per call;
4. retires the previous revision's records;
5. appends one audit event, then records the new state.

Every record, node and the audit event carry a
[`derived_from`](../concepts/lineage.md) reference to the raw artifact, with its
SHA-256 and the chunk's location (`page=3`, `row=118`).

Each step is safe to repeat, so a crash at any point is repaired by running
again. Between steps 3 and 4 both revisions are live; recall is meant to keep
only the newest per document. A change to a source's access list, or to the
pipeline's name, options or version, processes its items again even if their
revision did not change.

A source that goes A, B, A does not reuse A's ids: each attempt carries a
generation counter, so A's first validity period is kept.

## Commands

```bash
mindd-ingest --config ingest.yaml validate [--sample N]
mindd-ingest --config ingest.yaml sync <source> [--retry-failed]
mindd-ingest --config ingest.yaml run
```

- **`validate`** checks the config, builds each source's connector and pipeline,
  and reaches every namespace with a read-only call, so a wrong token or a
  missing namespace shows before the first sync. It cannot test the audit
  namespace, which the token may only append to. `--sample N` also runs the
  first N items of each source through the pipeline and prints the chunks it
  would make, writing nothing.
- **`sync <source>`** makes one pass and prints what it did. It exits non-zero
  if the pass itself failed, not if single items did; those are counted and
  kept for the next run. `--retry-failed` also retries items that were parked.
- **`run`** syncs every source at start and then every `interval`, with a little
  jitter, until stopped by SIGINT or SIGTERM. A source held by another replica
  is skipped; one that fails does not stop the others.

## Configuration

```yaml
mindd:
  addr: "dns:///mindd:7777"
  token_env: MINDD_INGEST_TOKEN        # or token_file, which is re-read on every call
  tls: { ca_file: /etc/mindd/ca.crt }  # or insecure: true for local development
  timeout: 30s                         # optional default deadline
state:
  kv: ingest-state                     # cursors and per-item state
  lease: ingest-locks                  # one lock per source
  audit: ingest-audit                  # one event per changed item
observability:
  logging: { level: info, format: json }
  metrics: { addr: ":9092" }           # Prometheus; leave out to turn off
sources:
  - name: docs                         # lower case, digits, - and _, up to 32
    connector: <name>
    options: {}                        # the connector's settings
    interval: 5m
    pipeline: { name: <name>, options: {} }
    targets: { artifact: raw, semantic: knowledge, graph: entities }  # graph is optional
    on_delete: invalidate              # or purge
    limits:
      max_item_bytes: 67108864         # held in memory while an item is processed
      max_chunks_per_item: 10000
      max_items_per_run: 0             # 0 = no limit
      max_attempts: 5
      workers: 4
      lease_ttl: 30s
```

The file is strict: an unknown key is an error, and `validate` reports every
problem at once. It holds no secrets; the token comes from an environment
variable or a file.

`on_delete: invalidate` closes the records of an item that disappeared from the
source and keeps them for `as_of` reads. `purge` removes the records of every
revision and the raw artifacts for good, for erasure requests.

## The token

Give the ingest deployment its own token, limited to its namespaces:

```bash
mindctl token issue --tenant acme --agent ingest --ttl 24h \
  --ns 'artifact/raw,semantic/knowledge,graph/entities,kv/ingest-state,lease/ingest-locks,episodic/ingest-audit' \
  --ops 'artifact.*,semantic.*,graph.*,kv.*,lease.*,episodic.append'
```

It needs no `admin.inspect`. Run one deployment per trust zone: whoever holds
this token can write to every target namespace.

## What it keeps in mindD

| Where | Key or event |
|---|---|
| kv `state.kv` | `src/<source>/cursor` and `src/<source>/item/<sha256 of item id>` |
| lease `state.lease` | `src/<source>`, renewed while a sync runs |
| episodic `state.audit` | type `ingest.item`, deduplicated per revision attempt |
| artifact | `<source>.<hash16>.<rev12>`, one per revision |

The cursor moves only after everything discovered was handed to the pipeline,
so a crash discovers the same items again. An item that fails is not lost with
the cursor: its state holds it, and the next run retries it. After
`max_attempts` it is parked as `failed` until `--retry-failed`.

## Metrics

| Series | Meaning |
|---|---|
| `mindd_ingest_items_total{source,outcome}` | items by outcome: `indexed`, `unchanged`, `deleted`, `retry`, `failed` |
| `mindd_ingest_bytes_total{source}` | raw bytes fetched and stored |
| `mindd_ingest_step_duration_seconds{source,step}` | time in each step: `pending`, `artifact`, `upsert`, `graph_intent`, `graph`, `retire`, `audit`, `commit` |
| `mindd_ingest_lag_seconds{source}` | seconds since the source last synced without error; absent until the first success |

Alert on `lag` growing past a few intervals, and on a rising `failed` count.

## Running it on Kubernetes

The image holds `mindd-ingest` beside `mindd`, and the Helm chart runs it as its
own Deployment when `ingest.enabled` is true (it is off by default). Create the
token Secret first; the chart never renders a token:

```bash
kubectl create secret generic mindd-ingest-token --from-literal=token="$TOKEN"
helm upgrade --install mindd deploy/helm/mindd \
  --set ingest.enabled=true \
  --set ingest.token.existingSecret=mindd-ingest-token \
  -f my-sources.yaml      # holds ingest.config.sources
```

`ingest.config` is rendered into `ingest.yaml` as above. Leave
`ingest.config.mindd.addr` empty to point at the release's own `mindd` Service.
The three state namespaces must exist on the server. The chart refuses to render
with no sources or no token. More than one replica only buys failover: a lease
lets one replica sync a source at a time.
