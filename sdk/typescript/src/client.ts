// High-level TypeScript client for mindd.
//
// Usage:
//
//   import { MindD } from "@mindd/client";
//
//   const m = new MindD("127.0.0.1:7777", { token: process.env.MINDD_TOKEN! });
//   await m.kv.put("scratchpad", "hello", new TextEncoder().encode("world"));
//   const rec = await m.kv.get("scratchpad", "hello");
//   console.log(new TextDecoder().decode(rec.value));
//
// The block clients (`m.kv`, `m.episodic`, `m.semantic`, `m.artifact`,
// `m.lease`, `m.graph`) plus `m.admin` (cross-namespace introspection) wrap the
// generated stubs with idiomatic types and inject the capability token on every
// call.
import { create } from "@bufbuild/protobuf";
import type { MessageInitShape } from "@bufbuild/protobuf";
import type { Client, Interceptor, Transport } from "@connectrpc/connect";
import { createClient } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";

import { capabilityInterceptor } from "./auth.js";
import { toDuration, toTimestamp, toU64 } from "./convert.js";

import { KV } from "./gen/mindd/kv/v1/kv_pb.js";
import type {
  DeleteResponse as KVDeleteResponse,
  GetResponse as KVGetResponse,
  KVItem,
  PutResponse as KVPutResponse,
} from "./gen/mindd/kv/v1/kv_pb.js";
import { Episodic } from "./gen/mindd/episodic/v1/episodic_pb.js";
import type {
  Event,
  ExpireAction as EpisodicExpireAction,
} from "./gen/mindd/episodic/v1/episodic_pb.js";
import { Semantic } from "./gen/mindd/semantic/v1/semantic_pb.js";
import type {
  FieldPredicateSchema,
  GetResponse as SemanticGetResponse,
  ListDerivedResponse as SemanticListDerivedResponse,
  Hit,
  Modality,
  Record as SemanticRecord,
  RecordSchema,
  SearchMode,
  ExpireAction,
  UpsertResponse,
} from "./gen/mindd/semantic/v1/semantic_pb.js";
import { Artifact } from "./gen/mindd/artifact/v1/artifact_pb.js";
import type {
  ArtifactMeta,
  ArtifactRef,
  PutRequest as ArtifactPutRequest,
  StatResponse as ArtifactStatResponse,
} from "./gen/mindd/artifact/v1/artifact_pb.js";
import { PutRequestSchema as ArtifactPutRequestSchema } from "./gen/mindd/artifact/v1/artifact_pb.js";
import { Lease } from "./gen/mindd/lease/v1/lease_pb.js";
import type {
  InspectResponse as LeaseInspectResponse,
  LeaseHandle,
} from "./gen/mindd/lease/v1/lease_pb.js";
import type { RefSchema } from "./gen/mindd/common/v1/common_pb.js";
import { Graph } from "./gen/mindd/graph/v1/graph_pb.js";
import type {
  Direction,
  EdgeSchema,
  ListDerivedResponse as GraphListDerivedResponse,
  NeighborsResponse,
  Node as GraphNode,
  NodeSchema,
  Subgraph,
} from "./gen/mindd/graph/v1/graph_pb.js";
import { Admin } from "./gen/mindd/admin/v1/admin_pb.js";
import type { ListNamespacesResponse, WhoAmIResponse } from "./gen/mindd/admin/v1/admin_pb.js";

/** A caller-supplied record for `semantic.upsert`. */
export type SemanticRecordInput = MessageInitShape<typeof RecordSchema>;
/** A caller-supplied structured predicate for `semantic.search`. */
export type FieldPredicateInput = MessageInitShape<typeof FieldPredicateSchema>;
/** A caller-supplied node for `graph.upsertNodes`. */
export type NodeInput = MessageInitShape<typeof NodeSchema>;
/** A reference to a source record, for `derivedFrom` and `listDerived`. */
export type RefInput = MessageInitShape<typeof RefSchema>;
/** A caller-supplied edge for `graph.upsertEdges`. */
export type EdgeInput = MessageInitShape<typeof EdgeSchema>;

const CHUNK_SIZE = 64 * 1024;

// ---------------------------------------------------------------------------
// KV

export interface KVPutOptions {
  /** Time-to-live in seconds; omit for no expiry. */
  ttlSeconds?: number;
  contentType?: string;
  metadata?: Record<string, string>;
  /** Optimistic concurrency: write only if the stored version equals this. */
  ifVersion?: number | bigint;
}

export interface KVScanOptions {
  keyPrefix?: string;
  limit?: number;
  includeValues?: boolean;
  /**
   * Resume cursor: an exclusive lower bound on key (byte order). Pass the last
   * key from the previous page to continue. Scan streams keys ascending, so the
   * last key received is the next token.
   */
  startAfter?: string;
}

class KVClient {
  constructor(private readonly stub: Client<typeof KV>) {}

  put(
    namespace: string,
    key: string,
    value: Uint8Array,
    opts: KVPutOptions = {},
  ): Promise<KVPutResponse> {
    return this.stub.put({
      namespace,
      key,
      value,
      contentType: opts.contentType ?? "",
      metadata: opts.metadata,
      ttl: toDuration(opts.ttlSeconds),
      ifVersion: toU64(opts.ifVersion),
    });
  }

  get(namespace: string, key: string): Promise<KVGetResponse> {
    return this.stub.get({ namespace, key });
  }

  /**
   * Fetch many keys in one round-trip. Missing or expired keys are omitted and
   * repeats are deduplicated; results are ordered by key.
   */
  async multiGet(namespace: string, keys: string[]): Promise<KVItem[]> {
    return (await this.stub.multiGet({ namespace, keys })).items;
  }

  delete(
    namespace: string,
    key: string,
    opts: { ifVersion?: number | bigint } = {},
  ): Promise<KVDeleteResponse> {
    return this.stub.delete({ namespace, key, ifVersion: toU64(opts.ifVersion) });
  }

  /** Stream every item in a namespace (optionally under a key prefix). */
  scan(namespace: string, opts: KVScanOptions = {}): AsyncIterable<KVItem> {
    return this.stub.scan({
      namespace,
      keyPrefix: opts.keyPrefix ?? "",
      limit: opts.limit ?? 0,
      includeValues: opts.includeValues ?? false,
      startAfter: opts.startAfter ?? "",
    });
  }
}

// ---------------------------------------------------------------------------
// Episodic

export interface EpisodicAppendOptions {
  payload?: Uint8Array;
  metadata?: Record<string, string>;
  role?: string;
  sessionId?: string;
  /**
   * Idempotency key. The first append for a (namespace, dedupKey) writes; a
   * retry with the same key returns the stored event unchanged.
   */
  dedupKey?: string;
  /** Ids of earlier events this one revises; the server tombstones them. */
  supersedes?: string[];
  /** Opaque provenance handle stored on the event. */
  source?: string;
  /** What the event was derived from (at most 16); fixed once appended. */
  derivedFrom?: RefInput[];
}

export interface EpisodicRangeOptions {
  afterCursor?: number | bigint;
  beforeCursor?: number | bigint;
  limit?: number;
  reverse?: boolean;
  /** Exclusive lower bound on event timestamp (ANDed with the cursor bounds). */
  afterTime?: Date;
  /** Exclusive upper bound on event timestamp. */
  beforeTime?: Date;
  /** Also return tombstoned (superseded or expired) events. */
  includeDeleted?: boolean;
  /** Equality predicates (empty = no filter), ANDed with the window. */
  sessionId?: string;
  role?: string;
  type?: string;
}

export interface EpisodicTailOptions {
  afterCursor?: number | bigint;
  includeHistorical?: boolean;
}

export interface EpisodicExpireOptions {
  action: EpisodicExpireAction;
  /** Required upper bound on affected events (oldest-first). */
  maxRows: number;
  /** Retention window upper bound; at least one of these is required. */
  beforeCursor?: number | bigint;
  beforeTime?: Date;
}

class EpisodicClient {
  constructor(private readonly stub: Client<typeof Episodic>) {}

  async append(
    namespace: string,
    type: string,
    opts: EpisodicAppendOptions = {},
  ): Promise<Event> {
    const resp = await this.stub.append({
      namespace,
      type,
      payload: opts.payload,
      metadata: opts.metadata,
      role: opts.role ?? "",
      sessionId: opts.sessionId ?? "",
      dedupKey: opts.dedupKey ?? "",
      supersedes: opts.supersedes ?? [],
      source: opts.source ?? "",
      derivedFrom: opts.derivedFrom ?? [],
    });
    return resp.event!;
  }

  /**
   * Replay historical events by cursor and/or timestamp window, optionally
   * filtered by sessionId/role/type (e.g. reconstruct one conversation).
   */
  range(namespace: string, opts: EpisodicRangeOptions = {}): AsyncIterable<Event> {
    return this.stub.range({
      namespace,
      afterCursor: toU64(opts.afterCursor) ?? 0n,
      beforeCursor: toU64(opts.beforeCursor) ?? 0n,
      limit: opts.limit ?? 0,
      reverse: opts.reverse ?? false,
      afterTime: toTimestamp(opts.afterTime),
      beforeTime: toTimestamp(opts.beforeTime),
      includeDeleted: opts.includeDeleted ?? false,
      sessionId: opts.sessionId ?? "",
      role: opts.role ?? "",
      type: opts.type ?? "",
    });
  }

  /** Follow the log live from a cursor (optionally replaying history first). */
  tail(namespace: string, opts: EpisodicTailOptions = {}): AsyncIterable<Event> {
    return this.stub.tail({
      namespace,
      afterCursor: toU64(opts.afterCursor) ?? 0n,
      includeHistorical: opts.includeHistorical ?? false,
    });
  }

  /**
   * Tombstone or remove events in a bounded retention window (a cursor/time
   * upper bound — at least one required), capped at maxRows (oldest-first).
   * Returns the number of events affected.
   */
  async expire(namespace: string, opts: EpisodicExpireOptions): Promise<bigint> {
    const resp = await this.stub.expire({
      namespace,
      beforeCursor: toU64(opts.beforeCursor) ?? 0n,
      beforeTime: toTimestamp(opts.beforeTime),
      action: opts.action,
      maxRows: opts.maxRows,
    });
    return resp.affected;
  }
}

// ---------------------------------------------------------------------------
// Semantic

export interface SemanticSearchOptions {
  queryText?: string;
  queryVector?: number[];
  topK?: number;
  /** Exact-match metadata filter. */
  filter?: Record<string, string>;
  /** Structured range/set predicates, ANDed with `filter`. */
  predicates?: FieldPredicateInput[];
  createdAfter?: Date;
  createdBefore?: Date;
  mode?: SearchMode;
  rerankCandidateK?: number;
  includePayload?: boolean;
  includeVector?: boolean;
  /** Evaluate validity at this instant instead of now (point-in-time recall). */
  asOf?: Date;
  includeInvalidated?: boolean;
  /** Return only each hit's record id and score. */
  idsOnly?: boolean;
  /** Only records of this document. */
  docId?: string;
  /** Only records of one of these modalities. */
  modalities?: Modality[];
}

/** Visibility and payload options shared by the semantic reads by id. */
export interface SemanticGetOptions {
  includePayload?: boolean;
  includeVector?: boolean;
  /** Evaluate validity at this instant instead of now (point-in-time read). */
  asOf?: Date;
  includeInvalidated?: boolean;
}

export interface SemanticScanOptions extends SemanticGetOptions {
  /** Resume cursor: an exclusive lower bound on id (byte order). */
  startAfter?: string;
  /** Maximum number of records; 0 or unset is unbounded. */
  limit?: number;
  /** Only records of this document, still ordered by id. */
  docId?: string;
}

/** Paging options of `semantic.listDerived` and `graph.listDerived`. */
export interface ListDerivedPageOptions {
  /** Page size; 0 or unset uses the server default. */
  limit?: number;
  /** `nextPageToken` of the previous response. */
  pageToken?: string;
  /** Also return the records, not only their ids. */
  includeRecords?: boolean;
  /** Evaluate validity at this instant instead of now. */
  asOf?: Date;
  includeInvalidated?: boolean;
}

export interface SemanticListDerivedOptions extends ListDerivedPageOptions {
  includePayload?: boolean;
  includeVector?: boolean;
}

export interface SemanticExpireOptions {
  action: ExpireAction;
  /** Required upper bound on affected records. */
  maxRows: number;
  filter?: Record<string, string>;
  /**
   * Only records of this document, ANDed with `filter`. A server older than
   * this field ignores it, so where one may be reached also restrict `filter`
   * to the same document.
   */
  docId?: string;
}

class SemanticClient {
  constructor(private readonly stub: Client<typeof Semantic>) {}

  upsert(namespace: string, records: SemanticRecordInput[]): Promise<UpsertResponse> {
    return this.stub.upsert({ namespace, records });
  }

  async search(namespace: string, opts: SemanticSearchOptions = {}): Promise<Hit[]> {
    const resp = await this.stub.search({
      namespace,
      queryText: opts.queryText ?? "",
      queryVector: opts.queryVector,
      topK: opts.topK ?? 0,
      filter: opts.filter,
      predicates: opts.predicates,
      mode: opts.mode,
      rerankCandidateK: opts.rerankCandidateK ?? 0,
      includePayload: opts.includePayload ?? false,
      includeVector: opts.includeVector ?? false,
      includeInvalidated: opts.includeInvalidated ?? false,
      idsOnly: opts.idsOnly ?? false,
      asOf: toTimestamp(opts.asOf),
      createdAfter: toTimestamp(opts.createdAfter),
      createdBefore: toTimestamp(opts.createdBefore),
      docId: opts.docId ?? "",
      modalities: opts.modalities,
    });
    return resp.hits;
  }

  /** Read one record by id; check `found`. Needs the `semantic.get` op. */
  get(namespace: string, id: string, opts: SemanticGetOptions = {}): Promise<SemanticGetResponse> {
    return this.stub.get({
      namespace,
      id,
      includePayload: opts.includePayload ?? false,
      includeVector: opts.includeVector ?? false,
      includeInvalidated: opts.includeInvalidated ?? false,
      asOf: toTimestamp(opts.asOf),
    });
  }

  /**
   * Read up to 256 records by id. Records that are missing or not visible are
   * omitted and repeats are deduplicated; results follow the order of `ids`.
   * Needs the `semantic.get` op.
   */
  async multiGet(
    namespace: string,
    ids: string[],
    opts: SemanticGetOptions = {},
  ): Promise<SemanticRecord[]> {
    const resp = await this.stub.multiGet({
      namespace,
      ids,
      includePayload: opts.includePayload ?? false,
      includeVector: opts.includeVector ?? false,
      includeInvalidated: opts.includeInvalidated ?? false,
      asOf: toTimestamp(opts.asOf),
    });
    return resp.records;
  }

  /** Stream records in ascending id order. Needs the `semantic.scan` op. */
  scan(namespace: string, opts: SemanticScanOptions = {}): AsyncIterable<SemanticRecord> {
    return this.stub.scan({
      namespace,
      startAfter: opts.startAfter ?? "",
      limit: opts.limit ?? 0,
      docId: opts.docId ?? "",
      includePayload: opts.includePayload ?? false,
      includeVector: opts.includeVector ?? false,
      includeInvalidated: opts.includeInvalidated ?? false,
      asOf: toTimestamp(opts.asOf),
    });
  }

  /**
   * One page of the records whose `derivedFrom` names `ref`, matched on block,
   * namespace and id. Needs the `semantic.search` op.
   */
  listDerived(
    namespace: string,
    ref: RefInput,
    opts: SemanticListDerivedOptions = {},
  ): Promise<SemanticListDerivedResponse> {
    return this.stub.listDerived({
      namespace,
      ref,
      limit: opts.limit ?? 0,
      pageToken: opts.pageToken ?? "",
      includeRecords: opts.includeRecords ?? false,
      includePayload: opts.includePayload ?? false,
      includeVector: opts.includeVector ?? false,
      includeInvalidated: opts.includeInvalidated ?? false,
      asOf: toTimestamp(opts.asOf),
    });
  }

  /** Soft-delete (default) or hard-delete a record; returns whether it existed. */
  async delete(namespace: string, id: string, opts: { hard?: boolean } = {}): Promise<boolean> {
    const resp = await this.stub.delete({ namespace, id, hard: opts.hard ?? false });
    return resp.existed;
  }

  /** Apply a bounded lifecycle action to all records matching a filter. */
  async expire(namespace: string, opts: SemanticExpireOptions): Promise<bigint> {
    const resp = await this.stub.expire({
      namespace,
      filter: opts.filter,
      action: opts.action,
      maxRows: opts.maxRows,
      docId: opts.docId ?? "",
    });
    return resp.affected;
  }
}

// ---------------------------------------------------------------------------
// Artifact

export interface ArtifactPutOptions {
  id?: string;
  contentType?: string;
  metadata?: Record<string, string>;
  /** What the artifact was made from (at most 16); a later put of the id replaces it. */
  derivedFrom?: RefInput[];
}

export interface ArtifactGetOptions {
  offset?: number | bigint;
  length?: number | bigint;
}

export interface ArtifactListOptions {
  /** Exact-match metadata filter. */
  filter?: Record<string, string>;
  /** Exclusive resume cursor on id (pass the last id from the previous page). */
  startAfter?: string;
  limit?: number;
}

class ArtifactClient {
  constructor(private readonly stub: Client<typeof Artifact>) {}

  /** Store a blob (client-streamed in 64 KiB chunks); returns its ref. */
  async put(
    namespace: string,
    data: Uint8Array,
    opts: ArtifactPutOptions = {},
  ): Promise<ArtifactRef> {
    async function* body(): AsyncGenerator<ArtifactPutRequest> {
      yield create(ArtifactPutRequestSchema, {
        body: {
          case: "init",
          value: {
            namespace,
            id: opts.id ?? "",
            contentType: opts.contentType ?? "",
            metadata: opts.metadata,
            derivedFrom: opts.derivedFrom ?? [],
          },
        },
      });
      for (let off = 0; off < data.length; off += CHUNK_SIZE) {
        yield create(ArtifactPutRequestSchema, {
          body: { case: "chunk", value: { data: data.subarray(off, off + CHUNK_SIZE) } },
        });
      }
    }
    const resp = await this.stub.put(body());
    return resp.ref!;
  }

  /** Fetch a blob (optionally a byte range), buffered into a single array. */
  async get(namespace: string, id: string, opts: ArtifactGetOptions = {}): Promise<Uint8Array> {
    const chunks: Uint8Array[] = [];
    let total = 0;
    for await (const msg of this.stub.get({
      namespace,
      id,
      offset: toU64(opts.offset) ?? 0n,
      length: toU64(opts.length) ?? 0n,
    })) {
      if (msg.body.case === "chunk") {
        chunks.push(msg.body.value.data);
        total += msg.body.value.data.length;
      }
    }
    const out = new Uint8Array(total);
    let o = 0;
    for (const c of chunks) {
      out.set(c, o);
      o += c.length;
    }
    return out;
  }

  stat(namespace: string, id: string): Promise<ArtifactStatResponse> {
    return this.stub.stat({ namespace, id });
  }

  async delete(namespace: string, id: string): Promise<boolean> {
    return (await this.stub.delete({ namespace, id })).existed;
  }

  /**
   * Enumerate a namespace's artifacts (metadata only, no bytes) in ascending id
   * order, optionally filtered by metadata and paged with `startAfter`/`limit`.
   */
  list(namespace: string, opts: ArtifactListOptions = {}): AsyncIterable<ArtifactMeta> {
    return this.stub.list({
      namespace,
      filter: opts.filter,
      startAfter: opts.startAfter ?? "",
      limit: opts.limit ?? 0,
    });
  }
}

// ---------------------------------------------------------------------------
// Lease

export interface LeaseAcquireOptions {
  /** Time until the lease auto-expires if not renewed. Required. */
  ttlSeconds: number;
  /** If held, wait up to this long for it to free. Omit to fail fast. */
  waitForSeconds?: number;
  metadata?: Record<string, string>;
}

class LeaseClient {
  constructor(private readonly stub: Client<typeof Lease>) {}

  async acquire(namespace: string, key: string, opts: LeaseAcquireOptions): Promise<LeaseHandle> {
    const ttl = toDuration(opts.ttlSeconds);
    if (ttl === undefined) {
      throw new Error("ttlSeconds is required");
    }
    const resp = await this.stub.acquire({
      namespace,
      key,
      ttl,
      waitFor: toDuration(opts.waitForSeconds),
      metadata: opts.metadata,
    });
    return resp.handle!;
  }

  async renew(
    holderId: string,
    namespace: string,
    key: string,
    opts: { ttlSeconds: number },
  ): Promise<LeaseHandle> {
    const ttl = toDuration(opts.ttlSeconds);
    if (ttl === undefined) {
      throw new Error("ttlSeconds is required");
    }
    return (await this.stub.renew({ holderId, namespace, key, ttl })).handle!;
  }

  async release(holderId: string, namespace: string, key: string): Promise<boolean> {
    return (await this.stub.release({ holderId, namespace, key })).existed;
  }

  inspect(namespace: string, key: string): Promise<LeaseInspectResponse> {
    return this.stub.inspect({ namespace, key });
  }

  /**
   * Every currently-held (unexpired) lease in the namespace, ordered by key —
   * for deadlock/orphan discovery and cleanup.
   */
  async list(namespace: string): Promise<LeaseHandle[]> {
    return (await this.stub.list({ namespace })).leases;
  }
}

// ---------------------------------------------------------------------------
// Graph

export interface GraphNeighborsOptions {
  edgeTypes?: string[];
  direction?: Direction;
  nodeLabels?: string[];
  limit?: number;
  asOf?: Date;
}

export interface GraphTraverseOptions {
  edgeTypes?: string[];
  direction?: Direction;
  depth?: number;
  maxNodes?: number;
  asOf?: Date;
}

class GraphClient {
  constructor(private readonly stub: Client<typeof Graph>) {}

  async upsertNodes(namespace: string, nodes: NodeInput[]): Promise<string[]> {
    return (await this.stub.upsertNodes({ namespace, nodes })).ids;
  }

  async upsertEdges(namespace: string, edges: EdgeInput[]): Promise<string[]> {
    return (await this.stub.upsertEdges({ namespace, edges })).ids;
  }

  getNode(namespace: string, id: string): Promise<GraphNode> {
    return this.stub.getNode({ namespace, id });
  }

  neighbors(
    namespace: string,
    nodeId: string,
    opts: GraphNeighborsOptions = {},
  ): Promise<NeighborsResponse> {
    return this.stub.neighbors({
      namespace,
      nodeId,
      edgeTypes: opts.edgeTypes,
      direction: opts.direction,
      nodeLabels: opts.nodeLabels,
      limit: opts.limit ?? 0,
      asOf: toTimestamp(opts.asOf),
    });
  }

  traverse(namespace: string, startId: string, opts: GraphTraverseOptions = {}): Promise<Subgraph> {
    return this.stub.traverse({
      namespace,
      startId,
      edgeTypes: opts.edgeTypes,
      direction: opts.direction,
      depth: opts.depth ?? 0,
      maxNodes: opts.maxNodes ?? 0,
      asOf: toTimestamp(opts.asOf),
    });
  }

  /**
   * One page of the nodes and edges whose `derivedFrom` names `ref`. `limit`
   * bounds both together, and all nodes come before any edge. `asOf` and
   * `includeInvalidated` apply to edges.
   */
  listDerived(
    namespace: string,
    ref: RefInput,
    opts: ListDerivedPageOptions = {},
  ): Promise<GraphListDerivedResponse> {
    return this.stub.listDerived({
      namespace,
      ref,
      limit: opts.limit ?? 0,
      pageToken: opts.pageToken ?? "",
      includeRecords: opts.includeRecords ?? false,
      includeInvalidated: opts.includeInvalidated ?? false,
      asOf: toTimestamp(opts.asOf),
    });
  }

  async deleteNode(
    namespace: string,
    id: string,
    opts: { cascade?: boolean } = {},
  ): Promise<boolean> {
    return (await this.stub.deleteNode({ namespace, id, cascade: opts.cascade ?? false })).existed;
  }

  async deleteEdge(namespace: string, id: string): Promise<boolean> {
    return (await this.stub.deleteEdge({ namespace, id })).existed;
  }
}

// ---------------------------------------------------------------------------
// Admin

class AdminClient {
  constructor(private readonly stub: Client<typeof Admin>) {}

  /**
   * List every configured namespace with its block, backend, driver, live item
   * count (when the driver reports one cheaply — see `hasCount`), and embedder
   * (semantic only), plus the server version/commit. Requires the
   * `admin.inspect` op.
   */
  listNamespaces(): Promise<ListNamespacesResponse> {
    return this.stub.listNamespaces({});
  }

  /**
   * Return what this client's token allows: tenant, agent, subject, expiry,
   * namespaces, ops and key prefixes, plus the token restrictions the server
   * enforces (`features`). Needs a valid token but no op.
   */
  whoAmI(): Promise<WhoAmIResponse> {
    return this.stub.whoAmI({});
  }
}

// ---------------------------------------------------------------------------
// Top-level client

export interface MindDOptions {
  /** Capability token sent on every call. */
  token: string;
  /** Use TLS (https/h2). Default false (plaintext h2c), matching a local sidecar. */
  tls?: boolean;
  /** Extra interceptors, applied after the capability interceptor. */
  interceptors?: Interceptor[];
}

function baseUrlFor(address: string, tls: boolean): string {
  if (/^https?:\/\//i.test(address)) {
    return address;
  }
  return `${tls ? "https" : "http"}://${address}`;
}

/**
 * Connection plus per-block clients sharing a single capability token.
 *
 * `address` is a `host:port` (or a full `http(s)://` URL). The transport speaks
 * standard gRPC over HTTP/2, so it interoperates with the same server the Go,
 * `mindctl`, and Python clients use.
 */
export class MindD {
  readonly transport: Transport;
  readonly kv: KVClient;
  readonly episodic: EpisodicClient;
  readonly semantic: SemanticClient;
  readonly artifact: ArtifactClient;
  readonly lease: LeaseClient;
  readonly graph: GraphClient;
  readonly admin: AdminClient;

  constructor(address: string, options: MindDOptions) {
    this.transport = createGrpcTransport({
      baseUrl: baseUrlFor(address, options.tls ?? false),
      interceptors: [capabilityInterceptor(options.token), ...(options.interceptors ?? [])],
    });
    this.kv = new KVClient(createClient(KV, this.transport));
    this.episodic = new EpisodicClient(createClient(Episodic, this.transport));
    this.semantic = new SemanticClient(createClient(Semantic, this.transport));
    this.artifact = new ArtifactClient(createClient(Artifact, this.transport));
    this.lease = new LeaseClient(createClient(Lease, this.transport));
    this.graph = new GraphClient(createClient(Graph, this.transport));
    this.admin = new AdminClient(createClient(Admin, this.transport));
  }
}
