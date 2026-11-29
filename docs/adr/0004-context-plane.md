# ADR-0004: Where the context layer lives

- Status: Accepted
- Date: 2026-11-28

## Context

mindD is a memory substrate that agents write into. It has no intake path for
enterprise data and no single call that returns context. `AGENTS.md` states the
boundary: mindD is not an agent framework, an inference cache, a context-window
compiler or a vector DB. The earlier paper audit also keeps extraction, entity
resolution and hybrid-recall orchestration on the agent side. A context layer
needs that work, so it has to live somewhere.

## Decision

Keep the sidecar's non-goals. Build the missing half as a **context plane**: two
optional binaries in this repository that are clients of the public API.

| | `mindd` (exists) | `mindd-ingest` (new) | `mindd-context` (new) |
|---|---|---|---|
| Role | Substrate: storage, lifecycle, auth, policy, telemetry | Intake and curation | Serving |
| Talks to storage | Yes, through drivers | Never; only through the mindd API | Never; only through the mindd API |
| Credentials | Verifies tokens | One ingest token, scoped to its target and state namespaces | None for user data: it forwards the caller's token. One narrow token for its own state namespaces |
| Calls models | Embedding only | OCR, captions, speech, extraction, summaries, each opt-in | Rerank, opt-in |
| Judgment | None | Chunking, mapping, entity resolution | Planning, fusion weights, budget packing |
| State | Backends | Only `kv`, `lease` and `episodic` namespaces in mindd | Only a `kv` and an `episodic` namespace in mindd |

## Invariants

1. A plane binary never imports a block, a driver, `internal/auth`,
   `internal/policy` or `internal/server`. CI enforces this.
2. A plane binary never holds a credential that widens what its caller may read.
   Recall forwards the caller's token; the sidecar alone decides visibility.
3. Recall returns structured, attributed items. It never returns a prompt.
   Prompt assembly stays with the agent or its orchestrator.
4. No model is bundled. Every model-backed step names an operator-supplied
   endpoint, is off by default, and falls back to a deterministic path when no
   endpoint is configured.
5. The sidecar gains primitives only: columns, filters, bounded operations and
   streams. A change that needs a relevance model or an LLM belongs in the plane.

## Alternatives considered

- **Grow the sidecar.** Rejected: it breaks the documented non-goals and puts
  model calls and long-running jobs on the request path of every agent.
- **A new sibling repository.** Possible later. Rejected for now because the
  plane and the sidecar will change together (protos, conformance, releases)
  during early development. Invariant 1 keeps a later split mechanical.

## Consequences

- The out-of-scope statement in `AGENTS.md` applies to the sidecar and points to
  the plane. The architecture page on the docs site does the same.
- CI gains an import-boundary check.
- The repository gains two optional binaries to build, release and operate.
- ADR-0001 to ADR-0003 survive only as citations in the code and docs. New
  records go in `docs/adr/`.
