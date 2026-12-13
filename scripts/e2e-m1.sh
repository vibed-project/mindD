#!/usr/bin/env bash
# Runs the M1 exit criterion end to end: starts the compose stack with the
# context plane (Postgres, SeaweedFS, mindd, mindd-ingest, mindd-context),
# then test/e2e drops a PDF and a Markdown file into the bucket and, as an MCP
# host over HTTP, recalls passages with their source documents.
#
#   scripts/e2e-m1.sh           # start, test, tear down
#   KEEP=1 scripts/e2e-m1.sh    # leave the stack running afterwards
#
# Needs docker with the compose plugin, and Go (GO=... to use another).
set -euo pipefail
cd "$(dirname "$0")/.."

GO=${GO:-go}
dc() { docker compose --profile context "$@"; }

cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then
    echo "--- logs (failed with $status)" >&2
    dc logs --no-color --tail 80 mindd mindd-ingest mindd-context >&2 || true
  fi
  if [[ -z ${KEEP:-} ]]; then
    dc down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# Tokens come from the compose stack's dev keypair (public; dev only). Only
# the token line is kept, in case compose prints anything else.
mint() {
  docker compose run --rm -T token token issue --tenant dev --ttl 2h "$@" 2>/dev/null |
    grep -E '^v4\.public\.[A-Za-z0-9_-]+$' | tail -n 1
}

echo "--- building and minting tokens"
# Build every image first: a build inside `compose run` would mix its output
# into the minted token.
dc --profile tools build -q
MINDD_INGEST_TOKEN=$(mint --agent ingest \
  --ns 'artifact/raw,semantic/docs,kv/ingest-state,lease/ingest-locks,episodic/ingest-audit' \
  --ops 'artifact.*,semantic.*,kv.*,lease.*,episodic.append')
export MINDD_INGEST_TOKEN
# The host's token reads what recall reads; the narrow one only memory.
MINDD_E2E_TOKEN=$(mint --agent assistant --ns 'semantic/docs,semantic/memory,episodic/sessions' \
  --ops 'semantic.search,episodic.range')
MINDD_E2E_NARROW_TOKEN=$(mint --agent narrow --ns 'semantic/memory' --ops 'semantic.search')
export MINDD_E2E_TOKEN MINDD_E2E_NARROW_TOKEN
for v in MINDD_INGEST_TOKEN MINDD_E2E_TOKEN MINDD_E2E_NARROW_TOKEN; do
  [[ -n ${!v} ]] || { echo "could not mint $v" >&2; exit 1; }
done

echo "--- starting the stack"
dc up -d

echo "--- waiting for mindd-context"
for _ in $(seq 1 90); do
  if curl -fsS http://localhost:7781/healthz >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -fsS http://localhost:7781/healthz >/dev/null

echo "--- running the scenario"
"$GO" test -tags e2e -count=1 -v ./test/e2e/
