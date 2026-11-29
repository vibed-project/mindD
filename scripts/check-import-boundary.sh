#!/usr/bin/env bash
# Enforces the context plane's import boundary (docs/adr/0004-context-plane.md):
# plane packages are clients of the public API. Under internal/ they may import
# only each other and the shared packages listed below.
#
# The check is transitive: an allowed package that pulls in a forbidden one
# fails too. Test-only imports are not checked, so plane tests may start a
# sidecar in process.
set -euo pipefail

cd "$(dirname "$0")/.."

# Plane package trees.
plane=(
  cmd/mindd-ingest
  cmd/mindd-context
  internal/plane
  internal/ingest
  internal/recall
  internal/mcptools
)

# Shared packages under internal/ that the plane may also import.
shared=(
  internal/obs
  internal/config
  internal/version
  internal/lineage
  internal/predicate
)

patterns=()
for dir in "${plane[@]}"; do
  if [[ -d $dir ]] && [[ -n $(find "$dir" -name '*.go' -print -quit) ]]; then
    patterns+=("./$dir/...")
  fi
done

if ((${#patterns[@]} == 0)); then
  echo "import boundary: no plane packages yet"
  exit 0
fi

module=$(go list -m)

allowed() {
  local pkg=$1 dir
  for dir in "${plane[@]}" "${shared[@]}"; do
    [[ $pkg == "$module/$dir" || $pkg == "$module/$dir/"* ]] && return 0
  done
  return 1
}

failed=0
# One plane package at a time, so that a failure names the importer.
# The assignments are separate so that a go list error stops the script.
roots=$(go list "${patterns[@]}")
for root in $roots; do
  deps=$(go list -deps "$root")
  for dep in $deps; do
    if [[ $dep == "$module/internal/"* ]] && ! allowed "$dep"; then
      echo "import boundary: ${root#"$module/"} must not depend on ${dep#"$module/"}" >&2
      failed=1
    fi
  done
done

if ((failed)); then
  echo "import boundary: see docs/adr/0004-context-plane.md" >&2
  exit 1
fi
echo "import boundary: ok"
