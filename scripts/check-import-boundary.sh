#!/usr/bin/env bash
# Enforces the context plane's import boundary (docs/adr/0004-context-plane.md):
# plane packages are clients of the public API. Under internal/ they may import
# only each other and the shared packages listed below.
#
# pkg/ is public: code outside this repository builds against it, so it may not
# depend on anything under internal/.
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
  internal/s3compat
)

# existing prints the go list pattern of each directory that has Go files.
existing() {
  local dir
  for dir; do
    if [[ -d $dir ]] && [[ -n $(find "$dir" -name '*.go' -print -quit) ]]; then
      echo "./$dir/..."
    fi
  done
}

module=$(go list -m)
failed=0

# check <predicate> <go list pattern>... reports every internal/ package that a
# matched package depends on and the predicate refuses. One root at a time, so
# that a failure names the importer.
check() {
  local predicate=$1 roots root deps dep
  shift
  # The assignments are separate from local so that a go list error stops the
  # script.
  roots=$(go list "$@")
  for root in $roots; do
    deps=$(go list -deps "$root")
    for dep in $deps; do
      if [[ $dep == "$module/internal/"* ]] && ! "$predicate" "$dep"; then
        echo "import boundary: ${root#"$module/"} must not depend on ${dep#"$module/"}" >&2
        failed=1
      fi
    done
  done
}

plane_allowed() {
  local dir
  for dir in "${plane[@]}" "${shared[@]}"; do
    [[ $1 == "$module/$dir" || $1 == "$module/$dir/"* ]] && return 0
  done
  return 1
}

public_allowed() { return 1; }

public_patterns=$(existing pkg)
if [[ -n $public_patterns ]]; then
  check public_allowed $public_patterns
fi

plane_patterns=$(existing "${plane[@]}")
if [[ -n $plane_patterns ]]; then
  check plane_allowed $plane_patterns
else
  echo "import boundary: no plane packages yet"
fi

if ((failed)); then
  echo "import boundary: see docs/adr/0004-context-plane.md" >&2
  exit 1
fi
echo "import boundary: ok"
