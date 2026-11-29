# Releasing the SDKs

The two client SDKs publish independently via tag-triggered GitHub Actions.
Server releases do **not** publish the SDKs — the tag prefixes are distinct.

| SDK | Package | Registry | Workflow | Tag |
|-----|---------|----------|----------|-----|
| Python | `mindd` | [PyPI](https://pypi.org/project/mindd/) | `.github/workflows/release-python-sdk.yml` | `python-sdk-vX.Y.Z` |
| TypeScript | `@mindd/client` | [npm](https://www.npmjs.com/package/@mindd/client) | `.github/workflows/release-typescript-sdk.yml` | `typescript-sdk-vX.Y.Z` |

## One-time setup (registry side)

You must do this once before the first release; the workflows can't self-configure it.

### PyPI (Trusted Publishing — no stored token)

The Python workflow authenticates with OIDC, so there's **no API token to store**.
On PyPI, add a *pending* Trusted Publisher (Account → Publishing) matching:

- **PyPI project name:** `mindd`
- **Owner:** `vibed-project` · **Repository:** `mindD`
- **Workflow name:** `release-python-sdk.yml`
- **Environment:** `pypi`

Repeat on [TestPyPI](https://test.pypi.org/) with environment `testpypi` if you
want to rehearse (see below).

Then create the GitHub Environments `pypi` and `testpypi` (Settings →
Environments) **before the first release**. A workflow that names an
environment that doesn't exist creates it with no protection, so configure:

- **Required reviewers:** the maintainers who may release.
- **Deployment branches and tags:** selected tags only, pattern
  `python-sdk-v*`.

### npm (Trusted Publishing — no stored token)

The TypeScript workflow authenticates with OIDC as well, so there's **no npm
token to store**. npm can only attach a Trusted Publisher to a package that
already exists, so the very first version is published by hand once:

1. Ensure the `@mindd` scope/org exists on npm and your account can publish to
   it (with 2FA).
2. **First release only:** check out the tag and publish from your machine:
   ```bash
   git checkout typescript-sdk-v0.1.0
   cd sdk/typescript && npm ci && npm run build && npm test
   npm publish --access public
   ```
3. On npmjs.com → `@mindd/client` → Settings → **Trusted Publisher**, add
   GitHub Actions with:
   - **Organization or user:** `vibed-project` · **Repository:** `mindD`
   - **Workflow filename:** `release-typescript-sdk.yml`
   - **Environment:** `npm`
4. In the same settings, set **Publishing access** to require 2FA and
   disallow tokens, so only the workflow (or a 2FA human) can publish.
5. Create the GitHub Environment `npm` with required reviewers and a
   `typescript-sdk-v*` tag rule, as for PyPI above.

Every later release goes through the workflow. Trusted publishing attaches
build provenance automatically.

## Cutting a release

1. **Bump the version** in the package manifest and commit on `main`:
   - Python: `sdk/python/pyproject.toml` → `[project].version`
   - TypeScript: `sdk/typescript/package.json` → `version`
   (SemVer, independent per SDK.)
2. **Tag and push** the matching prefix:
   ```bash
   git tag python-sdk-v0.1.0      # or typescript-sdk-v0.1.0
   git push origin python-sdk-v0.1.0
   ```
3. The workflow checks that the tag matches the manifest version, runs the
   SDK tests, builds, and waits for an environment reviewer before it
   publishes. It also uploads the built artifact (sdist+wheel / tarball) to
   the run for inspection.

## Rehearsing without publishing

Both workflows support `workflow_dispatch` from the Actions tab:

- **Python** → choose `testpypi` to publish to TestPyPI (requires the TestPyPI
  Trusted Publisher above), or `pypi` for a real release.
- **TypeScript** → leave `dry_run=true` (default) to build, test, and pack
  **without** publishing; set it to `false` to publish.

## Notes

- The published Python wheel/sdist and the npm tarball are built from `main` at
  the tagged commit, so make sure the SDK sources (including regenerated proto
  stubs, `make proto-python` / `make proto-ts`) are committed before tagging.
- `twine check` (Python) and `npm pack` + `npm test` (TypeScript) run in CI
  before publish, so a malformed package fails the job rather than the registry.
