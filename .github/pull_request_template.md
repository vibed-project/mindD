## Summary

<!-- What changes and why. Link the issue if there is one. -->

## Checklist

- [ ] Title is a conventional commit (`feat(scope): ...`, `fix: ...`)
- [ ] Website docs updated in `website/docs/` (or: not needed because ...)
- [ ] `CHANGELOG.md` updated under `[Unreleased]` (if user-visible)
- [ ] Ran what CI runs: `go vet ./...`, `make test`, `make lint`, `make boundary`
- [ ] Proto changes: `buf lint`, `buf format`, regenerated stubs committed
