# Contributing to Addax (`next` Branch)

Thanks for your interest in Addax. The `next` branch hosts the next-generation Go offline batch ingestion engine, maintained alongside the Java 6.x `master` branch.

## Getting Started

- Open issues are tracked at [github.com/wgzhao/Addax/issues](https://github.com/wgzhao/Addax/issues).
- Large architectural changes or new plugins should start with an issue or enhancement proposal before implementation.

## Pull Request Checklist

- **Target branch**: Branch from `next` and rebase onto the latest `next` before opening a PR.
- **Formatting & static checks**: Run `gofmt`, `go vet ./...`, and ensure `CGO_ENABLED=0 go build ./cmd/addax` succeeds cleanly.
- **Tests**: Add or update Go unit tests (`go test ./...`) for engine and plugin changes. For database/storage plugins, include local or `e2e/` verification output in the PR description.
- **Focused commits**: Keep each commit self-contained and compilable on its own.
- **Commit message format**: Enforced locally via `.githooks` / `.github/scripts/lint-commit-msg.sh`:
  - Subject format: `<type>(<scope>): <imperative English subject>` (e.g. `feat(plugin-mysql): support serverTimezone mapping`).
  - For `feat`, `fix`, `refactor`, and `perf`, include `why:`, `what:`, and `impact:` lines in the body.
- **Architecture rules**: Follow the constraints documented in [AGENTS.md](AGENTS.md) (static `CGO_ENABLED=0` builds, bounded columnar memory, UTC microsecond temporal semantics, default fail-fast).

## Conduct

Please follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## License

By contributing to Addax, you agree that your contributions will be licensed under the [Apache License Version 2.0](LICENSE).
