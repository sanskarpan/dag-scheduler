# Contributing

## Dev Setup

**Prerequisites:** Go 1.26+, Bun 1.2+, Docker (optional for integration tests)

```bash
# Clone
git clone https://github.com/sanskarpan/dag-scheduler.git
cd dag-scheduler

# Run the server (in-memory store)
go run ./cmd/server --dag-dir=./dags

# Run the frontend dev server (separate terminal)
cd frontend && bun install && bun run dev

# Run all Go tests
go test ./... -race -count=1 -timeout 120s

# Run frontend type-check + build
cd frontend && bun run tsc --noEmit && bun run build

# Run E2E tests (requires running server + frontend)
cd frontend && bunx playwright test
```

## Project Layout

```
cmd/server/     — server entrypoint (flags, wiring)
cmd/worker/     — remote worker entrypoint
gateway/        — HTTP server, middleware, REST handlers
internal/
  dag/          — DAG definition parsing & registry
  scheduler/    — scheduling loop, catchup, pool management
  executor/     — local + remote task execution
  store/        — SQLite & in-memory MetadataStore
  state/        — task/run state machine
  events/       — in-process event bus
  queue/        — task dispatch queue
frontend/       — React 18 + Vite + Tailwind v4 UI
dags/           — sample DAG YAML files
deploy/k8s/     — Kubernetes manifests
docs/           — architecture docs, implementation plans
test/           — integration, chaos, perf, E2E tests
```

## Making Changes

- **Go:** Follow existing patterns; keep files focused. Use `go vet ./...` and `golangci-lint run` before pushing.
- **Frontend:** No emojis anywhere. Use Lucide React icons. Inline styles with CSS variables (`var(--color-*)`), no Tailwind color utility classes.
- **Tests:** Every new exported function should have at least one test. Integration tests live in `test/api/`, `test/integration/`, `test/unit/`. Gateway handler tests use `httptest.NewServer`.
- **Migrations:** Add new SQLite migrations by incrementing `schemaVersion` in `internal/store/sqlite.go` and appending to the `migrations` slice.

## Pull Request Process

1. Branch off `main`: `git checkout -b feat/my-feature`
2. Keep PRs focused — one feature or fix per PR
3. Ensure `go build ./...`, `go test ./... -race`, and `bun run build` all pass
4. Write a clear PR description explaining the *why*, not the *what*
5. Request review; address feedback inline

## Commit Style

```
type(scope): short summary

Types: feat, fix, refactor, docs, test, ci, chore
Examples:
  feat(scheduler): add exponential backoff for retries
  fix(gateway): use timing-safe API key comparison
  ci: remove continue-on-error from lint job
```

## Reporting Issues

Open a GitHub issue with:
- Go/Bun version (`go version`, `bun --version`)
- Steps to reproduce
- Expected vs actual behaviour
- Relevant log output
