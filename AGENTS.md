# Agent instructions

Follow the workspace coding, Git, and verification rules.

## Required checks before handoff

Before committing, creating or updating a PR, or reporting work complete, run
checks appropriate to the final changes and inspect their exit status/output:

- Go source or test changes: run `make fmt`, `make test`, and `make lint`.
- Concurrency or lifecycle changes: also run `go test -race -count=1 -timeout=5m ./...`.
- Go API, dependency, example, build, or CI-workflow changes: run `make ci-check`
  from the affected repository. This compiles tests against the companion
  revisions declared by its workflows. A passing test against current sibling
  branches is not a substitute. For changes across repositories, run the check
  in every affected repository, or use the checker's `--all` mode.
- Integration behavior changes: run `make ci-test` with the required local
  services available, or run the relevant integration suites with their required
  environment settings. Compile-only checks do not establish runtime correctness.
- Dependency changes: run `go mod tidy`, review module/checksum changes, then
  rerun the relevant tests and CI compatibility check.
- Documentation-only changes: review the diff and run `git diff --check`;
  Go suites need not be repeated unless executable commands/configuration changed.

See the affected repository's `docs/local-ci.md` for checker prerequisites and limitations. From the
workspace root, use the affected repository's path for commands; the workspace
root itself is not a Go module.

Run checks after the final relevant edit. Do not repeat expensive suites for
prose-only edits after successful verification. Never describe a failure as fixed
based solely on testing a different revision or dependency combination. Record
which checks ran, any failed/skipped checks, and the exact revisions/logs when
investigating CI. If a required tool, service, disk budget, or network access is
unavailable, state what remains unverified. Do not commit or create a PR with an
unresolved required check failure unless the user explicitly authorizes that
exception; preserve the changes and report the blocker instead of claiming success.

## SQL identity conventions

Use generated signed 64-bit `id` primary keys for persistent framework and example
tables. Keep dialect DDL helpers private to this repository. Preserve public IDs
and former composite keys with unique constraints; omit generated IDs on insert
and retain them on upsert. Use numeric foreign keys for local records, translating
public IDs at API boundaries. Keep external authorization subjects and notification
recipients as strings. Parser-only SQL fixtures are exempt. Initial-schema changes
require an explicit development database reset; never automatically erase data.
