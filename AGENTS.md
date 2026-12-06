# pgmq-go

What the module holds, and how it differs from craigpastro/pgmq-go: [README.md](README.md). The rules below bind for this codebase; they follow [saas-go](https://github.com/saasformula/saas-go)'s, extend Effective Go and the Uber Go style guide, and win where they disagree.

## Scope

- A client for pgmq's SQL API and nothing more: no worker loop, retry policy, logging, metrics or pool construction. Every function runs its statements on the caller's `DB`, which may be a pool, a connection or a `pgx.Tx`.
- One package, `pgmq`, that depends on pgx alone. Tests use the standard library only.
- Every exported identifier has a comment; inline comments explain why, never what.

## What every function keeps

These are the reasons the module exists. A change that weakens one needs a test that shows why it is safe.

- Every error reaches the caller. Rows are read with `pgx.CollectRows` or a `QueryRow(...).Scan`, which check `rows.Err()`; never with a hand-written `rows.Next()` loop.
- A result has a fixed shape. Messages are read through `messageColumns`, never `SELECT *` scanned by position, so a column pgmq adds or drops changes nothing, and a prepared statement survives a pgmq upgrade.
- Arguments are checked before any statement is sent. A bad one is `ErrInvalidArgument` and leaves the caller's transaction usable.
- Every parameter carries a cast (`$1::text`, `$2::jsonb`), and JSON goes as a Go string, so the simple protocol (PgBouncer in transaction mode) works.
- Durations round up to pgmq's unit, never down to zero.
- A function that names a message by id alone says so in its comment, and has a `Ref` twin that also matches `enqueued_at`.

## Working in the repo

- Before pushing: `make lint vet test-unit`, and `make test` with `TEST_DATABASE_URL` set to a Postgres URL whose user can create databases. The tests install pgmq from `testdata/pgmq/pgmq.sql`, so the server needs no extension.
- `testdata/pgmq/pgmq.sql` is pgmq's SQL at the release the tests run against. Replace it whole, and name the release in `doc.go` and the README.
- A change callers have to follow (a signature, a dropped function) is released as a tag and named in its commit message.

## Go

- Sentinels for conditions callers branch on (`ErrNoMessage`, `ErrQueueNotFound`, `ErrInvalidArgument`). Every error leaves the package as an `*Error` naming the operation and the queue, through `wrap`.
- `ctx` is the first parameter of anything that does I/O. No package-level mutable state, no `init()`, nothing logs.
- Tests: `t.Fatalf` for preconditions, `t.Errorf` for assertions, table-driven from three cases on, the external test package for public behaviour. Database tests go through `eachSetup`, which runs them under both the extended and the simple protocol; a test that changes pgmq itself or needs other database settings takes `isolated`. Tests run with `-race`.
- gofmt + goimports with the module as the local prefix (`make fmt`).
