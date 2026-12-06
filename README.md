# thin-pgmq

A Go client for [pgmq](https://github.com/pgmq/pgmq), the message queue made of Postgres tables and functions. It is written for workers that must never mistake a failure for an empty queue, or acknowledge a message other than the one they handled. The API follows a thin wrapper approach as [craigpastro/pgmq-go](https://github.com/craigpastro/pgmq-go), and the module depends on [pgx](https://github.com/jackc/pgx) alone.

```go
import "github.com/opragmatico/thin-pgmq" // package pgmq
```

```bash
go get github.com/opragmatico/thin-pgmq
```

## Why a new package?

Both clients ran the same calls against Postgres 17 with pgmq 1.13.1 and pgx v5.13.0. craigpastro/pgmq-go was at 4f450ae, the head of its main branch in December 2026.

| Scenario | craigpastro/pgmq-go | this module |
|---|---|---|
| `Read` from a queue that doesn't exist | `ErrNoRows`, the same answer as an empty queue | `ErrQueueNotFound` |
| `ReadBatch` from a queue that doesn't exist | no messages, no error | `ErrQueueNotFound` |
| `SendBatch` of 2 messages to a queue that doesn't exist | no ids, no error | `ErrQueueNotFound` |
| `DeleteBatch` on a queue that doesn't exist | no ids, no error | `ErrQueueNotFound` |
| `ReadBatch` cancelled by `statement_timeout` | no messages, no error, though the queue holds one | error, SQLSTATE 57014 |
| `Read` whose context deadline passes | `ErrNoRows` | error wrapping `context.DeadlineExceeded` |
| `Pop` a message no read has returned | scan error (`cannot scan NULL into *time.Time`) after the message was deleted, so the message is lost | the message |
| `SetVisibilityTimeout` on a message no read has returned | scan error, although the timeout was set | the message |
| Delete a message read before its queue was dropped and created again | `Delete` deletes the new queue's message, which has the same id | `DeleteRef` reports false and leaves the new message alone |
| `Read` after a pgmq upgrade that adds a column to messages | `ErrNoRows`, then a scan error on every read, each one after the read has hidden a message | messages, as before |
| `Read` with a visibility timeout of 0 | the message is hidden for 30 s | `ErrInvalidArgument` |

Wherever craigpastro/pgmq-go reports no error or `ErrNoRows` above, pgx had returned an error: SQLSTATE 42P01 for the missing queue, 57014 for the timeout, `context.DeadlineExceeded`, or 0A000 (`cached plan must not change result type`) after the upgrade. The client never checked for it. The upgrade is simulated: the program adds a column to pgmq's message record and to `pgmq.read`, as `ALTER EXTENSION pgmq UPDATE` would. pgmq has added message columns before (`headers`, then `last_read_at`).

The causes:

- Functions that read rows loop over `rows.Next()` and never check `rows.Err()`. With pgx, an error the server raises while a statement runs is held in `rows.Err()`, so the loop ends as though the result were empty.
- Messages are read with `SELECT *` and scanned by counting the columns. On current pgmq, a message keeps a NULL `last_read_at` until a read returns it, and NULL can't be scanned into a `time.Time`. A release that adds a column breaks the scan. In both cases the server has already acted (deleted the message, hidden it, changed its timeout) by the time the scan fails.
- Messages are acknowledged by id alone, and a queue that is created again numbers its messages from 1 again.
- A test helper is compiled into the package. That makes every importer build testcontainers, Docker's client and OpenTelemetry. A program that imports craigpastro/pgmq-go gets 59 requires in its `go.mod` and builds 155 non-standard packages. With this module, the counts are 7 and 31.

[internal/cmd/compare](internal/cmd/compare) is the program that produced the table. It is a module of its own, so craigpastro/pgmq-go stays out of this one. Run it from that directory with `TEST_DATABASE_URL` set, as for the [tests](#tests).

## What it guarantees

- Every error Postgres or pgx raises comes back as an error. `ErrNoMessage` means only that the server answered with no row.
- Messages come back in a result of fixed shape. The columns every pgmq release has come in native types, and the optional ones (`headers`, `last_read_at`, anything a later release adds) come together as one jsonb value. Releases with more or fewer columns read the same, and so does an upgrade while a pool holds prepared statements.
- `DeleteRef`, `ArchiveRef` and `SetVisibilityTimeoutRef` act only on the message that was read: the same id and the same `enqueued_at`.
- Visibility timeouts and delays are `time.Duration` values. They are rounded up to whole seconds, pgmq's unit, and never down to zero. Where a positive value is needed, 0 is an error, not a default.
- Arguments are checked before anything is sent, so a bad one never aborts the caller's transaction.
- Every function takes a pool, a connection or a transaction. It works over the simple protocol (PgBouncer in transaction mode) as well as with prepared statements.

## Use

```go
pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
if err != nil {
	return err
}
if err := pgmq.CreateQueue(ctx, pool, "jobs"); err != nil {
	return err
}
if _, err := pgmq.Send(ctx, pool, "jobs", json.RawMessage(`{"invoice": 42}`)); err != nil {
	return err
}
```

A worker reads a message, then does the work and deletes the message in one transaction:

```go
m, err := pgmq.Read(ctx, pool, "jobs", time.Minute)
if errors.Is(err, pgmq.ErrNoMessage) {
	return nil // nothing visible: poll again later
}
if err != nil {
	return err // the queue is missing, the database is unreachable, the context ended...
}
return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
	if err := handle(ctx, tx, m); err != nil {
		return err
	}
	ok, err := pgmq.DeleteRef(ctx, tx, "jobs", m.Ref())
	if err != nil {
		return err
	}
	if !ok {
		// Another worker read the message after its visibility timeout
		// passed, and deleted it first: roll this work back.
		return errHandledElsewhere
	}
	return nil
})
```

The read stays outside the transaction. Inside it, a rollback would also undo the read: the message would be visible again at once, and its read count would never grow. `DeleteRef` locks the message until the transaction ends. If two workers hold the same message, only one of them can commit its work; the other waits, gets false and rolls back. A `Send` in the same transaction sends the next message only if the work commits.

## API

| Function | pgmq function | Notes |
|---|---|---|
| `CreateQueue`, `CreateUnloggedQueue` | `create`, `create_unlogged` | |
| `DropQueue` | `drop_queue` | A missing queue is `ErrQueueNotFound`. |
| `ListQueues` | `list_queues` | |
| `PurgeQueue` | `purge_queue` | Deletes every message and returns how many; the archive stays. |
| `Metrics` | `metrics` | Lengths, message ages and totals for one queue. |
| `MetricsAll` | `metrics` for each queue | Leaves out a queue dropped while it runs, where `metrics_all` fails as a whole. |
| `Send`, `SendWithDelay` | `send` | Returns the message id. |
| `SendBatch`, `SendBatchWithDelay` | `send_batch` | Sends all or none. An empty batch makes no query. |
| `Read`, `ReadBatch` | `read` | `vt` must be positive. |
| `ReadWithPoll` | `read_with_poll` | Waits in the server, up to `maxPoll`, for a message. |
| `Pop` | `pop` | Reads and deletes: at most once. |
| `DeleteRef`, `ArchiveRef`, `SetVisibilityTimeoutRef` | `delete`, `archive`, `set_vt` | Acts only on the message that was read (id and `enqueued_at`). |
| `Delete`, `DeleteBatch`, `Archive`, `ArchiveBatch`, `SetVisibilityTimeout` | `delete`, `archive`, `set_vt` | Acts by id alone. |

## Errors

| Error | Meaning |
|---|---|
| `ErrNoMessage` | `Read`, `Pop`, `SetVisibilityTimeout` or `SetVisibilityTimeoutRef` found no message: the server answered with no row. |
| `ErrQueueNotFound` | The queue doesn't exist (SQLSTATE 42P01). Any function can return it. |
| `ErrInvalidArgument` | An argument was refused before anything was sent. |

Every error is an `*Error` that names the operation and the queue. `errors.As` reaches pgx's `*pgconn.PgError`, which carries the SQLSTATE.

### A context that ends during a call

By default, when a context ends during a query, pgx closes the connection without cancelling the statement. The statement goes on running in the server and, outside a transaction, can still commit: a `Send` may have sent, a `Delete` may have deleted, a `Read` may have hidden a message. So after a context error, the outcome of a call outside a transaction is unknown. Inside a transaction nothing commits. This is pgx's behaviour, and craigpastro/pgmq-go has it too.

Make handlers tolerate a second delivery; `DeleteRef` reporting false is the normal sign of one. To have pgx also cancel the statement in the server, set `pgconn.Config.BuildContextWatcherHandler` to return a `pgconn.CancelRequestContextWatcherHandler`.

## Migrating from craigpastro/pgmq-go

| craigpastro/pgmq-go | this module |
|---|---|
| `vt int64` in seconds; 0 means 30 s | `vt time.Duration`, rounded up to seconds; must be positive. For `SetVisibilityTimeout`, 0 makes the message visible now. |
| `delay int` in seconds | `delay time.Duration` |
| `numMsgs int64` | `qty int` |
| `ErrNoRows` | `ErrNoMessage`, plus errors in the cases where `ErrNoRows` hid one |
| `Delete(ctx, db, queue, m.MsgID)` | `DeleteRef(ctx, db, queue, m.Ref())`; `Delete` is still there |
| `SendWithDelayTimestamp`, `SendBatchWithDelayTimestamp` | `SendWithDelay(ctx, db, queue, msg, time.Until(t))` |
| `NewPgxPool`, `CreatePGMQExtension` | `pgxpool.New`; `CREATE EXTENSION pgmq` |

`Message` has the same fields. New in this module: `ReadWithPoll`, `ListQueues`, `PurgeQueue`, `Metrics`, `MetricsAll`, the `Ref` functions, `ErrQueueNotFound` and `ErrInvalidArgument`.

## Tests

```bash
make test-unit
```

The database tests need the URL of a Postgres server whose user can create databases. Each run creates throwaway databases and installs pgmq in them from [testdata/pgmq/pgmq.sql](testdata/pgmq) (pgmq 1.13.1, under the PostgreSQL License), so the server needs no pgmq extension:

```bash
TEST_DATABASE_URL=postgres://postgres@localhost:5432/postgres?sslmode=disable make test
```

Every database test runs twice: once with prepared statements and once over the simple protocol. CI runs the tests on Postgres 16, 17 and 18. Before pushing, run `make lint vet test-unit`; [AGENTS.md](AGENTS.md) has the rest of the rules.

## License

MIT, in [LICENSE](LICENSE). The pgmq SQL in [testdata/pgmq](testdata/pgmq) is pgmq's own, under the PostgreSQL License.
