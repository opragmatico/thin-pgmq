// Package pgmq is a Go client for pgmq (https://github.com/pgmq/pgmq), the
// message queue made of Postgres tables and functions.
//
// Every function takes a DB: a *pgxpool.Pool, a *pgx.Conn or a pgx.Tx. Given
// a transaction, a queue operation commits or rolls back with the caller's
// own writes, so a message can be sent with the row that caused it, or
// deleted with the work it led to.
//
// The API follows a thin wrapper approach as github.com/craigpastro/pgmq-go.
// It differs where that client loses errors, fails on what pgmq returns or
// acts on the wrong message, and where a mistake would otherwise go
// unnoticed:
//
//   - Every error Postgres raises comes back as an error. A query that fails
//     while it runs (a queue that doesn't exist, a statement timeout, an
//     expired context, a lost connection) is never answered as "no message",
//     an empty batch or "nothing sent". Read, Pop and SetVisibilityTimeout
//     return ErrNoMessage only when the server answered with no row.
//   - Messages come back in a result of fixed shape: the columns every pgmq
//     release has, in native types, and the optional ones (headers,
//     last_read_at and whatever a later release adds) together as one jsonb
//     value. A pgmq release with more or fewer columns, or an upgrade of pgmq
//     while a pool holds prepared statements, changes nothing for the caller.
//   - A message never read has a NULL last_read_at, which reads as the zero
//     time instead of failing the scan.
//   - Visibility timeouts and delays are time.Duration values, rounded up to
//     whole seconds, pgmq's unit, so a lease is never shorter and a delay
//     never earlier than asked. A read without a visibility timeout is an
//     error, not a default.
//   - DeleteRef, ArchiveRef and SetVisibilityTimeoutRef act on a message only
//     if it is the one that was read: the same id and the same enqueued_at. A
//     queue dropped and created again numbers its messages from 1 again, so
//     acting by id alone could reach a message of the new queue.
//   - Arguments are checked before anything is sent: invalid JSON, a queue
//     name pgmq refuses or a timeout out of range never reaches the server,
//     so it never aborts the caller's transaction either.
//
// Queries cast their parameters, so they run over the simple protocol
// (pgx.QueryExecModeSimpleProtocol), as PgBouncer in transaction mode
// requires, as well as with prepared statements.
//
// Errors from the server come wrapped in an *Error, which names the
// operation and the queue; errors.Is(err, ErrQueueNotFound) tells a queue
// that doesn't exist from other failures, and errors.As reaches the
// *pgconn.PgError underneath.
//
// pgmq can be installed as the extension or from its SQL script; the tests
// run against pgmq 1.13.1. The package depends on pgx alone.
package pgmq
