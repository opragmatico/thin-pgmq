package pgmq

import (
	"errors"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// ErrNoMessage means the server answered with no message: none is
	// visible in the queue (Read, Pop), or the message to update is not
	// there (SetVisibilityTimeout, SetVisibilityTimeoutRef). It is never the
	// answer to a query that failed.
	ErrNoMessage = errors.New("pgmq: no message")

	// ErrQueueNotFound means the queue doesn't exist. Errors that Postgres
	// raises for a missing queue table (SQLSTATE 42P01) match it, and so does
	// DropQueue's answer for a queue that isn't there.
	ErrQueueNotFound = errors.New("pgmq: queue not found")

	// ErrInvalidArgument means an argument was refused before anything was
	// sent to the server.
	ErrInvalidArgument = errors.New("pgmq: invalid argument")
)

// undefinedTable is the SQLSTATE Postgres raises for a relation that doesn't
// exist, as pgmq's functions do for a queue that doesn't.
const undefinedTable = "42P01"

// Error is the error of a call that failed. It names the operation and the
// queue, and wraps the cause: a *pgconn.PgError the server raised, a
// connection or context error, or one of the package's sentinels.
type Error struct {
	// Op is the operation, such as "read" or "send batch".
	Op string
	// Queue is the queue the operation was on, if any.
	Queue string
	// Err is the cause.
	Err error
}

// Error describes the failure as "pgmq: <op> "<queue>": <cause>".
func (e *Error) Error() string {
	cause := strings.TrimPrefix(e.Err.Error(), "pgmq: ")
	if e.Queue == "" {
		return "pgmq: " + e.Op + ": " + cause
	}
	return "pgmq: " + e.Op + " " + strconv.Quote(e.Queue) + ": " + cause
}

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

// Is reports whether the error matches ErrQueueNotFound because the server
// raised undefined_table (SQLSTATE 42P01), which is what pgmq raises for a
// queue that doesn't exist. errors.Is checks the causes e wraps by itself.
func (e *Error) Is(target error) bool {
	if target != ErrQueueNotFound { //nolint:errorlint // an Is method compares its target
		return false
	}
	var pgErr *pgconn.PgError
	return errors.As(e.Err, &pgErr) && pgErr.Code == undefinedTable
}

// wrap returns err as an *Error of op on queue, or nil if err is nil.
func wrap(op, queue string, err error) error {
	if err == nil {
		return nil
	}
	return &Error{Op: op, Queue: queue, Err: err}
}
