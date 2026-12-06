package pgmq

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB runs the package's queries: a *pgxpool.Pool, a *pgx.Conn or a pgx.Tx,
// and sqlc's generated DBTX has the same methods. Given a transaction, every
// call runs in it.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Message is a message read from a queue.
type Message struct {
	// MsgID is the message's id, unique within its queue's table. A queue
	// dropped and created again numbers its messages from 1 again; Ref
	// identifies a message across that.
	MsgID int64
	// ReadCount is how many times a read has returned the message, the read
	// that returned this Message included.
	ReadCount int64
	// EnqueuedAt is when the transaction that sent the message started.
	EnqueuedAt time.Time
	// LastReadAt is when the message was last read, or the zero time if it
	// never was, as for a message Pop takes, or if the pgmq release has no
	// last_read_at column.
	LastReadAt time.Time
	// VT is when the message becomes visible again: until then no read
	// returns it.
	VT time.Time
	// Message is the message's JSON body.
	Message json.RawMessage
	// Headers are the message's JSON headers, or nil if it has none or the
	// pgmq release has no headers column.
	Headers json.RawMessage
}

// Ref returns the reference that identifies m exactly.
func (m *Message) Ref() Ref {
	return Ref{MsgID: m.MsgID, EnqueuedAt: m.EnqueuedAt}
}

// Ref identifies one message exactly: by its id and by when it was enqueued.
// An id alone can name a different message once its queue was dropped and
// created again, since the new queue numbers its messages from 1 again; a Ref
// never does. Take it from a Message read from the queue (Message.Ref): the
// time has to be the one Postgres stored, to the microsecond.
type Ref struct {
	MsgID      int64
	EnqueuedAt time.Time
}

// Queue describes a queue, as ListQueues reports it.
type Queue struct {
	// Name is the queue's name as it was created.
	Name string
	// CreatedAt is when the queue was created.
	CreatedAt time.Time
	// IsPartitioned reports whether the queue was created partitioned, with
	// pg_partman.
	IsPartitioned bool
	// IsUnlogged reports whether the queue's table is unlogged.
	IsUnlogged bool
}
