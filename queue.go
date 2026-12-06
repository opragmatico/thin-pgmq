package pgmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// CreateQueue creates the queue: its table, its archive table and its row in
// pgmq's list of queues. Creating a queue that exists changes nothing.
func CreateQueue(ctx context.Context, db DB, queue string) error {
	return createQueue(ctx, db, "create queue", queue, "SELECT pgmq.create($1::text)")
}

// CreateUnloggedQueue creates the queue as CreateQueue does, on an unlogged
// table: faster to write, but emptied when Postgres recovers from a crash,
// and not replicated.
func CreateUnloggedQueue(ctx context.Context, db DB, queue string) error {
	return createQueue(ctx, db, "create unlogged queue", queue, "SELECT pgmq.create_unlogged($1::text)")
}

func createQueue(ctx context.Context, db DB, op, queue, sql string) error {
	if err := checkQueue(queue); err != nil {
		return wrap(op, queue, err)
	}
	_, err := db.Exec(ctx, sql, queue)
	return wrap(op, queue, err)
}

// DropQueue drops the queue, its archive and its messages. A queue that
// doesn't exist is ErrQueueNotFound.
func DropQueue(ctx context.Context, db DB, queue string) error {
	const op = "drop queue"
	if err := checkQueue(queue); err != nil {
		return wrap(op, queue, err)
	}
	var dropped bool
	if err := db.QueryRow(ctx, "SELECT pgmq.drop_queue($1::text)", queue).Scan(&dropped); err != nil {
		return wrap(op, queue, err)
	}
	if !dropped {
		return wrap(op, queue, ErrQueueNotFound)
	}
	return nil
}

// PurgeQueue deletes every message in the queue, visible or not, and returns
// how many there were. The queue's archive is left alone.
//
// pgmq empties the table with TRUNCATE, which waits for every transaction
// that has used the queue to end and then, until the purge's own transaction
// ends, blocks every send, read and acknowledgement on it. The count is
// taken just before, so a message sent in between is deleted without being
// counted.
func PurgeQueue(ctx context.Context, db DB, queue string) (int64, error) {
	const op = "purge queue"
	if err := checkQueue(queue); err != nil {
		return 0, wrap(op, queue, err)
	}
	var n int64
	if err := db.QueryRow(ctx, "SELECT pgmq.purge_queue($1::text)", queue).Scan(&n); err != nil {
		return 0, wrap(op, queue, err)
	}
	return n, nil
}

// ListQueues returns every queue in the database.
func ListQueues(ctx context.Context, db DB) ([]Queue, error) {
	const op = "list queues"
	// Each queue comes as one jsonb object, so the result keeps its shape
	// whatever columns the pgmq release reports (see messageColumns).
	rows, err := db.Query(ctx, "SELECT to_jsonb(q) FROM pgmq.list_queues() q")
	if err != nil {
		return nil, wrap(op, "", err)
	}
	queues, err := pgx.CollectRows(rows, scanQueue)
	if err != nil {
		return nil, wrap(op, "", err)
	}
	return queues, nil
}

// scanQueue scans a queue_record selected as one jsonb object.
func scanQueue(row pgx.CollectableRow) (Queue, error) {
	var raw []byte
	if err := row.Scan(&raw); err != nil {
		return Queue{}, err
	}
	var cols struct {
		Name          *string    `json:"queue_name"`
		CreatedAt     *time.Time `json:"created_at"`
		IsPartitioned bool       `json:"is_partitioned"`
		IsUnlogged    bool       `json:"is_unlogged"`
	}
	if err := json.Unmarshal(raw, &cols); err != nil {
		return Queue{}, fmt.Errorf("decode queue: %w", err)
	}
	if cols.Name == nil {
		return Queue{}, errors.New("decode queue: no queue_name")
	}
	q := Queue{Name: *cols.Name, IsPartitioned: cols.IsPartitioned, IsUnlogged: cols.IsUnlogged}
	if cols.CreatedAt != nil {
		q.CreatedAt = *cols.CreatedAt
	}
	return q, nil
}
