package pgmq

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Send sends msg, which must be valid JSON, to the queue, and returns the
// message's id. The message is visible to reads once the transaction that
// sent it commits.
func Send(ctx context.Context, db DB, queue string, msg json.RawMessage) (int64, error) {
	return send(ctx, db, "send", queue, msg, 0)
}

// SendWithDelay sends msg as Send does, visible to reads only once delay has
// passed, rounded up to whole seconds.
func SendWithDelay(ctx context.Context, db DB, queue string, msg json.RawMessage, delay time.Duration) (int64, error) {
	return send(ctx, db, "send", queue, msg, delay)
}

func send(ctx context.Context, db DB, op, queue string, msg json.RawMessage, delay time.Duration) (int64, error) {
	if err := checkQueue(queue); err != nil {
		return 0, wrap(op, queue, err)
	}
	text, err := body(msg)
	if err != nil {
		return 0, wrap(op, queue, err)
	}
	secs, err := seconds("delay", delay, 0)
	if err != nil {
		return 0, wrap(op, queue, err)
	}
	var id int64
	err = db.QueryRow(ctx, "SELECT pgmq.send($1::text, $2::jsonb, $3::int)", queue, text, secs).Scan(&id)
	if err != nil {
		return 0, wrap(op, queue, err)
	}
	return id, nil
}

// SendBatch sends msgs, each valid JSON, to the queue in one statement, and
// returns their ids in the order the server inserted them. It sends all of
// them or none: a failure is an error, never a shorter list. An empty batch
// sends nothing and makes no query.
func SendBatch(ctx context.Context, db DB, queue string, msgs []json.RawMessage) ([]int64, error) {
	return sendBatch(ctx, db, queue, msgs, 0)
}

// SendBatchWithDelay sends msgs as SendBatch does, visible to reads only once
// delay has passed, rounded up to whole seconds.
func SendBatchWithDelay(ctx context.Context, db DB, queue string, msgs []json.RawMessage, delay time.Duration) ([]int64, error) {
	return sendBatch(ctx, db, queue, msgs, delay)
}

func sendBatch(ctx context.Context, db DB, queue string, msgs []json.RawMessage, delay time.Duration) ([]int64, error) {
	const op = "send batch"
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	texts, err := bodies(msgs)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	secs, err := seconds("delay", delay, 0)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	if len(texts) == 0 {
		return nil, nil
	}
	ids, err := queryIDs(ctx, db, "SELECT pgmq.send_batch($1::text, $2::jsonb[], $3::int)", queue, texts, secs)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	if len(ids) != len(texts) {
		return nil, wrap(op, queue, fmt.Errorf("sent %d messages, server returned %d ids", len(texts), len(ids)))
	}
	return ids, nil
}
