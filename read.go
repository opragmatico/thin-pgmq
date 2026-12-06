package pgmq

import (
	"context"
	"time"
)

// Read reads the queue's oldest visible message and hides it from other
// reads for vt, rounded up to whole seconds: once vt has passed it is visible
// again, unless it was deleted or archived. vt must be positive. An empty
// queue, or one whose messages are all hidden, is ErrNoMessage.
//
// In a transaction, the read (the new visibility timeout, the read count)
// commits or rolls back with it, and until then the message stays locked and
// other reads skip it. A worker reads outside the transaction its work runs
// in, so that the timeout and the count hold even when that work rolls back.
func Read(ctx context.Context, db DB, queue string, vt time.Duration) (*Message, error) {
	msgs, err := readBatch(ctx, db, "read", queue, vt, 1)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, ErrNoMessage
	}
	return msgs[0], nil
}

// ReadBatch reads up to qty of the queue's oldest visible messages, oldest
// first, and hides them for vt as Read does. An empty queue is an empty
// result.
func ReadBatch(ctx context.Context, db DB, queue string, vt time.Duration, qty int) ([]*Message, error) {
	return readBatch(ctx, db, "read batch", queue, vt, qty)
}

func readBatch(ctx context.Context, db DB, op, queue string, vt time.Duration, qty int) ([]*Message, error) {
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	secs, err := seconds("visibility timeout", vt, 1)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	n, err := checkQty(qty)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	msgs, err := queryMessages(ctx, db,
		"SELECT "+messageColumns+" FROM pgmq.read($1::text, $2::int, $3::int) r", queue, secs, n)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	return msgs, nil
}

// ReadWithPoll reads as ReadBatch does, but while the queue has no visible
// message it waits for one, checking every pollInterval, for up to maxPoll.
// maxPoll is rounded up to whole seconds and pollInterval to whole
// milliseconds; both must be positive. It holds a connection, and runs in the
// server, for as long as it waits; cancelling ctx stops it. A queue that
// stays empty is an empty result.
func ReadWithPoll(ctx context.Context, db DB, queue string, vt time.Duration, qty int, maxPoll, pollInterval time.Duration) ([]*Message, error) {
	const op = "read with poll"
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	secs, err := seconds("visibility timeout", vt, 1)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	n, err := checkQty(qty)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	poll, err := seconds("max poll", maxPoll, 1)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	interval, err := milliseconds("poll interval", pollInterval)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	msgs, err := queryMessages(ctx, db,
		"SELECT "+messageColumns+" FROM pgmq.read_with_poll($1::text, $2::int, $3::int, $4::int, $5::int) r",
		queue, secs, n, poll, interval)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	return msgs, nil
}

// Pop reads the queue's oldest visible message and deletes it in the same
// statement, so no other read can ever return it: at-most-once delivery. An
// empty queue is ErrNoMessage.
func Pop(ctx context.Context, db DB, queue string) (*Message, error) {
	const op = "pop"
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	msgs, err := queryMessages(ctx, db, "SELECT "+messageColumns+" FROM pgmq.pop($1::text) r", queue)
	return oneMessage(op, queue, msgs, err)
}
