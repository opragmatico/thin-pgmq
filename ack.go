package pgmq

import (
	"context"
	"time"
)

// Delete deletes the queue's message msgID and reports whether there was one
// to delete. Given the transaction that recorded the message's work, the
// delete commits with that work or not at all; false then means another
// execution got there first, and its work is the one that counts.
//
// An id names a message only while its queue lives: if the queue may have
// been dropped and created again since the message was read, use DeleteRef.
func Delete(ctx context.Context, db DB, queue string, msgID int64) (bool, error) {
	const op = "delete"
	if err := checkQueue(queue); err != nil {
		return false, wrap(op, queue, err)
	}
	ok, err := queryBool(ctx, db, "SELECT pgmq.delete($1::text, $2::bigint)", queue, msgID)
	return ok, wrap(op, queue, err)
}

// DeleteBatch deletes the queue's messages msgIDs and returns the ids of
// those it deleted. No ids makes no query.
func DeleteBatch(ctx context.Context, db DB, queue string, msgIDs []int64) ([]int64, error) {
	return idsBatch(ctx, db, "delete batch", queue, "SELECT pgmq.delete($1::text, $2::bigint[])", msgIDs)
}

// Archive moves the queue's message msgID to the queue's archive table,
// pgmq.a_<queue>, and reports whether there was one to move. Like Delete, it
// names the message by its id alone: see ArchiveRef.
func Archive(ctx context.Context, db DB, queue string, msgID int64) (bool, error) {
	const op = "archive"
	if err := checkQueue(queue); err != nil {
		return false, wrap(op, queue, err)
	}
	ok, err := queryBool(ctx, db, "SELECT pgmq.archive($1::text, $2::bigint)", queue, msgID)
	return ok, wrap(op, queue, err)
}

// ArchiveBatch moves the queue's messages msgIDs to its archive and returns
// the ids of those it moved. No ids makes no query.
func ArchiveBatch(ctx context.Context, db DB, queue string, msgIDs []int64) ([]int64, error) {
	return idsBatch(ctx, db, "archive batch", queue, "SELECT pgmq.archive($1::text, $2::bigint[])", msgIDs)
}

func idsBatch(ctx context.Context, db DB, op, queue, sql string, msgIDs []int64) ([]int64, error) {
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	if len(msgIDs) == 0 {
		return nil, nil
	}
	ids, err := queryIDs(ctx, db, sql, queue, msgIDs)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	return ids, nil
}

// SetVisibilityTimeout hides the queue's message msgID from reads for vt from
// now, rounded up to whole seconds, and returns the message as updated. A vt
// of 0 makes it visible at once. A message that isn't there is ErrNoMessage.
// Like Delete, it names the message by its id alone: see
// SetVisibilityTimeoutRef.
func SetVisibilityTimeout(ctx context.Context, db DB, queue string, msgID int64, vt time.Duration) (*Message, error) {
	const op = "set visibility timeout"
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	secs, err := seconds("visibility timeout", vt, 0)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	msgs, err := queryMessages(ctx, db,
		"SELECT "+messageColumns+" FROM pgmq.set_vt($1::text, $2::bigint, $3::int) r", queue, msgID, secs)
	return oneMessage(op, queue, msgs, err)
}

// refTarget is the start of a statement that acts on the message a Ref names
// ($2 msg_id, $3 enqueued_at) in the queue table table. It locks the
// message, if it is there, before pgmq's function acts on it by id in the
// same statement: the lock keeps any other transaction from deleting the
// message in between, and the table can't be dropped while the statement
// runs, so the id still names the message the Ref named.
func refTarget(table string) string {
	return "WITH target AS MATERIALIZED (SELECT msg_id FROM " + table +
		" WHERE msg_id = $2::bigint AND enqueued_at = $3::timestamptz FOR UPDATE) "
}

// DeleteRef deletes the message ref names, if it is still in the queue, and
// reports whether it was. Unlike Delete, it never deletes another message
// with the same id, as in a queue dropped and created again since ref's
// message was read.
func DeleteRef(ctx context.Context, db DB, queue string, ref Ref) (bool, error) {
	return refBool(ctx, db, "delete", queue, ref, "pgmq.delete")
}

// ArchiveRef moves the message ref names to the queue's archive, if it is
// still in the queue, and reports whether it was. Unlike Archive, it never
// moves another message with the same id.
func ArchiveRef(ctx context.Context, db DB, queue string, ref Ref) (bool, error) {
	return refBool(ctx, db, "archive", queue, ref, "pgmq.archive")
}

// refBool runs fn, pgmq.delete or pgmq.archive, on the message ref names.
func refBool(ctx context.Context, db DB, op, queue string, ref Ref, fn string) (bool, error) {
	if err := checkQueue(queue); err != nil {
		return false, wrap(op, queue, err)
	}
	if err := checkRef(ref); err != nil {
		return false, wrap(op, queue, err)
	}
	table, err := queueTable(ctx, db, queue)
	if err != nil {
		return false, wrap(op, queue, err)
	}
	sql := refTarget(table) + "SELECT " + fn + "($1::text, target.msg_id) FROM target"
	ok, err := queryBool(ctx, db, sql, queue, ref.MsgID, ref.EnqueuedAt)
	return ok, wrap(op, queue, err)
}

// SetVisibilityTimeoutRef sets the visibility timeout of the message ref
// names as SetVisibilityTimeout does, if it is still in the queue; a message
// that isn't there is ErrNoMessage. Unlike SetVisibilityTimeout, it never
// changes another message with the same id.
func SetVisibilityTimeoutRef(ctx context.Context, db DB, queue string, ref Ref, vt time.Duration) (*Message, error) {
	const op = "set visibility timeout"
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	if err := checkRef(ref); err != nil {
		return nil, wrap(op, queue, err)
	}
	secs, err := seconds("visibility timeout", vt, 0)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	table, err := queueTable(ctx, db, queue)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	sql := refTarget(table) + "SELECT " + messageColumns +
		" FROM target, LATERAL pgmq.set_vt($1::text, target.msg_id, $4::int) r"
	msgs, err := queryMessages(ctx, db, sql, queue, ref.MsgID, ref.EnqueuedAt, secs)
	return oneMessage(op, queue, msgs, err)
}
