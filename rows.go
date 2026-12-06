package pgmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// messageColumns selects a pgmq.message_record, aliased r, as a result whose
// shape doesn't depend on the pgmq release: the columns every release has,
// cast to fixed types, then every other column (headers, last_read_at and
// whatever a later release adds) as one jsonb object. pgx scans by position,
// so a column more or less would otherwise break the scan; and a prepared
// statement whose result changes shape fails with "cached plan must not
// change result type" once pgmq is upgraded under a running pool.
const messageColumns = `r.msg_id::bigint, r.read_ct::bigint, r.enqueued_at::timestamptz, ` +
	`r.vt::timestamptz, r.message::jsonb, ` +
	`to_jsonb(r) - '{msg_id,read_ct,enqueued_at,vt,message}'::text[]`

// scanMessage scans a row selected with messageColumns.
func scanMessage(row pgx.CollectableRow) (*Message, error) {
	var (
		m     Message
		extra []byte
	)
	if err := row.Scan(&m.MsgID, &m.ReadCount, &m.EnqueuedAt, &m.VT, &m.Message, &extra); err != nil {
		return nil, err
	}
	if err := m.setOptional(extra); err != nil {
		return nil, err
	}
	return &m, nil
}

// setOptional sets the fields of the columns some pgmq releases lack, from
// the jsonb object messageColumns selects them as. A column that is missing
// or NULL leaves its field at its zero value, and columns this package
// doesn't know are ignored.
func (m *Message) setOptional(extra []byte) error {
	if len(extra) == 0 {
		return nil
	}
	var cols struct {
		Headers    json.RawMessage `json:"headers"`
		LastReadAt *time.Time      `json:"last_read_at"`
	}
	if err := json.Unmarshal(extra, &cols); err != nil {
		return fmt.Errorf("decode optional message columns: %w", err)
	}
	if len(cols.Headers) > 0 && string(cols.Headers) != "null" {
		m.Headers = cols.Headers
	}
	if cols.LastReadAt != nil {
		m.LastReadAt = *cols.LastReadAt
	}
	return nil
}

// queryMessages runs sql, which selects messageColumns, and returns every
// message it answers with, or the error it failed with, wherever it failed.
func queryMessages(ctx context.Context, db DB, sql string, args ...any) ([]*Message, error) {
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	// CollectRows reads every row, closes the rows and returns rows.Err(),
	// which holds any error the server raised after Query returned.
	return pgx.CollectRows(rows, scanMessage)
}

// oneMessage returns the answer of op on queue, a query that answers with
// one message at most: its error wrapped, ErrNoMessage for no message, or
// the message.
func oneMessage(op, queue string, msgs []*Message, err error) (*Message, error) {
	switch {
	case err != nil:
		return nil, wrap(op, queue, err)
	case len(msgs) == 0:
		return nil, ErrNoMessage
	case len(msgs) > 1:
		return nil, wrap(op, queue, fmt.Errorf("expected one message, got %d", len(msgs)))
	}
	return msgs[0], nil
}

// queryIDs runs sql, which selects one bigint column, and returns its values
// or the error it failed with, wherever it failed.
func queryIDs(ctx context.Context, db DB, sql string, args ...any) ([]int64, error) {
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// queryBool runs sql, which answers with one boolean at most, and returns it;
// no row is false.
func queryBool(ctx context.Context, db DB, sql string, args ...any) (bool, error) {
	var b bool
	err := db.QueryRow(ctx, sql, args...).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return b, err
}

// queueTable returns the queue's table, pgmq.q_<name>, quoted for use in SQL.
// pgmq names it with Postgres's lower(), which only leaves a name alone under
// every collation if the name has no upper case letter and no letter beyond
// ASCII; the server works out any other name, so that this one and pgmq's
// always agree.
func queueTable(ctx context.Context, db DB, queue string) (string, error) {
	if isLowerASCII(queue) {
		return pgx.Identifier{"pgmq", "q_" + queue}.Sanitize(), nil
	}
	var name string
	if err := db.QueryRow(ctx, "SELECT pgmq.format_table_name($1::text, 'q'::text)", queue).Scan(&name); err != nil {
		return "", err
	}
	return pgx.Identifier{"pgmq", name}.Sanitize(), nil
}

// isLowerASCII reports whether s holds ASCII characters only and no upper
// case letter.
func isLowerASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 0x80 || ('A' <= c && c <= 'Z') {
			return false
		}
	}
	return true
}
