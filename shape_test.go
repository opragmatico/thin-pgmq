package pgmq_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	pgmq "github.com/opragmatico/thin-pgmq"
)

// laterRelease stands for a pgmq release that adds a column to the messages
// it returns, applied in place, as ALTER EXTENSION pgmq UPDATE would.
const laterRelease = `
ALTER TYPE pgmq.message_record ADD ATTRIBUTE priority integer;
CREATE OR REPLACE FUNCTION pgmq.read(queue_name text, vt integer, qty integer, conditional jsonb DEFAULT '{}')
RETURNS SETOF pgmq.message_record AS $$
DECLARE
    qtable text := pgmq.format_table_name(queue_name, 'q');
BEGIN
    RETURN QUERY EXECUTE format(
        $q$
        WITH cte AS (
            SELECT msg_id FROM pgmq.%I
            WHERE vt <= clock_timestamp()
            ORDER BY msg_id LIMIT $1 FOR UPDATE SKIP LOCKED
        )
        UPDATE pgmq.%I m
        SET last_read_at = clock_timestamp(),
            vt = clock_timestamp() + make_interval(secs => $2),
            read_ct = read_ct + 1
        FROM cte WHERE m.msg_id = cte.msg_id
        RETURNING m.msg_id, m.read_ct, m.enqueued_at, m.last_read_at, m.vt, m.message, m.headers, 7
        $q$, qtable, qtable) USING qty, vt;
END;
$$ LANGUAGE plpgsql;
`

// earlierRelease stands for a pgmq release from before headers and
// last_read_at: its messages have five columns.
const earlierRelease = `
DROP FUNCTION pgmq.read(text, integer, integer, jsonb);
CREATE FUNCTION pgmq.read(queue_name text, vt_seconds integer, qty integer)
RETURNS TABLE (msg_id bigint, read_ct integer, enqueued_at timestamptz, vt timestamptz, message jsonb) AS $$
DECLARE
    qtable text := pgmq.format_table_name(queue_name, 'q');
BEGIN
    RETURN QUERY EXECUTE format(
        $q$
        WITH cte AS (
            SELECT msg_id FROM pgmq.%I
            WHERE vt <= clock_timestamp()
            ORDER BY msg_id LIMIT $1 FOR UPDATE SKIP LOCKED
        )
        UPDATE pgmq.%I m
        SET vt = clock_timestamp() + make_interval(secs => $2), read_ct = read_ct + 1
        FROM cte WHERE m.msg_id = cte.msg_id
        RETURNING m.msg_id, m.read_ct, m.enqueued_at, m.vt, m.message
        $q$, qtable, qtable) USING qty, vt_seconds;
END;
$$ LANGUAGE plpgsql;
`

// TestResultShapes: messages read the same from a pgmq release with more
// columns or fewer, including after pgmq changes under a connection that has
// prepared its statements.
func TestResultShapes(t *testing.T) {
	// One connection, with pgx's statement cache: every call reuses the
	// statements prepared before pgmq changed.
	pool := isolated(t, "", pgx.QueryExecModeCacheStatement, 1)
	ctx := context.Background()
	q := "shapes"
	createQueue(t, pool, q)
	send(t, pool, q, `{"n": 1}`)
	if _, err := pgmq.Read(ctx, pool, q, time.Minute); err != nil {
		t.Fatalf("read: %v", err)
	}
	// A client that scans SELECT * by position, prepared the same way.
	selectAll := func() error {
		rows, err := pool.Query(ctx, "SELECT * FROM pgmq.read($1, $2, $3)", q, 60, 1)
		if err != nil {
			return err
		}
		_, err = pgx.CollectRows(rows, pgx.RowToMap)
		return err
	}
	if err := selectAll(); err != nil {
		t.Fatalf("SELECT * before the upgrade: %v", err)
	}

	if _, err := pool.Exec(ctx, laterRelease); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	send(t, pool, q, `{"n": 2}`)
	m, err := pgmq.Read(ctx, pool, q, time.Minute)
	if err != nil {
		t.Fatalf("read after a release that adds a column: %v", err)
	}
	if !sameJSON(t, m.Message, []byte(`{"n": 2}`)) || m.LastReadAt.IsZero() {
		t.Errorf("read after the upgrade = %+v", m)
	}
	if err := selectAll(); pgCode(err) != "0A000" {
		t.Errorf("SELECT * after the upgrade: err = %v, want cached plan must not change result type (0A000)", err)
	}

	if _, err := pool.Exec(ctx, earlierRelease); err != nil {
		t.Fatalf("downgrade: %v", err)
	}
	send(t, pool, q, `{"n": 3}`)
	m, err = pgmq.Read(ctx, pool, q, time.Minute)
	if err != nil {
		t.Fatalf("read from a release without headers and last_read_at: %v", err)
	}
	if !sameJSON(t, m.Message, []byte(`{"n": 3}`)) || !m.LastReadAt.IsZero() || m.Headers != nil || m.ReadCount != 1 {
		t.Errorf("read from the earlier release = %+v", m)
	}
}

// TestQueueNamesUnderICU: pgmq names a queue's table with lower(), which
// under a Turkish collation lowers I to dotless ı. The Ref calls ask the
// server for the name of any queue with an upper case letter.
func TestQueueNamesUnderICU(t *testing.T) {
	pool := isolated(t, "TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'tr-TR' LOCALE 'C'", pgx.QueryExecModeCacheStatement, 4)
	ctx := context.Background()
	q := "ITEMS"
	createQueue(t, pool, q)
	var table string
	if err := pool.QueryRow(ctx, "SELECT pgmq.format_table_name($1, 'q')", q).Scan(&table); err != nil {
		t.Fatalf("format_table_name: %v", err)
	}
	if !strings.Contains(table, "ı") {
		t.Skipf("the database lowers %q to %q, not with a dotless ı", q, table)
	}
	// A queue whose table name a lowering with strings.ToLower would hit.
	createQueue(t, pool, "items")
	send(t, pool, "items", `{"queue": "items"}`)

	send(t, pool, q, `{"queue": "ITEMS"}`)
	m := read(t, pool, q)
	if ok, err := pgmq.DeleteRef(ctx, pool, q, m.Ref()); !ok || err != nil {
		t.Errorf("DeleteRef on %q = %v, %v; want true", q, ok, err)
	}
	if _, err := pgmq.SetVisibilityTimeoutRef(ctx, pool, q, m.Ref(), time.Hour); !errors.Is(err, pgmq.ErrNoMessage) {
		t.Errorf("SetVisibilityTimeoutRef of the deleted message: err = %v, want ErrNoMessage", err)
	}
	other := read(t, pool, "items")
	if !sameJSON(t, other.Message, json.RawMessage(`{"queue": "items"}`)) {
		t.Errorf("queue items holds %s", other.Message)
	}
}
