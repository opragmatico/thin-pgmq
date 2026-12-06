// Command compare runs the same scenarios through craigpastro/pgmq-go and
// this module and prints what each client returned, as a markdown table: the
// table in the README.
//
// Run it from this directory with TEST_DATABASE_URL set, as for the tests:
//
//	TEST_DATABASE_URL=postgres://postgres@localhost:5432/postgres go run .
//
// It creates two throwaway databases with pgmq installed from
// ../../../testdata/pgmq/pgmq.sql and drops them when it is done. craigpastro/pgmq-go
// stays out of the module's own go.mod: this directory is a module of its own.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	upstream "github.com/craigpastro/pgmq-go"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	pgmq "github.com/opragmatico/thin-pgmq"
)

const pgmqSQLPath = "../../../testdata/pgmq/pgmq.sql"

type row struct {
	scenario, upstream, ours string
}

type env struct {
	url  string
	pool *pgxpool.Pool // extended protocol, statement cache
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	base := os.Getenv("TEST_DATABASE_URL")
	dbURL, drop, err := createDatabase(ctx, base)
	if err != nil {
		return err
	}
	defer drop()
	e := &env{url: dbURL}
	if e.pool, err = newPool(ctx, dbURL, pgx.QueryExecModeCacheStatement, 10); err != nil {
		return err
	}
	defer e.pool.Close()

	var rows []row
	for _, s := range []func(context.Context, *env) (row, error){
		missingReadBatch, missingRead, missingSendBatch, missingDeleteBatch,
		statementTimeout, contextDeadline,
		popUnread, setVTUnread,
		recreatedQueue, vtZero,
	} {
		r, err := s(ctx, e)
		if err != nil {
			return err
		}
		rows = append(rows, r)
	}
	r, err := upgrade(ctx, base)
	if err != nil {
		return err
	}
	rows = append(rows, r)

	fmt.Println("| Scenario | craigpastro/pgmq-go | thin-pgmq |")
	fmt.Println("|---|---|---|")
	for _, r := range rows {
		fmt.Printf("| %s | %s | %s |\n", r.scenario, cell(r.upstream), cell(r.ours))
	}
	return nil
}

func cell(s string) string { return strings.ReplaceAll(s, "|", `\|`) }

func short(err error) string {
	if err == nil {
		return "no error"
	}
	if errors.Is(err, upstream.ErrNoRows) {
		return "`ErrNoRows`"
	}
	s := err.Error()
	if len(s) > 140 {
		s = s[:140] + "…"
	}
	return "error `" + s + "`"
}

func ourErr(err error) string {
	switch {
	case err == nil:
		return "no error"
	case errors.Is(err, pgmq.ErrQueueNotFound):
		return "`ErrQueueNotFound`"
	case errors.Is(err, pgmq.ErrNoMessage):
		return "`ErrNoMessage`"
	case errors.Is(err, pgmq.ErrInvalidArgument):
		return "`ErrInvalidArgument`"
	case errors.Is(err, context.DeadlineExceeded):
		return "error wrapping `context.DeadlineExceeded`"
	}
	return "error, " + pgDesc(err)
}

// --- scenarios -------------------------------------------------------------

func missingReadBatch(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`ReadBatch` on a queue that does not exist"}
	sp := &spy{DB: e.pool}
	msgs, err := upstream.ReadBatch(ctx, sp, "no_such_queue", 30, 10)
	r.upstream = fmt.Sprintf("%d messages, %s%s", len(msgs), short(err), sp.describe())
	msgs2, err := pgmq.ReadBatch(ctx, e.pool, "no_such_queue", 30*time.Second, 10)
	r.ours = fmt.Sprintf("%d messages, %s", len(msgs2), ourErr(err))
	return r, nil
}

func missingRead(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`Read` on a queue that does not exist"}
	sp := &spy{DB: e.pool}
	_, err := upstream.Read(ctx, sp, "no_such_queue", 30)
	r.upstream = short(err) + ", as for an empty queue" + sp.describe()
	_, err = pgmq.Read(ctx, e.pool, "no_such_queue", 30*time.Second)
	r.ours = ourErr(err)
	return r, nil
}

func missingSendBatch(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`SendBatch` of 2 messages to a queue that does not exist"}
	msgs := []json.RawMessage{json.RawMessage(`{"n":1}`), json.RawMessage(`{"n":2}`)}
	sp := &spy{DB: e.pool}
	ids, err := upstream.SendBatch(ctx, sp, "no_such_queue", msgs)
	r.upstream = fmt.Sprintf("ids %v, %s%s", ids, short(err), sp.describe())
	ids, err = pgmq.SendBatch(ctx, e.pool, "no_such_queue", msgs)
	r.ours = fmt.Sprintf("ids %v, %s", ids, ourErr(err))
	return r, nil
}

func missingDeleteBatch(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`DeleteBatch` on a queue that does not exist"}
	sp := &spy{DB: e.pool}
	ids, err := upstream.DeleteBatch(ctx, sp, "no_such_queue", []int64{1, 2})
	r.upstream = fmt.Sprintf("ids %v, %s%s", ids, short(err), sp.describe())
	ids, err = pgmq.DeleteBatch(ctx, e.pool, "no_such_queue", []int64{1, 2})
	r.ours = fmt.Sprintf("ids %v, %s", ids, ourErr(err))
	return r, nil
}

// statementTimeout: the queue's table is locked, so ReadBatch waits until
// the server's statement_timeout cancels it.
func statementTimeout(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`ReadBatch` cancelled by `statement_timeout` (queue table locked)"}
	q, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	cfg, err := pgx.ParseConfig(e.url)
	if err != nil {
		return r, err
	}
	cfg.RuntimeParams["statement_timeout"] = "200"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return r, err
	}
	defer conn.Close(ctx)
	unlock, err := lockTable(ctx, e.pool, q)
	if err != nil {
		return r, err
	}
	defer unlock()
	sp := &spy{DB: conn}
	msgs, err := upstream.ReadBatch(ctx, sp, q, 30, 10)
	r.upstream = fmt.Sprintf("%d messages, %s, though the queue holds 1%s", len(msgs), short(err), sp.describe())
	msgs2, err := pgmq.ReadBatch(ctx, conn, q, 30*time.Second, 10)
	r.ours = fmt.Sprintf("%d messages, %s", len(msgs2), ourErr(err))
	return r, nil
}

// contextDeadline: the queue's table is locked, so Read waits until the
// caller's context gives up.
func contextDeadline(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`Read` whose context deadline passes (queue table locked)"}
	q, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	unlock, err := lockTable(ctx, e.pool, q)
	if err != nil {
		return r, err
	}
	defer unlock()
	call := func(f func(ctx context.Context) error) error {
		ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		return f(ctx)
	}
	sp := &spy{DB: e.pool}
	err = call(func(ctx context.Context) error {
		_, err := upstream.Read(ctx, sp, q, 30)
		return err
	})
	r.upstream = short(err) + ", as for an empty queue" + sp.describe()
	err = call(func(ctx context.Context) error {
		_, err := pgmq.Read(ctx, e.pool, q, 30*time.Second)
		return err
	})
	r.ours = ourErr(err)
	// pgx closes the connection on a deadline but the server statement goes
	// on waiting: cancel it before the lock goes.
	return r, cancelWaiters(ctx, e.pool, q)
}

func popUnread(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`Pop` a message no read has returned (pgmq ≥ 1.11)"}
	q, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	_, err = upstream.Pop(ctx, e.pool, q)
	n, cerr := count(ctx, e.pool, q)
	if cerr != nil {
		return r, cerr
	}
	r.upstream = fmt.Sprintf("%s; %d messages left: the popped one is lost", short(err), n)

	q2, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	m, err := pgmq.Pop(ctx, e.pool, q2)
	if err != nil {
		r.ours = ourErr(err)
		return r, nil
	}
	r.ours = fmt.Sprintf("message %d, `LastReadAt` zero", m.MsgID)
	return r, nil
}

func setVTUnread(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`SetVisibilityTimeout` on a message no read has returned"}
	q, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	_, err = upstream.SetVisibilityTimeout(ctx, e.pool, q, 1, 60)
	msgs, rerr := upstream.ReadBatch(ctx, e.pool, q, 30, 10)
	if rerr != nil {
		return r, rerr
	}
	r.upstream = fmt.Sprintf("%s, yet the timeout was set (%d visible)", short(err), len(msgs))

	q2, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	m, err := pgmq.SetVisibilityTimeout(ctx, e.pool, q2, 1, time.Minute)
	if err != nil {
		r.ours = ourErr(err)
		return r, nil
	}
	r.ours = fmt.Sprintf("message %d, visible again in %s", m.MsgID, time.Until(m.VT).Round(time.Second))
	return r, nil
}

// recreatedQueue: a worker reads message 1, the queue is dropped and created
// again, a new message 1 arrives, and the worker acknowledges its message.
func recreatedQueue(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "Delete a message read before its queue was dropped and created again"}
	setupQueue := func() (string, *pgmq.Message, error) {
		q, err := queueWith(ctx, e.pool, 1)
		if err != nil {
			return "", nil, err
		}
		m, err := pgmq.Read(ctx, e.pool, q, time.Minute)
		if err != nil {
			return "", nil, err
		}
		if err := pgmq.DropQueue(ctx, e.pool, q); err != nil {
			return "", nil, err
		}
		if err := pgmq.CreateQueue(ctx, e.pool, q); err != nil {
			return "", nil, err
		}
		if _, err := pgmq.Send(ctx, e.pool, q, json.RawMessage(`{"new":true}`)); err != nil {
			return "", nil, err
		}
		return q, m, nil
	}

	q, m, err := setupQueue()
	if err != nil {
		return r, err
	}
	ok, err := upstream.Delete(ctx, e.pool, q, m.MsgID)
	n, cerr := count(ctx, e.pool, q)
	if cerr != nil {
		return r, cerr
	}
	r.upstream = fmt.Sprintf("`Delete(%d)` = %v, %s; the new queue's message %d is gone (%d left)", m.MsgID, ok, short(err), m.MsgID, n)

	q, m, err = setupQueue()
	if err != nil {
		return r, err
	}
	ok, err = pgmq.DeleteRef(ctx, e.pool, q, m.Ref())
	n, cerr = count(ctx, e.pool, q)
	if cerr != nil {
		return r, cerr
	}
	r.ours = fmt.Sprintf("`DeleteRef` = %v, %s; the new message stays (%d left)", ok, ourErr(err), n)
	return r, nil
}

func vtZero(ctx context.Context, e *env) (row, error) {
	r := row{scenario: "`Read` with a visibility timeout of 0"}
	q, err := queueWith(ctx, e.pool, 1)
	if err != nil {
		return r, err
	}
	m, err := upstream.Read(ctx, e.pool, q, 0)
	if err != nil {
		r.upstream = short(err)
	} else {
		r.upstream = fmt.Sprintf("message hidden for %s", m.VT.Sub(m.LastReadAt).Round(time.Second))
	}
	_, err = pgmq.Read(ctx, e.pool, q, 0)
	r.ours = ourErr(err)
	return r, nil
}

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

// upgrade: pgmq gains a column while a pool holds prepared statements.
func upgrade(ctx context.Context, base string) (row, error) {
	r := row{scenario: "`Read` after a pgmq upgrade that adds a column to messages"}
	dbURL, drop, err := createDatabase(ctx, base)
	if err != nil {
		return r, err
	}
	defer drop()
	pool, err := newPool(ctx, dbURL, pgx.QueryExecModeCacheStatement, 1)
	if err != nil {
		return r, err
	}
	defer pool.Close()
	uq, err := queueWith(ctx, pool, 3)
	if err != nil {
		return r, err
	}
	oq, err := queueWith(ctx, pool, 3)
	if err != nil {
		return r, err
	}
	if _, err := upstream.Read(ctx, pool, uq, 60); err != nil {
		return r, fmt.Errorf("upstream read before the upgrade: %w", err)
	}
	if _, err := pgmq.Read(ctx, pool, oq, time.Minute); err != nil {
		return r, fmt.Errorf("read before the upgrade: %w", err)
	}
	if _, err := pool.Exec(ctx, laterRelease); err != nil {
		return r, err
	}
	sp := &spy{DB: pool}
	_, err1 := upstream.Read(ctx, sp, uq, 60)
	hidden1 := sp.describe()
	_, err2 := upstream.Read(ctx, sp, uq, 60)
	var invisible int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+pgx.Identifier{"pgmq", "q_" + uq}.Sanitize()+" WHERE vt > now()").Scan(&invisible); err != nil {
		return r, err
	}
	r.upstream = "1st: " + short(err1) + hidden1 + "; 2nd: " + short(err2) +
		fmt.Sprintf(", after the read hid a message for 60 s (%d of 3 hidden)", invisible)
	var got []string
	for range 2 {
		m, err := pgmq.Read(ctx, pool, oq, time.Minute)
		if err != nil {
			got = append(got, ourErr(err))
			continue
		}
		got = append(got, fmt.Sprintf("message %d", m.MsgID))
	}
	r.ours = "1st: " + got[0] + "; 2nd: " + got[1]
	return r, nil
}

// --- helpers ---------------------------------------------------------------

// spy wraps a DB and records, when rows are closed, the error pgx held for
// them: the error a caller that never calls rows.Err() drops.
type spy struct {
	pgmq.DB
	dropped error
}

func (s *spy) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	s.dropped = nil
	rows, err := s.DB.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return &spyRows{Rows: rows, s: s}, nil
}

type spyRows struct {
	pgx.Rows
	s *spy
}

func (r *spyRows) Close() {
	r.Rows.Close()
	r.s.dropped = r.Rows.Err()
}

// dropped describes the error s recorded.
func (s *spy) describe() string {
	if s.dropped == nil {
		return ""
	}
	return " — pgx had returned " + pgDesc(s.dropped)
}

// pgDesc describes err by its SQLSTATE when it has one.
func pgDesc(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "SQLSTATE " + pgErr.Code + " (" + pgErr.Message + ")"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "`context.DeadlineExceeded`"
	}
	return "`" + err.Error() + "`"
}

func queueWith(ctx context.Context, db pgmq.DB, n int) (string, error) {
	q := "c_" + randomHex(6)
	if err := pgmq.CreateQueue(ctx, db, q); err != nil {
		return "", err
	}
	for i := range n {
		if _, err := pgmq.Send(ctx, db, q, json.RawMessage(fmt.Sprintf(`{"n":%d}`, i+1))); err != nil {
			return "", err
		}
	}
	return q, nil
}

func lockTable(ctx context.Context, pool *pgxpool.Pool, q string) (unlock func(), err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	table := pgx.Identifier{"pgmq", "q_" + q}.Sanitize()
	if _, err := tx.Exec(ctx, "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		_ = tx.Rollback(ctx)
		return nil, err
	}
	return func() { _ = tx.Rollback(context.Background()) }, nil
}

func cancelWaiters(ctx context.Context, db pgmq.DB, q string) error {
	table := pgx.Identifier{"pgmq", "q_" + q}.Sanitize()
	for range 100 {
		var waiting int
		err := db.QueryRow(ctx, `SELECT count(pg_cancel_backend(pid)) FROM pg_locks
			WHERE relation = $1::text::regclass AND NOT granted`, table).Scan(&waiting)
		if err != nil {
			return err
		}
		if waiting == 0 {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("statements still wait for %s", table)
}

func count(ctx context.Context, db pgmq.DB, q string) (int, error) {
	var n int
	err := db.QueryRow(ctx, "SELECT count(*) FROM "+pgx.Identifier{"pgmq", "q_" + q}.Sanitize()).Scan(&n)
	return n, err
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func newPool(ctx context.Context, dbURL string, mode pgx.QueryExecMode, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.DefaultQueryExecMode = mode
	cfg.MaxConns = maxConns
	return pgxpool.NewWithConfig(ctx, cfg)
}

func createDatabase(ctx context.Context, base string) (string, func(), error) {
	pgmqSQL, err := os.ReadFile(pgmqSQLPath)
	if err != nil {
		return "", nil, err
	}
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		return "", nil, err
	}
	defer admin.Close(ctx)
	name := "pgmq_compare_" + randomHex(6)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		return "", nil, err
	}
	drop := func() {
		conn, err := pgx.Connect(context.Background(), base)
		if err != nil {
			fmt.Fprintln(os.Stderr, "drop:", err)
			return
		}
		defer conn.Close(context.Background())
		if _, err := conn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			fmt.Fprintln(os.Stderr, "drop:", err)
		}
	}
	u, err := url.Parse(base)
	if err != nil {
		drop()
		return "", nil, err
	}
	u.Path = "/" + name
	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		drop()
		return "", nil, err
	}
	defer conn.Close(ctx)
	if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, string(pgmqSQL), pgx.QueryExecModeSimpleProtocol)
		return err
	}); err != nil {
		drop()
		return "", nil, err
	}
	return u.String(), drop, nil
}
