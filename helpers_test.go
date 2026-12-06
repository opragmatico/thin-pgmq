package pgmq_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	pgmq "github.com/opragmatico/thin-pgmq"
)

// envVar names a Postgres URL whose user may create databases. Without it
// the database tests skip; with it, the tests run on a database of their own,
// with pgmq installed from testdata/pgmq/pgmq.sql, so the server needs no
// pgmq extension.
const envVar = "TEST_DATABASE_URL"

// setup is one way of reaching the test database that the database tests run
// under.
type setup struct {
	name string
	mode pgx.QueryExecMode
	url  string
	pool *pgxpool.Pool
}

// setups are the ways the database tests run under: pgx's default, the
// extended protocol with prepared statements, and the simple protocol that
// PgBouncer in transaction mode needs. TestMain fills it.
var setups []setup

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	base := os.Getenv(envVar)
	if base == "" {
		return m.Run()
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	dbURL, drop, err := createDatabase(ctx, base, "")
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer drop()

	for _, s := range []setup{
		{name: "extended", mode: pgx.QueryExecModeCacheStatement},
		{name: "simple", mode: pgx.QueryExecModeSimpleProtocol},
	} {
		pool, err := newPool(context.Background(), dbURL, s.mode, 20)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer pool.Close()
		s.url, s.pool = dbURL, pool
		setups = append(setups, s)
	}
	return m.Run()
}

// createDatabase creates a database with a random name on the server base
// names, with the CREATE DATABASE options opts, installs pgmq in it, and
// returns its URL and a function that drops it.
func createDatabase(ctx context.Context, base, opts string) (dbURL string, drop func(), err error) {
	pgmqSQL, err := os.ReadFile("testdata/pgmq/pgmq.sql")
	if err != nil {
		return "", nil, err
	}
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		return "", nil, fmt.Errorf("connect to %s: %w", envVar, err)
	}
	defer admin.Close(ctx) //nolint:errcheck // closing a connection used once
	name := "pgmq_go_test_" + randomHex(6)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()+" "+opts); err != nil {
		return "", nil, fmt.Errorf("create database: %w", err)
	}
	drop = func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		conn, err := pgx.Connect(ctx, base)
		if err != nil {
			fmt.Fprintf(os.Stderr, "connect to drop %s: %v\n", name, err)
			return
		}
		defer conn.Close(ctx) //nolint:errcheck // closing a connection used once
		if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			fmt.Fprintf(os.Stderr, "drop database %s: %v\n", name, err)
		}
	}
	u, err := url.Parse(base)
	if err != nil {
		drop()
		return "", nil, err
	}
	u.Path = "/" + name
	dbURL = u.String()

	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		drop()
		return "", nil, err
	}
	defer conn.Close(ctx) //nolint:errcheck // closing a connection used once
	// The simple protocol takes the whole script, function bodies and all.
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, string(pgmqSQL), pgx.QueryExecModeSimpleProtocol)
		return err
	})
	if err != nil {
		drop()
		return "", nil, fmt.Errorf("install pgmq: %w", err)
	}
	return dbURL, drop, nil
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

// eachSetup runs f as a parallel subtest under every setup, or skips t when
// there is no database.
func eachSetup(t *testing.T, f func(t *testing.T, s setup)) {
	t.Helper()
	if len(setups) == 0 {
		t.Skipf("%s is not set; skipping a database test", envVar)
	}
	t.Parallel()
	for _, s := range setups {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			f(t, s)
		})
	}
}

// isolated returns a pool on a database of the test's own, created with the
// CREATE DATABASE options opts and with pgmq installed, for a test that
// changes pgmq itself or needs other database settings. It skips t when there
// is no database.
func isolated(t *testing.T, opts string, mode pgx.QueryExecMode, maxConns int32) *pgxpool.Pool {
	t.Helper()
	base := os.Getenv(envVar)
	if base == "" {
		t.Skipf("%s is not set; skipping a database test", envVar)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	dbURL, drop, err := createDatabase(ctx, base, opts)
	if pgCode(err) == "0A000" {
		// feature_not_supported, as for ICU options on a server built
		// without ICU.
		t.Skipf("the server can't create the database: %v", err)
	}
	if err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(drop)
	pool, err := newPool(ctx, dbURL, mode, maxConns)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// newQueue creates a queue with a fresh name and drops it when t ends.
func newQueue(t *testing.T, db pgmq.DB) string {
	t.Helper()
	q := "t_" + randomHex(8)
	createQueue(t, db, q)
	return q
}

// createQueue creates queue q and drops it when t ends.
func createQueue(t *testing.T, db pgmq.DB, q string) {
	t.Helper()
	if err := pgmq.CreateQueue(context.Background(), db, q); err != nil {
		t.Fatalf("create queue %q: %v", q, err)
	}
	t.Cleanup(func() {
		err := pgmq.DropQueue(context.Background(), db, q)
		if err != nil && !errors.Is(err, pgmq.ErrQueueNotFound) {
			t.Errorf("drop queue %q: %v", q, err)
		}
	})
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// send sends msg to q, failing t if it can't.
func send(t *testing.T, db pgmq.DB, q, msg string) int64 {
	t.Helper()
	id, err := pgmq.Send(context.Background(), db, q, json.RawMessage(msg))
	if err != nil {
		t.Fatalf("send to %q: %v", q, err)
	}
	return id
}

// read reads a message from q, failing t if there is none.
func read(t *testing.T, db pgmq.DB, q string) *pgmq.Message {
	t.Helper()
	m, err := pgmq.Read(context.Background(), db, q, time.Minute)
	if err != nil {
		t.Fatalf("read %q: %v", q, err)
	}
	return m
}

// count returns how many messages q's table holds, visible or not.
func count(t *testing.T, db pgmq.DB, q string) int {
	t.Helper()
	var n int
	sql := "SELECT count(*) FROM " + pgx.Identifier{"pgmq", "q_" + q}.Sanitize()
	if err := db.QueryRow(context.Background(), sql).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", q, err)
	}
	return n
}

// sameJSON reports whether a and b hold the same JSON value.
func sameJSON(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatalf("unmarshal %q: %v", a, err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatalf("unmarshal %q: %v", b, err)
	}
	return reflect.DeepEqual(x, y)
}

// pgCode returns the SQLSTATE of the *pgconn.PgError err wraps, or "".
func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}
