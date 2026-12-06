package pgmq_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	pgmq "github.com/opragmatico/thin-pgmq"
)

func TestSendAndRead(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		id := send(t, s.pool, q, `{"job": 1, "name": "x"}`)

		before := time.Now()
		m, err := pgmq.Read(ctx, s.pool, q, time.Minute)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if m.MsgID != id {
			t.Errorf("MsgID = %d, want %d", m.MsgID, id)
		}
		if m.ReadCount != 1 {
			t.Errorf("ReadCount = %d, want 1", m.ReadCount)
		}
		if !sameJSON(t, m.Message, []byte(`{"name": "x", "job": 1}`)) {
			t.Errorf("Message = %s", m.Message)
		}
		if m.Headers != nil {
			t.Errorf("Headers = %s, want nil", m.Headers)
		}
		if m.EnqueuedAt.IsZero() || m.LastReadAt.IsZero() {
			t.Errorf("EnqueuedAt = %v, LastReadAt = %v; want both set", m.EnqueuedAt, m.LastReadAt)
		}
		if lease := m.VT.Sub(before); lease < 55*time.Second || lease > 65*time.Second {
			t.Errorf("VT is %v after the read started, want about 1m", lease)
		}
		if ref := m.Ref(); ref.MsgID != id || !ref.EnqueuedAt.Equal(m.EnqueuedAt) {
			t.Errorf("Ref() = %+v", ref)
		}

		// Hidden for the visibility timeout.
		if _, err := pgmq.Read(ctx, s.pool, q, time.Minute); !errors.Is(err, pgmq.ErrNoMessage) {
			t.Errorf("second read: err = %v, want ErrNoMessage", err)
		}
	})
}

func TestEmptyQueue(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)

		if m, err := pgmq.Read(ctx, s.pool, q, time.Minute); m != nil || err != pgmq.ErrNoMessage { //nolint:errorlint // the sentinel itself, unwrapped
			t.Errorf("Read = %v, %v; want nil, ErrNoMessage", m, err)
		}
		if msgs, err := pgmq.ReadBatch(ctx, s.pool, q, time.Minute, 10); len(msgs) != 0 || err != nil {
			t.Errorf("ReadBatch = %v, %v; want none, nil", msgs, err)
		}
		if m, err := pgmq.Pop(ctx, s.pool, q); m != nil || err != pgmq.ErrNoMessage { //nolint:errorlint // the sentinel itself, unwrapped
			t.Errorf("Pop = %v, %v; want nil, ErrNoMessage", m, err)
		}
		if m, err := pgmq.SetVisibilityTimeout(ctx, s.pool, q, 12345, time.Minute); m != nil || !errors.Is(err, pgmq.ErrNoMessage) {
			t.Errorf("SetVisibilityTimeout of a missing message = %v, %v; want nil, ErrNoMessage", m, err)
		}
		if ok, err := pgmq.Delete(ctx, s.pool, q, 12345); ok || err != nil {
			t.Errorf("Delete of a missing message = %v, %v; want false, nil", ok, err)
		}
		if ok, err := pgmq.Archive(ctx, s.pool, q, 12345); ok || err != nil {
			t.Errorf("Archive of a missing message = %v, %v; want false, nil", ok, err)
		}
	})
}

// calls are every call that acts on a queue, each with valid arguments.
func calls() map[string]func(ctx context.Context, db pgmq.DB, q string) error {
	msg := json.RawMessage(`{"a": 1}`)
	ref := pgmq.Ref{MsgID: 1, EnqueuedAt: time.Now()}
	return map[string]func(ctx context.Context, db pgmq.DB, q string) error{
		"Send": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.Send(ctx, db, q, msg)
			return err
		},
		"SendWithDelay": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.SendWithDelay(ctx, db, q, msg, time.Second)
			return err
		},
		"SendBatch": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.SendBatch(ctx, db, q, []json.RawMessage{msg, msg})
			return err
		},
		"Read": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.Read(ctx, db, q, time.Minute)
			return err
		},
		"ReadBatch": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.ReadBatch(ctx, db, q, time.Minute, 5)
			return err
		},
		"ReadWithPoll": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.ReadWithPoll(ctx, db, q, time.Minute, 5, time.Second, 50*time.Millisecond)
			return err
		},
		"Pop": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.Pop(ctx, db, q)
			return err
		},
		"Delete": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.Delete(ctx, db, q, 1)
			return err
		},
		"DeleteBatch": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.DeleteBatch(ctx, db, q, []int64{1, 2})
			return err
		},
		"Archive": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.Archive(ctx, db, q, 1)
			return err
		},
		"ArchiveBatch": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.ArchiveBatch(ctx, db, q, []int64{1, 2})
			return err
		},
		"SetVisibilityTimeout": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.SetVisibilityTimeout(ctx, db, q, 1, time.Minute)
			return err
		},
		"PurgeQueue": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.PurgeQueue(ctx, db, q)
			return err
		},
		"Metrics": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.Metrics(ctx, db, q)
			return err
		},
		"DeleteRef": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.DeleteRef(ctx, db, q, ref)
			return err
		},
		"ArchiveRef": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.ArchiveRef(ctx, db, q, ref)
			return err
		},
		"SetVisibilityTimeoutRef": func(ctx context.Context, db pgmq.DB, q string) error {
			_, err := pgmq.SetVisibilityTimeoutRef(ctx, db, q, ref, time.Minute)
			return err
		},
	}
}

// TestMissingQueue: pgmq raises an error for a queue that doesn't exist, and
// every call returns it; craigpastro/pgmq-go answers it as "no message",
// "nothing sent" or ErrNoRows from every call that reads rows.
func TestMissingQueue(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := "missing_" + randomHex(6)
		for name, call := range calls() {
			err := call(ctx, s.pool, q)
			if !errors.Is(err, pgmq.ErrQueueNotFound) {
				t.Errorf("%s: err = %v, want ErrQueueNotFound", name, err)
				continue
			}
			if code := pgCode(err); code != "42P01" {
				t.Errorf("%s: SQLSTATE %q, want 42P01", name, code)
			}
			var pe *pgmq.Error
			if !errors.As(err, &pe) || pe.Queue != q || pe.Op == "" {
				t.Errorf("%s: err = %#v, want a *pgmq.Error naming the queue", name, err)
			}
			if errors.Is(err, pgmq.ErrNoMessage) {
				t.Errorf("%s: err matches ErrNoMessage", name)
			}
		}
		if err := pgmq.DropQueue(ctx, s.pool, q); !errors.Is(err, pgmq.ErrQueueNotFound) {
			t.Errorf("DropQueue: err = %v, want ErrQueueNotFound", err)
		}
	})
}

// TestFailureWhileRunning: a statement the server cancels, by its statement
// timeout, or one the context gives up on, is an error from every call, never
// an empty answer. The queue's table is locked so that every statement waits.
func TestFailureWhileRunning(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		id := send(t, s.pool, q, `{"a": 1}`)
		if _, err := pgmq.Read(ctx, s.pool, q, time.Second); err != nil {
			t.Fatalf("read: %v", err)
		}
		table := pgx.Identifier{"pgmq", "q_" + q}.Sanitize()
		lockTable := func() pgx.Tx {
			t.Helper()
			lock, err := s.pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			// ErrTxClosed once the test has rolled back itself.
			t.Cleanup(func() { _ = lock.Rollback(context.Background()) })
			if _, err := lock.Exec(ctx, "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
				t.Fatalf("lock: %v", err)
			}
			return lock
		}

		cfg, err := pgx.ParseConfig(s.url)
		if err != nil {
			t.Fatalf("parse config: %v", err)
		}
		cfg.DefaultQueryExecMode = s.mode
		cfg.RuntimeParams["statement_timeout"] = "200"
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer conn.Close(ctx) //nolint:errcheck // closing a connection used once

		lock := lockTable()
		for name, call := range calls() {
			if err := call(ctx, conn, q); pgCode(err) != "57014" {
				t.Errorf("%s under a statement timeout: err = %v, want query_canceled (57014)", name, err)
			}
		}
		if err := lock.Rollback(ctx); err != nil {
			t.Fatalf("unlock: %v", err)
		}
		// The server cancelled every statement: the message is as it was.
		m, err := pgmq.SetVisibilityTimeout(ctx, s.pool, q, id, 0)
		if err != nil || m.ReadCount != 1 || count(t, s.pool, q) != 1 {
			t.Errorf("after the timeouts: SetVisibilityTimeout = %+v, %v; want the one message, read once", m, err)
		}

		lock = lockTable()
		for name, call := range calls() {
			deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			err := call(deadline, s.pool, q)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s past its context's deadline: err = %v, want context.DeadlineExceeded", name, err)
			}
		}
		// pgx's default answer to an expired context closes the connection
		// without cancelling its statement, which goes on waiting for the
		// lock in the server and would run once it is free: cancel them.
		cancelWaiters(t, s.pool, table)
		if err := lock.Rollback(ctx); err != nil {
			t.Fatalf("unlock: %v", err)
		}
	})
}

// cancelWaiters cancels every statement waiting for a lock on table, and
// waits until none is left.
func cancelWaiters(t *testing.T, db pgmq.DB, table string) {
	t.Helper()
	ctx := context.Background()
	for range 100 {
		var waiting int
		err := db.QueryRow(ctx, `SELECT count(pg_cancel_backend(pid)) FROM pg_locks
			WHERE relation = $1::text::regclass AND NOT granted`, table).Scan(&waiting)
		if err != nil {
			t.Fatalf("cancel waiters: %v", err)
		}
		if waiting == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("statements still wait for %s", table)
}

// TestNeverReadMessage: a message no read has returned has a NULL
// last_read_at, which Pop and SetVisibilityTimeout return without failing.
func TestNeverReadMessage(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)

		id := send(t, s.pool, q, `{"a": 1}`)
		m, err := pgmq.SetVisibilityTimeout(ctx, s.pool, q, id, time.Minute)
		if err != nil {
			t.Fatalf("SetVisibilityTimeout: %v", err)
		}
		if m.MsgID != id || m.ReadCount != 0 || !m.LastReadAt.IsZero() {
			t.Errorf("SetVisibilityTimeout = %+v; want message %d, never read", m, id)
		}

		id = send(t, s.pool, q, `{"b": 2}`)
		m, err = pgmq.Pop(ctx, s.pool, q)
		if err != nil {
			t.Fatalf("Pop: %v", err)
		}
		if m.MsgID != id || m.ReadCount != 0 || !m.LastReadAt.IsZero() || !sameJSON(t, m.Message, []byte(`{"b": 2}`)) {
			t.Errorf("Pop = %+v; want message %d, never read", m, id)
		}
		if n := count(t, s.pool, q); n != 1 {
			t.Errorf("after Pop the queue holds %d messages, want 1", n)
		}
	})
}

func TestSetVisibilityTimeout(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		send(t, s.pool, q, `{"a": 1}`)
		m := read(t, s.pool, q)

		// 0 makes it visible at once.
		if _, err := pgmq.SetVisibilityTimeout(ctx, s.pool, q, m.MsgID, 0); err != nil {
			t.Fatalf("SetVisibilityTimeout 0: %v", err)
		}
		again := read(t, s.pool, q)
		if again.MsgID != m.MsgID || again.ReadCount != 2 {
			t.Errorf("read after vt 0 = %+v; want message %d, read twice", again, m.MsgID)
		}

		before := time.Now()
		updated, err := pgmq.SetVisibilityTimeout(ctx, s.pool, q, m.MsgID, time.Hour)
		if err != nil {
			t.Fatalf("SetVisibilityTimeout 1h: %v", err)
		}
		if lease := updated.VT.Sub(before); lease < 59*time.Minute || lease > 61*time.Minute {
			t.Errorf("VT is %v away, want about 1h", lease)
		}
		if _, err := pgmq.SetVisibilityTimeout(ctx, s.pool, q, m.MsgID, -time.Second); !errors.Is(err, pgmq.ErrInvalidArgument) {
			t.Errorf("negative vt: err = %v, want ErrInvalidArgument", err)
		}
	})
}

// TestDurationsRoundUp: pgmq counts in whole seconds; a lease or a delay is
// rounded up, never down.
func TestDurationsRoundUp(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		send(t, s.pool, q, `{"a": 1}`)

		m, err := pgmq.Read(ctx, s.pool, q, 1500*time.Millisecond)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		// Both come from clock_timestamp() in the statement that read it.
		if lease := m.VT.Sub(m.LastReadAt); lease < 2*time.Second || lease > 2*time.Second+100*time.Millisecond {
			t.Errorf("a 1.5s lease lasts %v, want 2s", lease)
		}

		q2 := newQueue(t, s.pool)
		if _, err := pgmq.SendWithDelay(ctx, s.pool, q2, json.RawMessage(`{}`), time.Millisecond); err != nil {
			t.Fatalf("send with delay: %v", err)
		}
		if _, err := pgmq.Read(ctx, s.pool, q2, time.Minute); !errors.Is(err, pgmq.ErrNoMessage) {
			t.Errorf("read right after a 1ms delay: err = %v, want ErrNoMessage (the delay is 1s)", err)
		}

		for _, vt := range []time.Duration{0, -time.Second, 1 << 62} {
			if _, err := pgmq.Read(ctx, s.pool, q, vt); !errors.Is(err, pgmq.ErrInvalidArgument) {
				t.Errorf("Read with vt %v: err = %v, want ErrInvalidArgument", vt, err)
			}
		}
		if _, err := pgmq.ReadBatch(ctx, s.pool, q, time.Minute, 0); !errors.Is(err, pgmq.ErrInvalidArgument) {
			t.Errorf("ReadBatch of 0: err = %v, want ErrInvalidArgument", err)
		}
	})
}

// TestBadArgumentsKeepTheTransaction: an argument the server would refuse
// is refused before it is sent, so the caller's transaction goes on.
func TestBadArgumentsKeepTheTransaction(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer tx.Rollback(ctx) //nolint:errcheck // a no-op after Commit

		bad := map[string]func() error{
			"invalid JSON": func() error {
				_, err := pgmq.Send(ctx, tx, q, json.RawMessage(`{"a":`))
				return err
			},
			"no message": func() error {
				_, err := pgmq.Send(ctx, tx, q, nil)
				return err
			},
			"invalid JSON in a batch": func() error {
				_, err := pgmq.SendBatch(ctx, tx, q, []json.RawMessage{json.RawMessage(`{}`), json.RawMessage(`nope`)})
				return err
			},
			"queue name with a semicolon": func() error {
				_, err := pgmq.Read(ctx, tx, "a;b", time.Minute)
				return err
			},
			"empty queue name": func() error {
				_, err := pgmq.Send(ctx, tx, "", json.RawMessage(`{}`))
				return err
			},
			"ref without enqueued_at": func() error {
				_, err := pgmq.DeleteRef(ctx, tx, q, pgmq.Ref{MsgID: 1})
				return err
			},
			"negative delay": func() error {
				_, err := pgmq.SendWithDelay(ctx, tx, q, json.RawMessage(`{}`), -time.Second)
				return err
			},
		}
		for name, call := range bad {
			if err := call(); !errors.Is(err, pgmq.ErrInvalidArgument) {
				t.Errorf("%s: err = %v, want ErrInvalidArgument", name, err)
			}
		}
		if _, err := pgmq.Send(ctx, tx, q, json.RawMessage(`{"ok": true}`)); err != nil {
			t.Fatalf("send after the refusals: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if n := count(t, s.pool, q); n != 1 {
			t.Errorf("queue holds %d messages, want 1", n)
		}
	})
}

// TestTransactions: given a transaction, sends and deletes commit or roll
// back with it, together with the caller's own writes.
func TestTransactions(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		results := "t_results_" + randomHex(4)
		if _, err := s.pool.Exec(ctx, "CREATE TABLE "+results+" (n int)"); err != nil {
			t.Fatalf("create table: %v", err)
		}
		t.Cleanup(func() {
			if _, err := s.pool.Exec(context.Background(), "DROP TABLE "+results); err != nil {
				t.Errorf("drop table: %v", err)
			}
		})

		send(t, s.pool, q, `{"n": 1}`)
		m := read(t, s.pool, q)

		// The work, the next message and the acknowledgement, in one
		// transaction that rolls back: none of it happened.
		step := func(commit bool) {
			t.Helper()
			err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, "INSERT INTO "+results+" VALUES (1)"); err != nil {
					return err
				}
				if _, err := pgmq.SendBatch(ctx, tx, q, []json.RawMessage{json.RawMessage(`{"n": 2}`)}); err != nil {
					return err
				}
				ok, err := pgmq.DeleteRef(ctx, tx, q, m.Ref())
				if err != nil {
					return err
				}
				if !ok {
					t.Errorf("DeleteRef: message %d not there", m.MsgID)
				}
				if !commit {
					return errRollback
				}
				return nil
			})
			switch {
			case commit && err != nil:
				t.Fatalf("transaction: %v", err)
			case !commit && !errors.Is(err, errRollback):
				t.Fatalf("transaction: err = %v, want the rollback", err)
			}
		}

		step(false)
		var rows int
		if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM "+results).Scan(&rows); err != nil {
			t.Fatalf("count results: %v", err)
		}
		if n := count(t, s.pool, q); rows != 0 || n != 1 {
			t.Errorf("after rollback: %d results and %d messages, want 0 and the 1 read", rows, n)
		}

		step(true)
		if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM "+results).Scan(&rows); err != nil {
			t.Fatalf("count results: %v", err)
		}
		next, err := pgmq.Read(ctx, s.pool, q, time.Minute)
		if err != nil {
			t.Fatalf("read the next message: %v", err)
		}
		if n := count(t, s.pool, q); rows != 1 || n != 1 || !sameJSON(t, next.Message, []byte(`{"n": 2}`)) {
			t.Errorf("after commit: %d results, %d messages, next %s; want 1, 1, {\"n\": 2}", rows, n, next.Message)
		}
	})
}

var errRollback = errors.New("roll back")

// TestRefIgnoresARecreatedQueue: a queue dropped and created again numbers
// its messages from 1 again. Acting by id then reaches the new queue's
// message; acting by Ref doesn't.
func TestRefIgnoresARecreatedQueue(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		send(t, s.pool, q, `{"queue": "old"}`)
		old := read(t, s.pool, q)

		if err := pgmq.DropQueue(ctx, s.pool, q); err != nil {
			t.Fatalf("drop: %v", err)
		}
		if err := pgmq.CreateQueue(ctx, s.pool, q); err != nil {
			t.Fatalf("create again: %v", err)
		}
		if id := send(t, s.pool, q, `{"queue": "new"}`); id != old.MsgID {
			t.Fatalf("the new queue's first message is %d, want %d as in the old one", id, old.MsgID)
		}

		if ok, err := pgmq.DeleteRef(ctx, s.pool, q, old.Ref()); ok || err != nil {
			t.Errorf("DeleteRef(old) = %v, %v; want false, nil", ok, err)
		}
		if ok, err := pgmq.ArchiveRef(ctx, s.pool, q, old.Ref()); ok || err != nil {
			t.Errorf("ArchiveRef(old) = %v, %v; want false, nil", ok, err)
		}
		if m, err := pgmq.SetVisibilityTimeoutRef(ctx, s.pool, q, old.Ref(), time.Hour); m != nil || !errors.Is(err, pgmq.ErrNoMessage) {
			t.Errorf("SetVisibilityTimeoutRef(old) = %v, %v; want nil, ErrNoMessage", m, err)
		}
		// The new message was not hidden by the last call.
		m := read(t, s.pool, q)
		if !sameJSON(t, m.Message, []byte(`{"queue": "new"}`)) {
			t.Errorf("read %s, want the new queue's message", m.Message)
		}

		// By id, the old message's id deletes the new one.
		if ok, err := pgmq.Delete(ctx, s.pool, q, old.MsgID); !ok || err != nil {
			t.Errorf("Delete(old id) = %v, %v; want true, nil: an id alone matches the new message", ok, err)
		}
	})
}

func TestRef(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		send(t, s.pool, q, `{"a": 1}`)
		send(t, s.pool, q, `{"a": 2}`)
		send(t, s.pool, q, `{"a": 3}`)
		msgs, err := pgmq.ReadBatch(ctx, s.pool, q, time.Minute, 3)
		if err != nil || len(msgs) != 3 {
			t.Fatalf("ReadBatch = %d messages, %v; want 3", len(msgs), err)
		}

		before := time.Now()
		m, err := pgmq.SetVisibilityTimeoutRef(ctx, s.pool, q, msgs[0].Ref(), time.Hour)
		if err != nil {
			t.Fatalf("SetVisibilityTimeoutRef: %v", err)
		}
		if lease := m.VT.Sub(before); m.MsgID != msgs[0].MsgID || lease < 59*time.Minute || lease > 61*time.Minute {
			t.Errorf("SetVisibilityTimeoutRef = message %d, VT %v away; want message %d, about 1h", m.MsgID, lease, msgs[0].MsgID)
		}

		if ok, err := pgmq.DeleteRef(ctx, s.pool, q, msgs[0].Ref()); !ok || err != nil {
			t.Errorf("DeleteRef = %v, %v; want true, nil", ok, err)
		}
		if ok, err := pgmq.DeleteRef(ctx, s.pool, q, msgs[0].Ref()); ok || err != nil {
			t.Errorf("DeleteRef again = %v, %v; want false, nil", ok, err)
		}

		if ok, err := pgmq.ArchiveRef(ctx, s.pool, q, msgs[1].Ref()); !ok || err != nil {
			t.Errorf("ArchiveRef = %v, %v; want true, nil", ok, err)
		}
		var archived int
		sql := "SELECT count(*) FROM " + pgx.Identifier{"pgmq", "a_" + q}.Sanitize() + " WHERE msg_id = $1"
		if err := s.pool.QueryRow(ctx, sql, msgs[1].MsgID).Scan(&archived); err != nil || archived != 1 {
			t.Errorf("archive holds %d of message %d (%v), want 1", archived, msgs[1].MsgID, err)
		}

		// A microsecond off is another message.
		off := msgs[2].Ref()
		off.EnqueuedAt = off.EnqueuedAt.Add(time.Microsecond)
		if ok, err := pgmq.DeleteRef(ctx, s.pool, q, off); ok || err != nil {
			t.Errorf("DeleteRef a microsecond off = %v, %v; want false, nil", ok, err)
		}
		if n := count(t, s.pool, q); n != 1 {
			t.Errorf("queue holds %d messages, want 1", n)
		}
	})
}

// TestConcurrentDeletes: of executions that delete one message at once,
// each in its own transaction, exactly one is told it deleted it.
func TestConcurrentDeletes(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		for _, byRef := range []bool{false, true} {
			send(t, s.pool, q, `{"a": 1}`)
			m := read(t, s.pool, q)

			const n = 8
			start := make(chan struct{})
			results := make(chan error, n)
			deleted := make(chan bool, n)
			for range n {
				go func() {
					<-start
					results <- pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
						var ok bool
						var err error
						if byRef {
							ok, err = pgmq.DeleteRef(ctx, tx, q, m.Ref())
						} else {
							ok, err = pgmq.Delete(ctx, tx, q, m.MsgID)
						}
						deleted <- ok
						return err
					})
				}()
			}
			close(start)
			wins := 0
			for range n {
				if err := <-results; err != nil {
					t.Errorf("byRef=%v: delete: %v", byRef, err)
				}
				if <-deleted {
					wins++
				}
			}
			if wins != 1 {
				t.Errorf("byRef=%v: %d executions deleted the message, want 1", byRef, wins)
			}
		}
	})
}

// TestQueueNames: pgmq lowercases a queue's name for its table with
// Postgres's lower(); the Ref calls find the table for any name pgmq takes.
func TestQueueNames(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		for _, q := range []string{"MixedCase_" + randomHex(4), "FILA_ÇÃO_" + randomHex(4), "fila_ção_" + randomHex(4)} {
			createQueue(t, s.pool, q)
			for range 3 {
				if _, err := pgmq.Send(ctx, s.pool, q, json.RawMessage(`{}`)); err != nil {
					t.Fatalf("%s: send: %v", q, err)
				}
			}
			msgs, err := pgmq.ReadBatch(ctx, s.pool, q, time.Minute, 3)
			if err != nil || len(msgs) != 3 {
				t.Fatalf("%s: ReadBatch = %d messages, %v", q, len(msgs), err)
			}
			if _, err := pgmq.SetVisibilityTimeoutRef(ctx, s.pool, q, msgs[0].Ref(), time.Hour); err != nil {
				t.Errorf("%s: SetVisibilityTimeoutRef: %v", q, err)
			}
			if ok, err := pgmq.DeleteRef(ctx, s.pool, q, msgs[1].Ref()); !ok || err != nil {
				t.Errorf("%s: DeleteRef = %v, %v", q, ok, err)
			}
			if ok, err := pgmq.ArchiveRef(ctx, s.pool, q, msgs[2].Ref()); !ok || err != nil {
				t.Errorf("%s: ArchiveRef = %v, %v", q, ok, err)
			}
		}
	})
}

func TestSendBatch(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)

		msgs := []json.RawMessage{json.RawMessage(`{"n": 1}`), json.RawMessage(`"two"`), json.RawMessage(`[3]`)}
		ids, err := pgmq.SendBatch(ctx, s.pool, q, msgs)
		if err != nil {
			t.Fatalf("SendBatch: %v", err)
		}
		if len(ids) != 3 || !slices.IsSorted(ids) {
			t.Errorf("ids = %v, want 3 in increasing order", ids)
		}
		read, err := pgmq.ReadBatch(ctx, s.pool, q, time.Minute, 10)
		if err != nil || len(read) != 3 {
			t.Fatalf("ReadBatch = %d messages, %v; want 3", len(read), err)
		}
		for i, m := range read {
			if m.MsgID != ids[i] || !sameJSON(t, m.Message, msgs[i]) {
				t.Errorf("message %d = %d %s, want %d %s", i, m.MsgID, m.Message, ids[i], msgs[i])
			}
		}

		if ids, err := pgmq.SendBatch(ctx, s.pool, q, nil); ids != nil || err != nil {
			t.Errorf("empty SendBatch = %v, %v; want nil, nil", ids, err)
		}
		if _, err := pgmq.SendBatchWithDelay(ctx, s.pool, q, msgs, time.Hour); err != nil {
			t.Fatalf("SendBatchWithDelay: %v", err)
		}
		if got, err := pgmq.ReadBatch(ctx, s.pool, q, time.Minute, 10); len(got) != 0 || err != nil {
			t.Errorf("ReadBatch during the delay = %d messages, %v; want none", len(got), err)
		}

		deleted, err := pgmq.DeleteBatch(ctx, s.pool, q, []int64{ids[0], ids[1], 999999})
		if err != nil || !sameIDs(deleted, ids[:2]) {
			t.Errorf("DeleteBatch = %v, %v; want %v", deleted, err, ids[:2])
		}
		archived, err := pgmq.ArchiveBatch(ctx, s.pool, q, []int64{ids[2], 999999})
		if err != nil || !sameIDs(archived, ids[2:]) {
			t.Errorf("ArchiveBatch = %v, %v; want %v", archived, err, ids[2:])
		}
		if got, err := pgmq.DeleteBatch(ctx, s.pool, q, nil); got != nil || err != nil {
			t.Errorf("empty DeleteBatch = %v, %v; want nil, nil", got, err)
		}
	})
}

func sameIDs(a, b []int64) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

func TestHeaders(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		if _, err := s.pool.Exec(ctx, `SELECT pgmq.send($1::text, '{"a": 1}'::jsonb, '{"trace": "abc"}'::jsonb)`, q); err != nil {
			t.Fatalf("send with headers: %v", err)
		}
		m := read(t, s.pool, q)
		if !sameJSON(t, m.Headers, []byte(`{"trace": "abc"}`)) {
			t.Errorf("Headers = %s", m.Headers)
		}
	})
}

func TestReadWithPoll(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)

		start := time.Now()
		msgs, err := pgmq.ReadWithPoll(ctx, s.pool, q, time.Minute, 1, time.Second, 50*time.Millisecond)
		if err != nil || len(msgs) != 0 {
			t.Errorf("poll of an empty queue = %d messages, %v; want none", len(msgs), err)
		}
		if waited := time.Since(start); waited < 900*time.Millisecond {
			t.Errorf("poll of an empty queue returned after %v, want about 1s", waited)
		}

		go func() {
			time.Sleep(200 * time.Millisecond)
			if _, err := pgmq.Send(ctx, s.pool, q, json.RawMessage(`{"late": true}`)); err != nil {
				t.Errorf("send during the poll: %v", err)
			}
		}()
		start = time.Now()
		msgs, err = pgmq.ReadWithPoll(ctx, s.pool, q, time.Minute, 1, 5*time.Second, 50*time.Millisecond)
		if err != nil || len(msgs) != 1 {
			t.Fatalf("poll = %d messages, %v; want the one sent during it", len(msgs), err)
		}
		if waited := time.Since(start); waited > 3*time.Second {
			t.Errorf("poll returned the message after %v", waited)
		}

		cancelled, cancel := context.WithCancel(ctx)
		time.AfterFunc(200*time.Millisecond, cancel)
		start = time.Now()
		_, err = pgmq.ReadWithPoll(cancelled, s.pool, q, time.Minute, 1, 10*time.Second, 50*time.Millisecond)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled poll: err = %v, want context.Canceled", err)
		}
		if waited := time.Since(start); waited > 3*time.Second {
			t.Errorf("cancelled poll returned after %v", waited)
		}
	})
}

func TestQueues(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		logged := newQueue(t, s.pool)
		unlogged := "t_" + randomHex(8)
		if err := pgmq.CreateUnloggedQueue(ctx, s.pool, unlogged); err != nil {
			t.Fatalf("create unlogged: %v", err)
		}
		if err := pgmq.CreateQueue(ctx, s.pool, logged); err != nil {
			t.Errorf("create an existing queue: %v", err)
		}

		queues, err := pgmq.ListQueues(ctx, s.pool)
		if err != nil {
			t.Fatalf("ListQueues: %v", err)
		}
		found := map[string]pgmq.Queue{}
		for _, qu := range queues {
			found[qu.Name] = qu
		}
		if qu, ok := found[logged]; !ok || qu.IsUnlogged || qu.CreatedAt.IsZero() {
			t.Errorf("ListQueues: %q = %+v, %v; want a logged queue", logged, qu, ok)
		}
		if qu, ok := found[unlogged]; !ok || !qu.IsUnlogged {
			t.Errorf("ListQueues: %q = %+v, %v; want an unlogged queue", unlogged, qu, ok)
		}

		if err := pgmq.DropQueue(ctx, s.pool, unlogged); err != nil {
			t.Errorf("drop: %v", err)
		}
		if err := pgmq.DropQueue(ctx, s.pool, unlogged); !errors.Is(err, pgmq.ErrQueueNotFound) {
			t.Errorf("drop again: err = %v, want ErrQueueNotFound", err)
		}
	})
}

// TestMetrics: Metrics counts a queue's messages, visible and hidden.
func TestMetrics(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		empty := newQueue(t, s.pool)
		for range 3 {
			send(t, s.pool, q, `{"n": 1}`)
		}
		read(t, s.pool, q)

		m, err := pgmq.Metrics(ctx, s.pool, q)
		if err != nil {
			t.Fatalf("Metrics: %v", err)
		}
		if m.Queue != q || m.Length != 3 || m.VisibleLength != 2 || m.TotalMessages != 3 || m.ScrapeTime.IsZero() {
			t.Errorf("Metrics(%q) = %+v; want 3 messages, 2 visible, 3 in all", q, m)
		}
		if m.OldestMessageAge < 0 || m.NewestMessageAge > m.OldestMessageAge {
			t.Errorf("Metrics(%q): newest %v, oldest %v", q, m.NewestMessageAge, m.OldestMessageAge)
		}

		m, err = pgmq.Metrics(ctx, s.pool, empty)
		if err != nil {
			t.Fatalf("Metrics of an empty queue: %v", err)
		}
		if m.Length != 0 || m.TotalMessages != 0 || m.OldestMessageAge != 0 {
			t.Errorf("Metrics(%q) = %+v; want an empty queue", empty, m)
		}

	})
}

// TestPurgeQueue: PurgeQueue deletes every message, hidden ones included,
// reports how many, and leaves the archive alone.
func TestPurgeQueue(t *testing.T) {
	eachSetup(t, func(t *testing.T, s setup) {
		ctx := context.Background()
		q := newQueue(t, s.pool)
		archived := send(t, s.pool, q, `{"n": 1}`)
		if ok, err := pgmq.Archive(ctx, s.pool, q, archived); !ok || err != nil {
			t.Fatalf("archive: %v, %v", ok, err)
		}
		for range 3 {
			send(t, s.pool, q, `{"n": 2}`)
		}
		read(t, s.pool, q)

		n, err := pgmq.PurgeQueue(ctx, s.pool, q)
		if err != nil || n != 3 {
			t.Fatalf("PurgeQueue = %d, %v; want 3", n, err)
		}
		if got := count(t, s.pool, q); got != 0 {
			t.Errorf("after PurgeQueue the queue holds %d messages", got)
		}
		var inArchive int
		sql := "SELECT count(*) FROM " + pgx.Identifier{"pgmq", "a_" + q}.Sanitize()
		if err := s.pool.QueryRow(ctx, sql).Scan(&inArchive); err != nil || inArchive != 1 {
			t.Errorf("archive holds %d messages (%v), want 1", inArchive, err)
		}
		if n, err := pgmq.PurgeQueue(ctx, s.pool, q); n != 0 || err != nil {
			t.Errorf("PurgeQueue of an empty queue = %d, %v; want 0", n, err)
		}
		id := send(t, s.pool, q, `{"n": 3}`)
		if id != 5 {
			t.Errorf("first id after a purge = %d, want 5: ids keep counting", id)
		}
	})
}

// TestMetricsAll: MetricsAll reports every queue, and leaves out a queue
// listed in pgmq.meta whose table is gone, as for a queue dropped while it
// runs, where pgmq.metrics_all fails as a whole; in a transaction, the
// transaction stays usable. Each run has a database of its own: MetricsAll
// reads every queue, and other tests lock theirs.
func TestMetricsAll(t *testing.T) {
	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeSimpleProtocol} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()
			pool := isolated(t, "", mode, 4)
			ctx := context.Background()
			live := newQueue(t, pool)
			empty := newQueue(t, pool)
			gone := newQueue(t, pool)
			for range 2 {
				send(t, pool, live, `{"n": 1}`)
			}
			if _, err := pool.Exec(ctx, "DROP TABLE "+pgx.Identifier{"pgmq", "q_" + gone}.Sanitize()); err != nil {
				t.Fatalf("drop the queue's table: %v", err)
			}
			if _, err := pool.Exec(ctx, "SELECT * FROM pgmq.metrics_all()"); pgCode(err) != "42P01" {
				t.Errorf("pgmq.metrics_all: err = %v, want it to fail with 42P01", err)
			}

			check := func(name string, db pgmq.DB) {
				t.Helper()
				all, err := pgmq.MetricsAll(ctx, db)
				if err != nil {
					t.Fatalf("%s: MetricsAll: %v", name, err)
				}
				lengths := map[string]int64{}
				for _, m := range all {
					lengths[m.Queue] = m.Length
				}
				want := map[string]int64{live: 2, empty: 0}
				if !reflect.DeepEqual(lengths, want) {
					t.Errorf("%s: MetricsAll lengths = %v, want %v", name, lengths, want)
				}
			}
			check("pool", pool)
			err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				check("transaction", tx)
				_, err := pgmq.Send(ctx, tx, live, json.RawMessage(`{"after": "metrics"}`))
				return err
			})
			if err != nil {
				t.Errorf("transaction after MetricsAll: %v", err)
			}
		})
	}
}
