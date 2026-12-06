package pgmq_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pgmq "github.com/opragmatico/thin-pgmq"
)

// The examples have no Output comment: they need a database, so go test
// compiles them but doesn't run them.

func ExampleSend() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := pgmq.CreateQueue(ctx, pool, "jobs"); err != nil {
		log.Print(err)
		return
	}
	id, err := pgmq.Send(ctx, pool, "jobs", json.RawMessage(`{"invoice": 42}`))
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Printf("sent message %d\n", id)
}

// A message sent in the caller's transaction exists only if that
// transaction commits, together with the row that caused it.
func ExampleSend_transaction() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO invoices (id) VALUES ($1)", 42); err != nil {
			return err
		}
		_, err := pgmq.Send(ctx, tx, "jobs", json.RawMessage(`{"invoice": 42}`))
		return err
	})
	if err != nil {
		log.Print(err)
		return
	}
}

// Read tells an empty queue from a failure: ErrNoMessage means only that
// the server answered with no row.
func ExampleRead() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	m, err := pgmq.Read(ctx, pool, "jobs", 30*time.Second)
	switch {
	case errors.Is(err, pgmq.ErrNoMessage):
		log.Print("nothing to do")
	case errors.Is(err, pgmq.ErrQueueNotFound):
		log.Print("no such queue")
		return
	case err != nil:
		log.Print(err)
		return
	default:
		fmt.Printf("message %d: %s\n", m.MsgID, m.Message)
	}
}

// A worker reads outside the transaction its work runs in, then does the
// work and deletes the message in one transaction. DeleteRef reports false
// when another worker, which read the message after its visibility timeout
// passed, deleted it first: that worker's work is the one that counts.
func ExampleDeleteRef() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	errHandledElsewhere := errors.New("handled by another worker")
	handle := func(ctx context.Context, tx pgx.Tx, m *pgmq.Message) error {
		_, err := tx.Exec(ctx, "INSERT INTO results (msg) VALUES ($1)", m.Message)
		return err
	}

	for {
		m, err := pgmq.Read(ctx, pool, "jobs", time.Minute)
		if errors.Is(err, pgmq.ErrNoMessage) {
			time.Sleep(time.Second)
			continue
		}
		if err != nil {
			log.Print(err)
			return
		}
		err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if err := handle(ctx, tx, m); err != nil {
				return err
			}
			ok, err := pgmq.DeleteRef(ctx, tx, "jobs", m.Ref())
			if err != nil {
				return err
			}
			if !ok {
				return errHandledElsewhere
			}
			return nil
		})
		if err != nil && !errors.Is(err, errHandledElsewhere) {
			// The message becomes visible again once its timeout passes.
			log.Printf("message %d: %v", m.MsgID, err)
		}
	}
}

func ExampleMetricsAll() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	all, err := pgmq.MetricsAll(ctx, pool)
	if err != nil {
		log.Print(err)
		return
	}
	for _, m := range all {
		log.Printf("%s: %d messages, %d visible, oldest %v", m.Queue, m.Length, m.VisibleLength, m.OldestMessageAge)
	}
}
