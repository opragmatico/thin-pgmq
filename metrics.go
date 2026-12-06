package pgmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// QueueMetrics describes a queue's messages at one moment, as Metrics and
// MetricsAll report it.
type QueueMetrics struct {
	// Queue is the queue's name.
	Queue string
	// Length is how many messages the queue holds, visible or not.
	Length int64
	// VisibleLength is how many of them a read could return now. It is 0 if
	// the pgmq release doesn't report it.
	VisibleLength int64
	// NewestMessageAge and OldestMessageAge are how long ago the newest and
	// the oldest message were sent, in whole seconds; 0 for an empty queue.
	NewestMessageAge time.Duration
	OldestMessageAge time.Duration
	// TotalMessages is how many messages the queue has had since it was
	// created, deleted and archived ones included.
	TotalMessages int64
	// DefaultPartitionLength estimates how many messages of a partitioned
	// queue sit in its default partitions, where they land when pg_partman
	// has no partition for them: anything but 0 means its maintenance is
	// failing. It is 0 for other queues, and if the release doesn't report it.
	DefaultPartitionLength int64
	// ScrapeTime is when the numbers were taken: the start of the
	// transaction they were taken in.
	ScrapeTime time.Time
}

// Metrics returns the queue's metrics. It counts the queue's messages, so it
// takes time in proportion to them.
func Metrics(ctx context.Context, db DB, queue string) (*QueueMetrics, error) {
	const op = "metrics"
	if err := checkQueue(queue); err != nil {
		return nil, wrap(op, queue, err)
	}
	// One jsonb object per row, so the result keeps its shape whatever
	// columns the pgmq release reports (see messageColumns).
	rows, err := db.Query(ctx, "SELECT to_jsonb(m) FROM pgmq.metrics($1::text) m", queue)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	ms, err := pgx.CollectRows(rows, scanMetrics)
	if err != nil {
		return nil, wrap(op, queue, err)
	}
	if len(ms) != 1 {
		return nil, wrap(op, queue, fmt.Errorf("expected one row of metrics, got %d", len(ms)))
	}
	return &ms[0], nil
}

// MetricsAll returns the metrics of every queue in the database, counting
// every queue's messages as Metrics does. A queue dropped while it runs is
// left out.
//
// It doesn't call pgmq.metrics_all, which fails as a whole when a queue is
// dropped between its listing the queues and counting that queue's messages.
// It lists the queues, then takes each one's metrics in a statement of its
// own; given a pgx.Tx, each under a savepoint, so that a queue found dropped
// leaves the transaction usable.
func MetricsAll(ctx context.Context, db DB) ([]QueueMetrics, error) {
	queues, err := ListQueues(ctx, db)
	if err != nil {
		return nil, err
	}
	all := make([]QueueMetrics, 0, len(queues))
	for _, q := range queues {
		m, err := metricsOf(ctx, db, q.Name)
		if errors.Is(err, ErrQueueNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		all = append(all, *m)
	}
	return all, nil
}

// metricsOf returns the queue's metrics, under a savepoint if db is a
// transaction.
func metricsOf(ctx context.Context, db DB, queue string) (*QueueMetrics, error) {
	tx, ok := db.(pgx.Tx)
	if !ok {
		return Metrics(ctx, db, queue)
	}
	var m *QueueMetrics
	err := pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error {
		var err error
		m, err = Metrics(ctx, sp, queue)
		return err
	})
	return m, err
}

// scanMetrics scans a metrics_result selected as one jsonb object.
func scanMetrics(row pgx.CollectableRow) (QueueMetrics, error) {
	var raw []byte
	if err := row.Scan(&raw); err != nil {
		return QueueMetrics{}, err
	}
	var cols struct {
		Queue                  *string    `json:"queue_name"`
		Length                 int64      `json:"queue_length"`
		VisibleLength          int64      `json:"queue_visible_length"`
		NewestAgeSec           int64      `json:"newest_msg_age_sec"`
		OldestAgeSec           int64      `json:"oldest_msg_age_sec"`
		TotalMessages          int64      `json:"total_messages"`
		DefaultPartitionLength int64      `json:"default_partition_length"`
		ScrapeTime             *time.Time `json:"scrape_time"`
	}
	if err := json.Unmarshal(raw, &cols); err != nil {
		return QueueMetrics{}, fmt.Errorf("decode metrics: %w", err)
	}
	if cols.Queue == nil {
		return QueueMetrics{}, errors.New("decode metrics: no queue_name")
	}
	m := QueueMetrics{
		Queue:                  *cols.Queue,
		Length:                 cols.Length,
		VisibleLength:          cols.VisibleLength,
		NewestMessageAge:       time.Duration(cols.NewestAgeSec) * time.Second,
		OldestMessageAge:       time.Duration(cols.OldestAgeSec) * time.Second,
		TotalMessages:          cols.TotalMessages,
		DefaultPartitionLength: cols.DefaultPartitionLength,
	}
	if cols.ScrapeTime != nil {
		m.ScrapeTime = *cols.ScrapeTime
	}
	return m, nil
}
