package pgmq

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestSeconds(t *testing.T) {
	tests := []struct {
		d     time.Duration
		least time.Duration
		want  int32
		err   bool
	}{
		{d: 0, least: 0, want: 0},
		{d: time.Nanosecond, least: 0, want: 1},
		{d: time.Second, least: 0, want: 1},
		{d: time.Second + time.Nanosecond, least: 0, want: 2},
		{d: 1500 * time.Millisecond, least: 1, want: 2},
		{d: time.Hour, least: 1, want: 3600},
		{d: 0, least: 1, err: true},
		{d: -time.Second, least: 0, err: true},
		{d: (1<<31 - 1) * time.Second, least: 0, want: 1<<31 - 1},
		{d: (1<<31-1)*time.Second + 1, least: 0, err: true},
	}
	for _, tt := range tests {
		got, err := seconds("vt", tt.d, tt.least)
		if tt.err {
			if !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("seconds(%v, least %v) = %d, %v; want ErrInvalidArgument", tt.d, tt.least, got, err)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("seconds(%v, least %v) = %d, %v; want %d", tt.d, tt.least, got, err, tt.want)
		}
	}
}

func TestMilliseconds(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want int32
		err  bool
	}{
		{d: time.Nanosecond, want: 1},
		{d: time.Millisecond, want: 1},
		{d: 1500 * time.Microsecond, want: 2},
		{d: 0, err: true},
		{d: -time.Millisecond, err: true},
		{d: 1 << 62, err: true},
	}
	for _, tt := range tests {
		got, err := milliseconds("interval", tt.d)
		if tt.err != (err != nil) || got != tt.want {
			t.Errorf("milliseconds(%v) = %d, %v; want %d, error %v", tt.d, got, err, tt.want, tt.err)
		}
	}
}

func TestCheckQueue(t *testing.T) {
	tests := []struct {
		queue string
		ok    bool
	}{
		{queue: "jobs", ok: true},
		{queue: "Jobs_2", ok: true},
		{queue: "fila_ção", ok: true},
		{queue: "a-b", ok: true},
		{queue: ""},
		{queue: "a;b"},
		{queue: "a$b"},
		{queue: "a'b"},
		{queue: "a--b"},
		{queue: "a\x00b"},
		{queue: "a\xffb"},
	}
	for _, tt := range tests {
		err := checkQueue(tt.queue)
		if tt.ok != (err == nil) || (err != nil && !errors.Is(err, ErrInvalidArgument)) {
			t.Errorf("checkQueue(%q) = %v, want ok %v", tt.queue, err, tt.ok)
		}
	}
}

func TestIsLowerASCII(t *testing.T) {
	tests := map[string]bool{
		"jobs_1":   true,
		"a-b.c":    true,
		"Jobs":     false,
		"jobs_I":   false,
		"fila_ção": false,
	}
	for s, want := range tests {
		if got := isLowerASCII(s); got != want {
			t.Errorf("isLowerASCII(%q) = %v, want %v", s, got, want)
		}
	}
}

func TestBodies(t *testing.T) {
	if got, err := bodies([]json.RawMessage{json.RawMessage(`{"a":1}`), json.RawMessage(` "s" `)}); err != nil || len(got) != 2 || got[0] != `{"a":1}` {
		t.Errorf("bodies of valid JSON = %q, %v", got, err)
	}
	for _, bad := range [][]json.RawMessage{{nil}, {json.RawMessage(``)}, {json.RawMessage(`{}`), json.RawMessage(`{`)}} {
		if _, err := bodies(bad); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("bodies(%q): err = %v, want ErrInvalidArgument", bad, err)
		}
	}
}

func TestSetOptional(t *testing.T) {
	read := time.Date(2026, 12, 6, 10, 11, 12, 123456000, time.UTC)
	tests := []struct {
		name     string
		extra    string
		headers  string
		lastRead time.Time
	}{
		{name: "no optional columns", extra: `{}`},
		{name: "nulls", extra: `{"headers": null, "last_read_at": null}`},
		{
			name:     "both",
			extra:    `{"headers": {"h": 1}, "last_read_at": "2026-12-06T11:11:12.123456+01:00"}`,
			headers:  `{"h": 1}`,
			lastRead: read,
		},
		{name: "columns of a later release", extra: `{"priority": 7, "group_id": "g"}`},
	}
	for _, tt := range tests {
		var m Message
		if err := m.setOptional([]byte(tt.extra)); err != nil {
			t.Errorf("%s: %v", tt.name, err)
			continue
		}
		if string(m.Headers) != tt.headers || !m.LastReadAt.Equal(tt.lastRead) {
			t.Errorf("%s: Headers %q, LastReadAt %v; want %q, %v", tt.name, m.Headers, m.LastReadAt, tt.headers, tt.lastRead)
		}
	}
	var m Message
	if err := m.setOptional([]byte(`{"last_read_at": "yesterday"}`)); err == nil {
		t.Error("an unreadable last_read_at: no error")
	}
}

func TestError(t *testing.T) {
	missing := &pgconn.PgError{Severity: "ERROR", Code: "42P01", Message: `relation "pgmq.q_x" does not exist`}
	err := wrap("read", "x", missing)
	if got, want := err.Error(), `pgmq: read "x": ERROR: relation "pgmq.q_x" does not exist (SQLSTATE 42P01)`; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, ErrQueueNotFound) {
		t.Error("undefined_table does not match ErrQueueNotFound")
	}
	if wrapped := fmt.Errorf("worker: %w", err); !errors.Is(wrapped, ErrQueueNotFound) {
		t.Error("a wrapped undefined_table does not match ErrQueueNotFound")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr != missing {
		t.Error("errors.As does not reach the *pgconn.PgError")
	}
	if other := wrap("read", "x", &pgconn.PgError{Code: "57014"}); errors.Is(other, ErrQueueNotFound) {
		t.Error("query_canceled matches ErrQueueNotFound")
	}
	if got := wrap("list queues", "", ErrInvalidArgument).Error(); got != "pgmq: list queues: invalid argument" {
		t.Errorf("Error() without a queue = %q", got)
	}
	if wrap("read", "x", nil) != nil {
		t.Error("wrap(nil) is not nil")
	}
}
