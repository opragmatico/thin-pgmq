package pgmq

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

// checkQueue refuses a queue name before it reaches the server: one pgmq's
// format_table_name would raise an error for, which would abort the caller's
// transaction, or one that isn't text Postgres can store.
func checkQueue(queue string) error {
	switch {
	case queue == "":
		return fmt.Errorf("%w: empty queue name", ErrInvalidArgument)
	case !utf8.ValidString(queue) || strings.IndexByte(queue, 0) >= 0:
		return fmt.Errorf("%w: queue name is not valid UTF-8 text", ErrInvalidArgument)
	case strings.ContainsAny(queue, "$;'") || strings.Contains(queue, "--"):
		return fmt.Errorf("%w: queue name contains $, ;, -- or ', which pgmq refuses", ErrInvalidArgument)
	}
	return nil
}

// seconds returns d in whole seconds, rounded up, for pgmq's integer
// visibility timeouts and delays: a lease is never shorter and a delay never
// earlier than asked. least is the least d allowed: 0, or 1 nanosecond for a
// d that must be positive.
func seconds(what string, d, least time.Duration) (int32, error) {
	if d < least {
		if least == 0 {
			return 0, fmt.Errorf("%w: %s %v is negative", ErrInvalidArgument, what, d)
		}
		return 0, fmt.Errorf("%w: %s %v is not positive", ErrInvalidArgument, what, d)
	}
	s := d / time.Second
	if d%time.Second != 0 {
		s++
	}
	if s > math.MaxInt32 {
		return 0, fmt.Errorf("%w: %s %v is too long", ErrInvalidArgument, what, d)
	}
	return int32(s), nil //nolint:gosec // s is in range: checked above
}

// milliseconds returns d in whole milliseconds, rounded up; d must be
// positive.
func milliseconds(what string, d time.Duration) (int32, error) {
	if d <= 0 {
		return 0, fmt.Errorf("%w: %s %v is not positive", ErrInvalidArgument, what, d)
	}
	ms := d / time.Millisecond
	if d%time.Millisecond != 0 {
		ms++
	}
	if ms > math.MaxInt32 {
		return 0, fmt.Errorf("%w: %s %v is too long", ErrInvalidArgument, what, d)
	}
	return int32(ms), nil //nolint:gosec // ms is in range: checked above
}

// checkQty refuses a batch size pgmq's integer qty can't take.
func checkQty(qty int) (int32, error) {
	if qty < 1 || qty > math.MaxInt32 {
		return 0, fmt.Errorf("%w: batch size %d is out of range", ErrInvalidArgument, qty)
	}
	return int32(qty), nil //nolint:gosec // qty is in range: checked above
}

// body returns msg as the text of a jsonb parameter. A string parameter is
// sent as the JSON itself over both protocols, where a []byte would go as
// bytea over the simple protocol. Invalid JSON, and an empty message, are
// refused here rather than by the server, which would abort the caller's
// transaction.
func body(msg json.RawMessage) (string, error) {
	if !json.Valid(msg) {
		return "", fmt.Errorf("%w: message is not valid JSON", ErrInvalidArgument)
	}
	return string(msg), nil
}

// bodies returns the text of each message, as body does.
func bodies(msgs []json.RawMessage) ([]string, error) {
	out := make([]string, len(msgs))
	for i, msg := range msgs {
		if !json.Valid(msg) {
			return nil, fmt.Errorf("%w: message %d is not valid JSON", ErrInvalidArgument, i)
		}
		out[i] = string(msg)
	}
	return out, nil
}

// checkRef refuses a Ref that can't name a stored message.
func checkRef(ref Ref) error {
	switch {
	case ref.MsgID < 1:
		return fmt.Errorf("%w: ref has no message id", ErrInvalidArgument)
	case ref.EnqueuedAt.IsZero():
		return fmt.Errorf("%w: ref has no enqueued_at", ErrInvalidArgument)
	}
	return nil
}
