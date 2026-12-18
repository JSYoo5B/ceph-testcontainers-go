//go:build all || (integration && (features || topology))

package integration_test

import (
	"testing"
	"time"
)

func awaitWatchEvent[E any](t *testing.T, w interface {
	Events() <-chan E
	Stop() error
}, last *uint64, gaps *int, limit time.Duration, what string, header func(E) (uint64, bool, time.Duration, error), match func(E) bool) E {
	t.Helper()
	timeout := time.After(limit)
	for {
		select {
		case event, ok := <-w.Events():
			if !ok {
				t.Fatalf("%s: watch ended: %v", what, w.Stop())
			}
			seq, gap, elapsed, err := header(event)
			if seq != *last+1 {
				t.Fatalf("%s: event %d follows %d", what, seq, *last)
			}
			*last = seq
			if gap {
				*gaps++
				t.Logf("%s: gap at event %d after %v: %v", what, seq, elapsed, err)
				continue
			}
			if match(event) {
				return event
			}
		case <-timeout:
			t.Fatalf("%s: no matching event within %v", what, limit)
		}
	}
}
