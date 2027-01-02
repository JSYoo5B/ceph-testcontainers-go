package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// A read can fail while the MONs elect. The wait goes on and ends with the
// first inventory that matches.
func TestUpgradeWaitSurvivesAFailedRead(t *testing.T) {
	want := upgradeCheckpoint{"mon": {"20.2.6": 3}}
	reads := 0
	got, err := awaitUpgradeRead(t.Context(), func(context.Context) (upgradeInventory, error) {
		reads++
		switch reads {
		case 1:
			return nil, errors.New("monclient: authenticate timed out")
		case 2:
			return upgradeInventory{"mon": {"19.2.8": 1, "20.2.6": 2}}, nil
		}
		return upgradeInventory{"mon": {"20.2.6": 3}}, nil
	}, want.Check)
	if err != nil || reads != 3 || want.Check(got) != nil {
		t.Fatalf("%d reads ended with %v, %v", reads, got, err)
	}
}

func TestUpgradeWaitEndsWithTheLastReadError(t *testing.T) {
	want := upgradeCheckpoint{"mon": {"20.2.6": 3}}
	failed := errors.New("monclient: authenticate timed out")
	for name, test := range map[string]struct {
		first upgradeInventory // what the first read returns; nil fails it too
		want  string
	}{
		"only failures":                  {nil, "no read succeeded"},
		"a mismatch before the failures": {upgradeInventory{"mon": {"19.2.8": 1, "20.2.6": 2}}, "19.2.8:1"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
			defer cancel()
			first := test.first
			_, err := awaitUpgradeRead(ctx, func(context.Context) (upgradeInventory, error) {
				if got := first; got != nil {
					first = nil
					return got, nil
				}
				return nil, failed
			}, want.Check)
			if !errors.Is(err, failed) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("the wait ended with %v, want %q, the last read error and the deadline", err, test.want)
			}
		})
	}
}
