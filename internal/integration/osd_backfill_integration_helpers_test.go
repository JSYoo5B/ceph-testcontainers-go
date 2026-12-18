//go:build all || integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

type liveWriter struct {
	*nativeCall
	joined bool
}

func startLiveWriter(ctx context.Context, cluster *ceph.Container, client testcontainers.Container, command ceph.NativeCommand) *liveWriter {
	return &liveWriter{nativeCall: startNative(ctx, cluster, client, command)}
}

func (a *liveWriter) stopWriter(ctx context.Context) error {
	if a.joined {
		return nil
	}
	a.cancel()
	select {
	case outcome := <-a.done:
		var unstopped *ceph.NativeCommandUnstoppedError
		if errors.As(outcome.err, &unstopped) {
			return unstopped.Stop(ctx)
		}
		return nil
	case <-time.After(time.Minute):
		return errors.New("the live writer did not stop")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *liveWriter) cleanup(t *testing.T) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := a.stopWriter(ctx); err != nil {
			t.Errorf("stop live writer: %v", err)
		}
	})
}

func heldBackfill(ctx context.Context, cluster *ceph.Container, pgid string, target int, bound time.Duration, reserved bool, fail func(string, ...any)) (backfillBaseline, []byte, string) {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	for {
		raw, err := pgQueryRaw(ctx, cluster, pgid)
		var held pgProgress
		if err == nil {
			held, err = parsePGProgress(raw)
		}
		if err == nil {
			var base backfillBaseline
			base, err = backfillHeld(held, target)
			if err == nil && reserved && !pgStateHas(held.State, "backfilling") {
				err = fmt.Errorf("backfill not reserved: %s", held.State)
			}
			if err == nil {
				return base, raw, held.State
			}
		}
		select {
		case <-ctx.Done():
			fail("no held backfill to osd.%d: %v: %v\n%.16384s", target, ctx.Err(), err, raw)
			return backfillBaseline{}, nil, ""
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// A flag hold is a setup check over five seconds. The fullness policy
// scenarios must additionally cover multiple reservation retry intervals.
func verifyFlagHold(t *testing.T, ctx context.Context, check func()) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
		final := !time.Now().Before(end)
		check()
		if final {
			return
		}
	}
}

func verifyBackfillHold(t *testing.T, ctx context.Context, cluster *ceph.Container, pgid string, base backfillBaseline) {
	t.Helper()
	verifyFlagHold(t, ctx, func() {
		raw, err := pgQueryRaw(ctx, cluster, pgid)
		if err != nil {
			t.Fatal(err)
		}
		later, err := parsePGProgress(raw)
		if err != nil {
			t.Fatal(err)
		}
		if verdict, why := backfillProgress(base, later); verdict != progressWait {
			t.Fatalf("nobackfill is set, but the progress gate says %s: %s", verdict, why)
		}
	})
}
