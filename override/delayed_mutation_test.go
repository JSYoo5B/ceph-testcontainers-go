package override

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// delayedMutation holds one native write before applying it. Reads still see
// the prior state, independently of the original caller's cancellation.
type delayedMutation struct {
	testcontainers.Container
	match            []string
	started, release chan struct{}
}

func (d *delayedMutation) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if slices.Equal(args[3:3+min(len(d.match), len(args)-3)], d.match) {
		close(d.started)
		select {
		case <-d.release:
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
	return d.Container.Exec(ctx, args, opts...)
}

func TestOverridesRetainDelayedMutations(t *testing.T) {
	for _, kind := range overrideKinds {
		for _, restore := range []bool{false, true} {
			t.Run(kind.name+map[bool]string{false: "/apply", true: "/restore"}[restore], func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, ctr, apply := kind.setup(t)
					prefix := kind.applies
					if restore {
						prefix = kind.restores
					}
					var handle restorer
					if restore {
						var err error
						handle, err = apply(t.Context())
						if err != nil {
							t.Fatal(err)
						}
					}
					d := &delayedMutation{Container: ctr, match: prefix, started: make(chan struct{}), release: make(chan struct{})}
					testhelper.TestSetStartupTimeout(c, 20*time.Second)
					testhelper.TestSetControlPlane(c, d)
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					result := make(chan error, 1)
					go func() {
						if restore {
							result <- handle.Restore(ctx)
						} else {
							var err error
							handle, err = apply(ctx)
							result <- err
						}
					}()
					<-d.started
					cancel()
					if err := <-result; !errors.Is(err, context.Canceled) {
						t.Fatalf("cancellation lost: %v", err)
					}
					// A readable prior value cannot release a still-pending write.
					short, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
					if err := handle.Restore(short); err == nil {
						t.Fatal("pending write was reported restored")
					}
					stop()
					close(d.release)
					testhelper.TestSetControlPlane(c, ctr)
					// Config and blocklist can have lost their initial readback. Preserve
					// their existing refusal of unconfirmed normalization/expiry ownership.
					err := handle.Restore(t.Context())
					if f, ok := ctr.(*blocklistFixture); ok && !restore {
						delete(f.entries, blocklistTestAddress)
						err = handle.Restore(t.Context())
					}
					if err != nil {
						t.Fatal(err)
					}
					successor, err := apply(t.Context())
					if err != nil {
						t.Fatal("settled override blocked successor", err)
					}
					if err := successor.Restore(t.Context()); err != nil {
						t.Fatal(err)
					}
				})
			})
		}
	}
}
