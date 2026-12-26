package session

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// delayedOverride holds the first write before it affects the fake MDSMap.
type delayedOverride struct {
	testcontainers.Container
	cancel  context.CancelFunc
	release chan struct{}
}

func (d *delayedOverride) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	cmd := strings.Join(clustertest.ModuleArgs(args), " ")
	if d.cancel != nil && (strings.HasPrefix(cmd, "fs set ") || strings.HasPrefix(cmd, "fs required_client_features ")) {
		cancel := d.cancel
		d.cancel = nil
		cancel()
		select {
		case <-d.release:
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
	return d.Container.Exec(ctx, args, opts...)
}

func TestSessionRestoreWaitsForCancelledWrite(t *testing.T) {
	for _, name := range []string{"refusal", "timeouts", "features"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				delay := &delayedOverride{cancel: cancel, release: make(chan struct{})}
				var handle interface{ Restore(context.Context) error }
				var err error
				var restored func() bool
				switch name {
				case "refusal":
					fs, ctr := refusalFilesystem(t)
					delay.Container = ctr
					testhelper.TestSetControlPlane(fs.Cluster(), delay)
					handle, err = overrideRefusal(ctx, fs.Core)
					restored = func() bool { return !*ctr.refused }
				case "timeouts":
					fs, ctr := sessionFilesystem(t)
					delay.Container = ctr
					testhelper.TestSetControlPlane(fs.Cluster(), delay)
					handle, err = overrideTimeouts(ctx, fs.Core, Limits{Timeout: 30 * time.Second, Autoclose: time.Minute})
					restored = func() bool { return ctr.timeout == 60 && ctr.autoclose == 300 }
				case "features":
					fs, ctr := featuresFilesystem(t)
					delay.Container = ctr
					testhelper.TestSetControlPlane(fs.Cluster(), delay)
					handle, err = overrideRequiredFeatures(ctx, fs.Core, []string{"metric_collect"})
					restored = func() bool { return ctr.required[14] == "" }
				}
				if !errors.Is(err, context.Canceled) {
					close(delay.release)
					t.Fatalf("apply: %v", err)
				}
				done := make(chan error, 1)
				go func() { done <- handle.Restore(t.Context()) }()
				synctest.Wait()
				select {
				case err := <-done:
					close(delay.release)
					t.Fatalf("Restore returned before write: %v", err)
				default:
				}
				close(delay.release)
				if err := <-done; err != nil || !restored() {
					t.Fatalf("late mutation not restored: %v", err)
				}
			})
		})
	}
}
