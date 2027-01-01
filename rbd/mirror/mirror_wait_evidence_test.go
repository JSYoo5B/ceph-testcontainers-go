package mirror

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

// An ended wait names the last failed read and its site, keeps the category of
// that failure and the context's error, and never shows native output. The
// attempt that the deadline cuts does not replace the failure before it.
func TestEndedWaitsNameTheLastFailedRead(t *testing.T) {
	const private = "private-native-output"
	poolRead := func(args []string) bool { return slices.Contains(args, "osd") && slices.Contains(args, "detail") }
	infoRead := func(args []string) bool { return slices.Equal(args[:2], []string{"rbd", "info"}) }
	statusRead := func(args []string) bool {
		return len(args) > 3 && slices.Equal(args[:4], []string{"rbd", "mirror", "image", "status"})
	}
	receiver := func(ctx context.Context, h *namespaceImageHarness, view *Namespace) error {
		_, err := h.m.WaitReceiverReady(ctx)
		return err
	}
	namespaceReceiver := func(ctx context.Context, h *namespaceImageHarness, view *Namespace) error {
		_, err := view.WaitReceiverReady(ctx)
		return err
	}
	namespaceImage := func(ctx context.Context, h *namespaceImageHarness, view *Namespace) error {
		_, err := view.WaitReplayReady(ctx, "volume")
		return err
	}
	for _, tc := range []struct {
		name   string
		wait   func(context.Context, *namespaceImageHarness, *Namespace) error
		site   string
		fails  func([]string) bool
		want   string
		daemon bool
	}{
		{"receiver/source pool", receiver, "source", poolRead, "source: read RBD mirror pool identity failed", false},
		{"receiver/daemon", receiver, "", nil, "daemon a: read RBD receiving process discovery failed", true},
		{"namespace receiver/destination pool", namespaceReceiver, "destination", poolRead, "destination: read RBD mirror pool identity failed", false},
		{"namespace receiver/daemon", namespaceReceiver, "", nil, "daemon a: read RBD receiving process discovery failed", true},
		{"namespace image/source pool", namespaceImage, "source", poolRead, "source: read RBD mirror pool identity failed", false},
		{"namespace image/source info", namespaceImage, "source", infoRead, "source: read RBD namespace image info failed", false},
		{"namespace image/destination info", namespaceImage, "destination", infoRead, "destination: read RBD namespace image info failed", false},
		{"namespace image/status", namespaceImage, "destination", statusRead, "destination: read RBD namespace image status failed", false},
		{"namespace image/daemon", namespaceImage, "", nil, "daemon a: read RBD receiving process discovery failed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newNamespaceImageHarness(t, 1)
				view := namespaceBindingMustBind(t, h.receiverHarness, "ns-c", "ns-d")
				ctx := clustertest.NewSignalDeadline(t.Context())
				if tc.daemon {
					h.daemons[0].statusErr = errors.New(private)
				} else {
					client := h.source
					if tc.site == "destination" {
						client = h.destination
					}
					client.failure = func(args []string) error {
						if !tc.fails(args) {
							return nil
						}
						return errors.New(private)
					}
				}
				// The wait sleeps after the failed attempt. The next one is cut at
				// its first read.
				var second atomic.Bool
				h.source.hook = func(context.Context, []string) {
					if second.Load() {
						ctx.Expire()
					}
				}
				go func() {
					synctest.Wait()
					second.Store(true)
				}()
				err := tc.wait(ctx, h, view)
				if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ceph.ErrEnvironmentUnavailable) || IsObservationGuard(err) {
					t.Fatalf("lost a cause: %v", err)
				}
				if text := err.Error(); strings.Count(text, tc.want) != 1 || strings.Contains(fmt.Sprintf("%+v", err), private) {
					t.Fatalf("%q does not name %q once", text, tc.want)
				}
				for e := err; e != nil; e = errors.Unwrap(e) {
					if strings.Contains(e.Error(), private) {
						t.Fatal("the chain shows native output")
					}
				}
			})
		})
	}
}

// A read that timed out by itself keeps its text and site but does not make a
// wait that the caller canceled match a deadline.
func TestCanceledReceiverWaitMatchesOnlyItsOwnContextError(t *testing.T) {
	for name, wait := range map[string]func(context.Context, *namespaceImageHarness, *Namespace) error{
		"receiver": func(ctx context.Context, h *namespaceImageHarness, _ *Namespace) error {
			_, err := h.m.WaitReceiverReady(ctx)
			return err
		},
		"namespace receiver": func(ctx context.Context, _ *namespaceImageHarness, view *Namespace) error {
			_, err := view.WaitReceiverReady(ctx)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newNamespaceImageHarness(t, 1)
				view := namespaceBindingMustBind(t, h.receiverHarness, "ns-c", "ns-d")
				h.daemons[0].statusErr = context.DeadlineExceeded
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var second atomic.Bool
				h.source.hook = func(context.Context, []string) {
					if second.Load() {
						cancel()
					}
				}
				go func() {
					synctest.Wait()
					second.Store(true)
				}()
				err := wait(ctx, h, view)
				if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "daemon a: read RBD receiving process discovery failed") {
					t.Fatalf("canceled wait = %v", err)
				}
			})
		})
	}
}

func TestFailedReadsSkipForeignErrors(t *testing.T) {
	ctx := t.Context()
	read := atRBDSite("source", rbdReceiverQuery(ctx, "read policy", errors.New("private")))
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, ""},
		{errors.New("private"), ""},
		{fmt.Errorf("private: %w", read), "source: read policy failed"},
		{errors.Join(read, errors.New("private"), read), "source: read policy failed"},
		{scopedRBDImageError(ctx, scopedRBDImageError(ctx, read)), "source: read policy failed"},
		{scopedRBDImageError(ctx, errors.New("private")), ""},
	} {
		if got := failedRBDReads(tc.err); got != tc.want {
			t.Errorf("failedRBDReads(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
