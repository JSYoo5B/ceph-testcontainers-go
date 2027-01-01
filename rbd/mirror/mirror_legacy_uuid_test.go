package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// newLegacySiteHarness is a link whose source client has the rbd of Ceph 17 to
// 19: pool info prints no mirror UUID, and rados reads the value instead.
func newLegacySiteHarness(t *testing.T) (*namespaceImageHarness, *func() (string, error)) {
	t.Helper()
	h := namespaceImageHarnessForReceiver(t, newReceiverHarness(t, "ns-a", "ns-a", 1))
	h.setImages([2]string{"ns-a", "ns-a"}, ModeSnapshot, "0")
	h.m.pair.legacyCLI = map[testcontainers.Container]bool{h.source: true}
	var answer func() (string, error)
	rados := func(args []string) bool { return args[0] == "rados" && slices.Contains(args, "mirror_uuid") }
	policy := func(args []string) nativeRBDMirrorPolicy {
		if slices.Contains(args, "--namespace") {
			return h.source.policies["images/ns-a"]
		}
		return h.source.policies["images"]
	}
	var value string
	h.source.failure = func(args []string) (err error) {
		if rados(args) {
			if value = policy(args).MirrorUUID; answer != nil {
				value, err = answer()
			}
		}
		return err
	}
	old := h.source.output
	h.source.output = func(args []string) (string, bool) {
		switch {
		case rados(args):
			return value, true
		case len(args) > 5 && slices.Equal(args[:4], []string{"rbd", "mirror", "pool", "info"}):
			data, _ := json.Marshal(map[string]any{"mode": h.source.policies[args[4]].Mode, "site_name": h.source.policies[args[4]].SiteName, "peers": h.source.peers})
			return string(data), true
		}
		return old(args)
	}
	return h, &answer
}

func TestLegacyMirrorUUIDReadsSeparateFailuresFromGuards(t *testing.T) {
	failed := errors.New("rados failed")
	waits := []struct {
		name string
		call func(context.Context, *Container) error
	}{
		{"receiver wait", func(ctx context.Context, m *Container) error { _, err := m.WaitReceiverReady(ctx); return err }},
		{"image wait", func(ctx context.Context, m *Container) error {
			_, err := m.WaitReplayReady(ctx, "volume")
			return err
		}},
		{"receiver watch", func(ctx context.Context, m *Container) error {
			w, err := m.WatchReceivers(ctx, ceph.WatchConfig{})
			if err != nil {
				return err
			}
			return w.Stop()
		}},
		{"image watch", func(ctx context.Context, m *Container) error {
			w, err := m.WatchImage(ctx, ceph.WatchConfig{}, "volume")
			if err != nil {
				return err
			}
			return w.Stop()
		}},
	}
	for _, reply := range []struct {
		name, value string
		err         error
		guard       bool
	}{
		{"failed command", "", failed, false},
		{"malformed UUID", "not-a-uuid", nil, true},
		{"empty value", "", nil, true},
		{"nil UUID", uuid.Nil.String(), nil, true},
	} {
		for i, wait := range waits {
			t.Run(reply.name+"/"+wait.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h, answer := newLegacySiteHarness(t)
					reads := 0
					*answer = func() (string, error) {
						reads++
						if reply.err != nil {
							*answer = nil // only the first read fails
						}
						return reply.value, reply.err
					}
					began := time.Now()
					err := wait.call(t.Context(), h.m)
					if reads != 1 {
						t.Fatalf("%d UUID reads before the result: %v", reads, err)
					}
					if reply.guard {
						if !IsObservationGuard(err) || errors.Is(err, context.DeadlineExceeded) || time.Since(began) != 0 {
							t.Fatalf("a final answer was retried for %s: %v", time.Since(began), err)
						}
						return
					}
					// A watch refuses a failed baseline and waits retry it.
					if watch := i >= 2; (err != nil) != watch || IsObservationGuard(err) {
						t.Fatalf("a failed command: %v", err)
					}
				})
			})
		}
	}
}

func TestLegacyMirrorUUIDEndsARunningWatchOnlyWhenMalformed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, answer := newLegacySiteHarness(t)
		w, err := h.m.WatchReceivers(t.Context(), ceph.WatchConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop() }()
		for _, want := range []ceph.WatchEventKind{ceph.WatchBaseline, ceph.WatchGap, ceph.WatchResumed} {
			if event := <-w.Events(); event.Kind != want {
				t.Fatalf("event %+v, want %v", event, want)
			}
			h.change(func() {
				if *answer = nil; want == ceph.WatchBaseline {
					*answer = func() (string, error) { return "", errors.New("rados failed") }
				}
			})
		}
		h.change(func() { *answer = func() (string, error) { return "not-a-uuid", nil } })
		for event := range w.Events() {
			t.Fatalf("event after the malformed UUID: %+v", event)
		}
		if err := w.Stop(); !IsObservationGuard(err) {
			t.Fatalf("the watch ended with %v", err)
		}
	})
}
