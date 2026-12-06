package ceph

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestOSDOfflineAdmissionRejectsStaleAndCompetingAttachments(t *testing.T) {
	f := newRetainedFixture(t)
	d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	stale := *d
	if tool, err := stale.OpenOfflineTool(t.Context(), "tool"); tool != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("stale tool = %v, %v", tool, err)
	}
	if tool, err := d.OpenOfflineTool(t.Context(), "  "); tool != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("blank image = %v, %v", tool, err)
	}
	d.offlineTool = &OSDOfflineTool{detached: d, tool: newOfflineStoreTool()}
	if tool, err := d.OpenOfflineTool(t.Context(), "tool"); tool != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("competing tool = %v, %v", tool, err)
	}
	if osd, err := d.Reopen(t.Context()); osd != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("attached reopen = %v, %v", osd, err)
	}
	if f.runs != 0 || d.reopened {
		t.Fatal("an attachment consumed or reopened the store")
	}
}

// An unreachable canceler leaves the same invocation owned and refuses a
// second writer even after the container itself becomes usable again.
func TestOfflineToolRetainsUnconfirmedWriter(t *testing.T) {
	target := newNativeTarget(t, "offline-unconfirmed")
	state, err := target.State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	c := &Container{}
	tool := &offlineStoreTool{cluster: c, container: target, started: state.StartedAt, ready: true}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := tool.run(ctx, waiterCommand(target, "offline-uncertain", time.Minute)); done <- err }()
	target.published(t, "offline-uncertain", "command")
	target.set(func(f *nativeTarget) { f.refuseCancel = true })
	cancel()
	if err := <-done; err == nil {
		t.Fatal("an unconfirmed writer returned success")
	}
	if tool.marker == "" || tool.invocation == nil || c.native.calls.registered() != 1 {
		t.Fatal("the uncertain writer lost its ownership")
	}
	target.set(func(f *nativeTarget) { f.refuseCancel = false })
	if _, err := tool.run(t.Context(), NativeCommand{Argv: []string{"true"}, Timeout: time.Second, MaxStdout: 1024, MaxStderr: 1024}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("another writer was admitted: %v", err)
	}
	if errs := c.native.stopAll(t.Context()); len(errs) != 0 {
		t.Fatal(errs)
	}
}

// The substitute executes the real supervisor against local processes. This
// checks cancellation ownership, not Docker mounting or native Ceph tools.
func TestOfflineToolNativeInvocationCancelsBeforeTopologyCleanup(t *testing.T) {
	target := newNativeTarget(t, "offline-tool")
	state, err := target.State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	c := &Container{}
	tool := &offlineStoreTool{cluster: c, container: target, started: state.StartedAt, ready: true}
	done := make(chan error, 1)
	go func() {
		_, err := tool.run(t.Context(), NativeCommand{Argv: []string{"python3", "-c", "import time; time.sleep(30)"}, Timeout: time.Minute, MaxStdout: 1024, MaxStderr: 1024})
		done <- err
	}()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for c.native.calls.registered() == 0 {
		select {
		case <-deadline.C:
			t.Fatal("offline command never registered")
		case <-time.After(time.Millisecond):
		}
	}
	c.native.cancelAll()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancellation succeeded as a command result")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("native cancellation did not unblock the topology owner")
	}
	if c.native.calls.registered() != 0 {
		t.Fatal("confirmed offline cancellation remained owned")
	}
}
