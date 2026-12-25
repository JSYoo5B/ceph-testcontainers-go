package cephfs

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
)

func TestMaxFileSizeRestoreWaitsForCancelledWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs, ctr := maxFileSizeFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		ctr.afterSet = func() { cancel(); <-release }
		change, err := fs.OverrideMaxFileSize(ctx, MinMaxFileSize)
		if change == nil || !errors.Is(err, context.Canceled) {
			close(release)
			t.Fatalf("apply: %v", err)
		}
		calls := len(ctr.Calls)
		done := make(chan error, 1)
		go func() { done <- change.Restore(t.Context()) }()
		synctest.Wait()
		if len(ctr.Calls) != calls {
			t.Error("Restore read the MDSMap before the write completed")
		}
		close(release)
		if err := <-done; err != nil || ctr.size != 1<<40 {
			t.Fatalf("Restore: size=%d err=%v", ctr.size, err)
		}
	})
}

func TestMaxFileSizeUncertainExitKeepsOwnership(t *testing.T) {
	fs, ctr := maxFileSizeFixture(t)
	ctr.FailReason = "Error ETIMEDOUT: no terminal reply"
	ctr.refused = fmt.Sprintf("fs set fixture max_file_size %d", MinMaxFileSize)
	change, err := fs.OverrideMaxFileSize(t.Context(), MinMaxFileSize)
	if change == nil || !mutation.Uncertain(err) {
		t.Fatalf("apply: %v", err)
	}
	calls := len(ctr.Calls)
	if err := change.Restore(t.Context()); !mutation.Uncertain(err) || len(ctr.Calls) != calls {
		t.Fatalf("read past an uncertain exit: %v", err)
	}
	if next, err := fs.OverrideMaxFileSize(t.Context(), MinMaxFileSize); next != nil || err == nil {
		t.Fatal("lost override ownership")
	}
}
