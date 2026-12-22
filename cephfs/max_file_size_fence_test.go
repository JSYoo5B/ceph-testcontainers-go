package cephfs

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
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
