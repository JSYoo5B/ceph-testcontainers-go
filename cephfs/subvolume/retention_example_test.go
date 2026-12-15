package subvolume_test

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
)

// Keep the owned snapshot handle across removal. A raw removal cannot
// establish the transition for a later clone.
func ExampleSubvolume_RemoveRetainingSnapshots() {
	recoverCopy := func(ctx context.Context, source *subvolume.Subvolume) (*subvolume.Subvolume, error) {
		saved, err := source.CreateSnapshot(ctx, "checkpoint")
		if err != nil {
			return nil, err
		}
		if err := source.RemoveRetainingSnapshots(ctx); err != nil {
			// Inspect the native state before retrying on the same source handle.
			return nil, err
		}
		clone, err := saved.Clone(ctx, subvolume.CloneConfig{Name: "recovered"})
		if err != nil {
			return nil, err
		}
		restored, err := clone.Wait(ctx)
		if err != nil {
			return nil, err
		}
		return restored, saved.Remove(ctx)
	}
	_ = recoverCopy
}

// Register restoration before checking the error. A lost write reply can
// leave a limit active even when OverrideFileQuota returns an error.
func ExampleSubvolume_OverrideFileQuota() {
	exercise := func(ctx context.Context, source *subvolume.Subvolume, runClient func() error) (err error) {
		limit, err := source.OverrideFileQuota(ctx, 10)
		if limit != nil {
			defer func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				err = errors.Join(err, limit.Restore(cleanup))
			}()
		}
		if err != nil {
			return err
		}
		// Wait for the client to see the recursive entry count and quota.
		return runClient()
	}
	_ = exercise
}
