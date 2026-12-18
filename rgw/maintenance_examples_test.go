package rgw_test

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

// A lost reply can leave the replacement active. Arrange restoration
// before checking the error, and remove the role only after it succeeds.
func ExampleRole_OverridePolicy() {
	exercise := func(ctx context.Context, role *rgw.Role, checkAccess func() error) (err error) {
		change, err := role.OverridePolicy(ctx, rgw.RolePolicy{Name: "read", Document: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::data/other"]}]}`})
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			err = errors.Join(err, change.Restore(cleanup))
		}()
		if err != nil {
			return err
		}
		return checkAccess()
	}
	_ = exercise
}

// Idle shards alone do not establish completion. A request can still be
// queued, and a replacement bucket can have the requested shard count.
func ExampleUser_BucketReshard() {
	ready := func(ctx context.Context, user *rgw.User, id rgw.BucketIdentity) (bool, error) {
		state, err := user.BucketReshard(ctx, id.Name)
		if err != nil {
			return false, err
		}
		if !state.Stable || state.Before.Identity != id || state.Queued || !state.QueueComplete || *state.After.NumShards != 17 {
			return false, nil
		}
		for _, status := range state.ShardStates {
			if status != "not-resharding" {
				return false, nil
			}
		}
		return true, nil
	}
	_ = ready
}
