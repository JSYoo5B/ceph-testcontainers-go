package rgw_test

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// With SkipUserCreation the gateway has no default test credentials.
// Create a user before signing requests to its endpoint.
func ExampleRun() {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := context.Background()
	cluster, err := rgw.Run(ctx, image,
		rgw.WithGateways(rgw.Config{Name: "s3", SkipUserCreation: true}),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(cluster); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		panic(err)
	}
	gateways, err := rgw.Gateways(ctx, cluster.Container)
	if err != nil {
		panic(err)
	}
	gateway := gateways[0]
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app"})
	if err != nil {
		panic(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		panic(err)
	}
	// Sign S3 requests to endpoint with user.CreationKey().Credentials().
	_, _ = user, endpoint
}

// SetBucketQuota changes the default for all of the owner's buckets.
// Use the identity observed after the SUT creates its bucket to limit just
// that instance. Keep the restoration handle even if the write fails.
func ExampleUser_OverrideBucketQuota() {
	exercise := func(ctx context.Context, user *rgw.User, name string) error {
		before, err := user.BucketStats(ctx, name)
		if err != nil {
			return err
		}
		change, err := user.OverrideBucketQuota(ctx, before.Identity, rgw.Quota{Enabled: true, MaxObjects: 1, MaxSizeBytes: -1})
		defer func() {
			cleanup, done := context.WithTimeout(context.Background(), time.Minute)
			defer done()
			if err := change.Restore(cleanup); err != nil {
				log.Printf("restore bucket quota: %v", err)
			}
		}()
		if err != nil {
			return err
		}
		// Have the SUT write one object, then check for QuotaExceeded on another.
		after, err := user.BucketStats(ctx, name)
		if err != nil {
			return err
		}
		if after.Identity != before.Identity {
			return errors.New("bucket was replaced")
		}
		if count := after.Usage["rgw.main"].NumObjects; count != nil {
			log.Printf("reported objects: %d", *count)
		}
		return nil
	}
	_ = exercise
}

// A stored setting may not be what the gateway runs with. Read it from the
// process before relying on it, and again after a restart.
func ExampleGateway_EffectiveConfig() {
	check := func(ctx context.Context, gateway *rgw.Gateway) error {
		before, err := gateway.EffectiveConfig(ctx, "rgw_lc_debug_interval")
		if err != nil {
			return err
		}
		if before.Value() != "2" {
			return errors.New("the gateway does not use the short lifecycle day")
		}
		// Exercise the SUT here.
		after, err := gateway.EffectiveConfig(ctx, "rgw_lc_debug_interval")
		if err != nil {
			return err
		}
		if after.ContainerID != before.ContainerID || after.StartedAt != before.StartedAt {
			return errors.New("the gateway restarted during the test")
		}
		return nil
	}
	_ = check
}
