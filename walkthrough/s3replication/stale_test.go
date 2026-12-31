// Package s3replication reproduces a stale S3 read from a second zone while
// replication between two disposable Ceph clusters is interrupted.
package s3replication

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestStaleRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()

	// Start one Ceph cluster for each zone. The gateways come later.
	oneOSD := ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))
	eastCluster, err := ceph.Run(ctx, image, oneOSD)
	// Register cleanup before checking the error: a failed start can leave
	// containers behind.
	testcontainers.CleanupContainer(t, eastCluster)
	if err != nil {
		t.Fatal(err)
	}
	westCluster, err := ceph.Run(ctx, image, oneOSD)
	testcontainers.CleanupContainer(t, westCluster)
	if err != nil {
		t.Fatal(err)
	}

	// Join them: objects written in east are copied to west.
	zones, err := multisite.Run(ctx, image, multisite.WithConfig(multisite.Config{
		Source: eastCluster, Destination: westCluster,
		SourceZone: "east", DestinationZone: "west",
		// A zone that cannot reach its peer stops renewing its sync leases.
		// Keep them valid for much longer than the interruption below, so
		// that sync continues where it stopped.
		Timing: multisite.TimingProfile{SyncLeasePeriod: 5 * time.Minute},
	}))
	if zones != nil {
		// Cleanups run in reverse order, so this one runs before those of the
		// clusters. The test's context has ended by then.
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			if err := zones.Terminate(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}

	// Create an S3 client for each zone. Both accept the same credentials.
	newClient := func(gateway *rgw.Gateway) *s3.Client {
		endpoint, err := gateway.S3Endpoint(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return s3.New(s3.Options{
			BaseEndpoint: aws.String(endpoint),
			Region:       gateway.Region,
			Credentials:  credentials.NewStaticCredentialsProvider(gateway.AccessKey, gateway.SecretKey, ""),
			UsePathStyle: true, // bucket names have no DNS entries here
		})
	}
	east, west := newClient(zones.Source), newClient(zones.Destination)

	bucket, key := "prices", "disk.txt"
	put := func(client *s3.Client, content []byte) {
		t.Helper()
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(key),
			Body:   bytes.NewReader(content),
		}); err != nil {
			t.Fatal(err)
		}
	}
	get := func(client *s3.Client) ([]byte, error) {
		object, err := client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(key),
		})
		if err != nil {
			return nil, err
		}
		defer object.Body.Close()
		return io.ReadAll(object.Body)
	}
	// waitForWest reads west until it returns want. Until then it accepts only
	// the older content, or a missing object if older is nil.
	waitForWest := func(older, want []byte) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Minute)
		for {
			content, err := get(west)
			var missing *types.NoSuchKey
			switch {
			case err == nil && bytes.Equal(content, want):
				return
			case err != nil && (older != nil || !errors.As(err, &missing)):
				t.Fatal(err)
			case err == nil && (older == nil || !bytes.Equal(content, older)):
				t.Fatalf("west returned %q", content)
			}
			if time.Now().After(deadline) {
				t.Fatalf("west did not return %q in time", want)
			}
			time.Sleep(time.Second)
		}
	}

	// The two versions have the same length, so only their bytes differ.
	v1, v2 := []byte("disk: 100 EUR\n"), []byte("disk: 120 EUR\n")

	// Create the bucket in east. West must know it before the first upload:
	// objects written earlier can stay missing there.
	if _, err := east.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := zones.WaitSyncReady(ctx, "west"); err != nil {
		t.Fatal(err)
	}
	put(east, v1)
	waitForWest(nil, v1)
	t.Logf("both zones have v1: %q", v1)

	// Cut only the link between the zones. Both S3 endpoints keep working.
	link, err := zones.InterruptZoneLink(ctx, "west")
	if link != nil {
		// Restore the link if the test stops early. The handle can need it even
		// when the interruption returned an error.
		defer func() {
			if link == nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			if err := link.Restore(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	if err != nil {
		t.Fatal(err)
	}

	// Upload the new version. East confirms it, and west cannot hear about it.
	put(east, v2)
	content, err := get(east)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, v2) {
		t.Fatalf("east returned %q, want %q", content, v2)
	}

	// ---- Your application code goes here. ----
	// Replace this call with the code you want to test, such as a read that
	// falls back to the second endpoint. Give it west's endpoint, region and
	// credentials.
	content, err = get(west)
	// ------------------------------------------

	// The read succeeds and returns the old content. An error here would be an
	// outage that the application can see, not a stale read.
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, v1) {
		t.Fatalf("west returned %q, want the stale %q", content, v1)
	}
	t.Logf("link down: east returns %q, west still returns %q", v2, content)

	// Restore the link and wait until west has processed east's changes.
	if err := link.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	link = nil
	if _, err := zones.WaitSyncReady(ctx, "west", "east"); err != nil {
		t.Fatal(err)
	}
	// The sync status is about the zone, not about this object, so read it.
	waitForWest(v1, v2)
	t.Logf("link restored: west returns %q", v2)
}
