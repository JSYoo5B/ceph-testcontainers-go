# RGW S3

`rgw.Run` starts a cluster with a gateway, or `rgw.Start` adds gateways to an
existing cluster after the test has stored the RGW options it needs. The SUT
gets the gateway's S3 endpoint and the credentials of a user the test created;
the test checks buckets, objects, quotas, usage or pending notifications
afterwards. Accounts are in `rgw/account`, placement targets in
`rgw/placement`, persistent notification queues in `rgw/notification`, and
verdicts on storage counters in `rgw/expect`. Multisite is on
[RGW Multisite](rgw-multisite.md).

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `gateway`, `ms`).

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Choose a scenario

- [S3 and Swift clients, gateway endpoints and TLS](rgw-clients.md)
- [Tenants, accounts, credential rotation and STS](rgw-identity.md)
- [Lifecycle policies and bucket notifications](rgw-events.md)
- [Usage accounting, rate limits and quotas](rgw-limits.md)
- [Encryption and storage placement](rgw-storage.md)

## Helpers

The scenarios share a few helpers:

```go
import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/testcontainers/testcontainers-go"
)

// startCluster starts a cluster without gateways, so that RGW options can be
// applied before a gateway starts.
func startCluster(t *testing.T, opts ...testcontainers.ContainerCustomizer) *ceph.Container {
	t.Helper()
	cluster, err := ceph.Run(t.Context(), cephImage, opts...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	return cluster
}

// applyConfig stores central configuration and restores it at the end of the
// test. Restoring is optional when the cluster is discarded anyway. The handle
// is never nil and stays tracked after a failed write, so the cleanup is
// registered before the error is checked.
func applyConfig(t *testing.T, cluster *ceph.Container, settings ...ceph.ConfigSetting) {
	t.Helper()
	for _, setting := range settings {
		change, err := override.SetConfig(t.Context(), cluster, setting)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := change.Restore(ctx); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func newS3Client(endpoint, region, accessKey, secretKey string) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       region,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		UsePathStyle: true,
	})
}

// userClient builds an S3 client with the key pair that the user's creation
// generated.
func userClient(t *testing.T, endpoint, region string, user *rgw.User) *s3.Client {
	t.Helper()
	accessKey, secretKey, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	return newS3Client(endpoint, region, accessKey, secretKey)
}

// eventually polls check until it returns true or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before the deadline")
		}
		time.Sleep(time.Second)
	}
}
```

RGW runs as `client.admin`, so options go into the `client.admin` section (or
`client`). Apply them before `rgw.Start`: gateways read them when they start.
An alternative for options that never change during a test is
`ceph.WithConfigFile` with a `[client.admin]` section.
