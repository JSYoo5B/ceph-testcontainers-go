package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"
	"github.com/testcontainers/testcontainers-go"
)

func testRGWUserPlacementPolicy(t *testing.T, options ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, control := harness.NewServiceCluster(t, append(options, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))...)
	for _, pool := range []string{"tc-user-index", "tc-user-extra", "tc-user-standard", "tc-user-ia"} {
		if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rgw", PGNum: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{Name: "placement-user", SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	maxBuckets := 12
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tc-placement-writer", DisplayName: "Placement fixture writer", Email: "writer@example.test", AdminCaps: "users=read", MaxBuckets: &maxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	for _, quota := range []struct {
		set   func(context.Context, rgw.Quota) error
		value rgw.Quota
	}{{user.SetQuota, rgw.Quota{Enabled: true, MaxSizeBytes: 4 << 20, MaxObjects: 20}}, {user.SetBucketQuota, rgw.Quota{Enabled: true, MaxSizeBytes: 2 << 20, MaxObjects: 10}}} {
		if err := quota.set(ctx, quota.value); err != nil {
			t.Fatal(err)
		}
	}
	baseline, err := user.Info(ctx)
	if err != nil || baseline.DefaultPlacement != "" || len(baseline.PlacementTags) != 0 || baseline.Admin || baseline.System {
		t.Fatal("fresh ordinary fixture user had unexpected placement policy")
	}
	access, secret, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 20 * time.Second}}
	const original, granted, selected = "/tc-user-existing", "/tc-user-explicit-grant", "/tc-user-default-ia"
	oldPayload := []byte("original default bucket must retain its placement and object")
	client.Request(t, ctx, http.MethodPut, original, nil, http.StatusOK)
	client.Request(t, ctx, http.MethodPut, original+"/original", oldPayload, http.StatusOK)
	target := harness.CreateSeparateHeadPlacement(t, ctx, cluster, gateway, placement.Config{Name: "tc-user-tiered", IndexPool: "tc-user-index", DataExtraPool: "tc-user-extra", Tags: []string{"premium"},
		StorageClasses: []placement.StorageClass{{Name: "STANDARD", DataPool: "tc-user-standard"}, {Name: "STANDARD_IA", DataPool: "tc-user-ia"}}})
	if err := target.Apply(ctx, gateway); err != nil {
		t.Fatal(err)
	}
	client.Endpoint, err = gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if actual := rgwFixtureWaitStatus(t, ctx, client, original+"/original", http.StatusOK); !bytes.Equal(actual, oldPayload) {
		t.Fatal("activating fresh restricted target changed an existing object")
	}
	location, targetName := target.LocationConstraint, target.Name
	createBody := []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>` + location + `</LocationConstraint></CreateBucketConfiguration>`)
	harness.RequireRGWUserPlacementDenied(t, client.Request(t, ctx, http.MethodPut, "/tc-user-no-tag", createBody, http.StatusForbidden))
	var nativeFailure *ceph.NativeFailure
	if _, err := gateway.Admin(ctx, "bucket", "stats", "--bucket", "tc-user-no-tag"); !errors.As(err, &nativeFailure) {
		t.Fatalf("denied creation left a native bucket (want native failure, got %v)", err)
	}
	// Public descriptor fields cannot redirect this owned native operation.
	target.Name, target.ZoneID = "caller-mutated", "caller-mutated"
	if err := target.SetUserDefault(ctx, user, placement.UserDefault{Tags: []string{"premium"}}); err != nil {
		t.Fatal(err)
	}
	createSource := rgwBindCreateSource(t, ctx, gateway, rgwPlacementReplicaBounds.Inspect, nil)
	rgwPlacementWaitCreateBucketFrom(t, ctx, client, createSource, granted, createBody, nil)
	requireRGWUserBucketPlacement(t, ctx, gateway, granted, targetName)
	if err := target.SetUserDefault(ctx, user, placement.UserDefault{StorageClass: "STANDARD_IA"}); err != nil {
		t.Fatal(err)
	}
	info, err := user.Info(ctx)
	if err != nil || info.DefaultPlacement != targetName || info.DefaultStorageClass != "STANDARD_IA" || !slices.Equal(info.PlacementTags, []string{"premium"}) {
		t.Fatal("user default target/class or preserved tag grant did not read back")
	}
	requireRGWUserPlacementUnrelatedPolicy(t, baseline, info)
	// No LocationConstraint and no x-amz-storage-class: the server-side user
	// defaults must select both the target and STANDARD_IA.
	rgwPlacementWaitCreateBucketFrom(t, ctx, client, createSource, selected, nil, nil)
	requireRGWUserBucketPlacement(t, ctx, gateway, selected, targetName+"/STANDARD_IA")
	classPayload := bytes.Repeat([]byte("user-default-storage-class-native-pool\n"), 3072)
	client.Request(t, ctx, http.MethodPut, selected+"/default-class", classPayload, http.StatusOK)
	if actual := client.Request(t, ctx, http.MethodGet, selected+"/default-class", nil, http.StatusOK); !bytes.Equal(actual, classPayload) {
		t.Fatal("user-default STANDARD_IA object bytes changed")
	}
	standardPayload := bytes.Repeat([]byte("explicit-header-overrides-user-default\n"), 2048)
	rgwPlacementRequest(t, ctx, client, http.MethodPut, selected+"/explicit-standard", standardPayload, "STANDARD", http.StatusOK)
	var listing struct {
		Contents []struct{ Key, StorageClass string } `xml:"Contents"`
	}
	if err := xml.Unmarshal(client.Request(t, ctx, http.MethodGet, selected+"?list-type=2", nil, http.StatusOK), &listing); err != nil || len(listing.Contents) != 2 {
		t.Fatal("class fixture object listing is incomplete")
	}
	wantClass := map[string]string{"default-class": "STANDARD_IA", "explicit-standard": "STANDARD"}
	for _, object := range listing.Contents {
		if object.StorageClass != wantClass[object.Key] {
			t.Fatalf("S3 object %q reports class %q", object.Key, object.StorageClass)
		}
	}
	harness.RGWPlacementPoolPayload(t, ctx, control, "tc-user-ia", "user-default STANDARD_IA", classPayload)
	harness.RGWPlacementPoolPayload(t, ctx, control, "tc-user-standard", "explicit STANDARD", standardPayload)
	// Both previously created buckets retain their creation-time placement,
	// even after the user's default class changes.
	requireRGWUserBucketPlacement(t, ctx, gateway, original, "default-placement")
	requireRGWUserBucketPlacement(t, ctx, gateway, granted, targetName)
	if err := target.SetUserDefault(ctx, user, placement.UserDefault{StorageClass: "STANDARD_IA", Tags: []string{"revoked"}}); err != nil {
		t.Fatal(err)
	}
	info, err = user.Info(ctx)
	if err != nil || !slices.Equal(info.PlacementTags, []string{"revoked"}) {
		t.Fatal("matching placement grant survived nonmatching tag replacement")
	}
	requireRGWUserPlacementUnrelatedPolicy(t, baseline, info)
	// Native user metadata caches may lag the authoritative policy readback.
	// Probe fresh empty buckets, removing any transiently allowed creation,
	// until requests observe the new denial. Existing bucket data is retained.
	rgwUserPlacementWaitCreationDenied(t, ctx, client, createBody)
	for _, object := range []struct {
		path    string
		payload []byte
	}{{original + "/original", oldPayload}, {selected + "/default-class", classPayload}, {selected + "/explicit-standard", standardPayload}} {
		if actual := client.Request(t, ctx, http.MethodGet, object.path, nil, http.StatusOK); !bytes.Equal(actual, object.payload) {
			t.Fatal("placement permission revocation changed existing object access or bytes")
		}
		client.Request(t, ctx, http.MethodDelete, object.path, nil, http.StatusNoContent)
	}
	for _, bucket := range []string{original, granted, selected} {
		client.Request(t, ctx, http.MethodDelete, bucket, nil, http.StatusNoContent)
	}
	if err := user.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("fresh target tags denied ungranted creation; grant allowed explicit location; user defaults selected STANDARD_IA without S3 selectors and exact native pool payload; explicit STANDARD override worked; prior buckets stayed immutable; revoke denied new buckets while existing objects/credentials remained usable and unrelated user policy stayed intact")
}

func requireRGWUserBucketPlacement(t *testing.T, ctx context.Context, gateway *rgw.Gateway, bucket, expected string) {
	t.Helper()
	name := strings.TrimPrefix(bucket, "/")
	args := []string{"bucket", "stats", "--bucket", name}
	data, err := gateway.Admin(ctx, args...)
	var stats struct {
		PlacementRule string `json:"placement_rule"`
	}
	if err != nil || json.Unmarshal(data, &stats) != nil || stats.PlacementRule != expected {
		t.Fatalf("bucket %s placement=%q expected=%q error=%v; argv: radosgw-admin --format json %s; %s",
			bucket, stats.PlacementRule, expected, err, strings.Join(args, " "), rgwUserPlacementFailureContext(ctx, gateway, name))
	}
}

// rgwUserPlacementFailureContext records, after a failed placement read,
// which gateway container generation was running and what the bucket's
// retained entrypoint and instance metadata say. It never repeats the failed
// read and never decides the assertion.
func rgwUserPlacementFailureContext(ctx context.Context, gateway *rgw.Gateway, bucket string) string {
	var parts []string
	if inspect, err := gateway.Inspect(ctx); err != nil {
		parts = append(parts, fmt.Sprintf("gateway inspect error=%v", err))
	} else {
		parts = append(parts, fmt.Sprintf("gateway container=%.12s status=%s started=%s restarts=%d pid=%d",
			inspect.ID, inspect.State.Status, inspect.State.StartedAt, inspect.RestartCount, inspect.State.Pid))
	}
	entry, err := gateway.Admin(ctx, "metadata", "get", "bucket:"+bucket)
	var entrypoint struct {
		Data struct {
			Bucket struct {
				BucketID string `json:"bucket_id"`
			} `json:"bucket"`
			CreationTime string `json:"creation_time"`
		} `json:"data"`
	}
	if err != nil || json.Unmarshal(entry, &entrypoint) != nil || entrypoint.Data.Bucket.BucketID == "" {
		return strings.Join(append(parts, fmt.Sprintf("bucket entrypoint unreadable error=%v", err)), "; ")
	}
	parts = append(parts, fmt.Sprintf("bucket entrypoint id=%s created=%s", entrypoint.Data.Bucket.BucketID, entrypoint.Data.CreationTime))
	instance, err := gateway.Admin(ctx, "metadata", "get", "bucket.instance:"+bucket+":"+entrypoint.Data.Bucket.BucketID)
	var info struct {
		Data struct {
			BucketInfo struct {
				PlacementRule json.RawMessage `json:"placement_rule"`
			} `json:"bucket_info"`
		} `json:"data"`
	}
	if err != nil || json.Unmarshal(instance, &info) != nil {
		return strings.Join(append(parts, fmt.Sprintf("bucket instance unreadable error=%v", err)), "; ")
	}
	return strings.Join(append(parts, fmt.Sprintf("bucket instance placement_rule=%s", info.Data.BucketInfo.PlacementRule)), "; ")
}

func requireRGWUserPlacementUnrelatedPolicy(t *testing.T, before, after rgw.UserInfo) {
	t.Helper()
	after.DefaultPlacement, after.DefaultStorageClass, after.PlacementTags = before.DefaultPlacement, before.DefaultStorageClass, before.PlacementTags
	if !reflect.DeepEqual(before, after) {
		t.Fatal("changing user placement changed unrelated user identity, caps, quotas or flags")
	}
}

func rgwUserPlacementWaitCreationDenied(t *testing.T, parent context.Context, client harness.S3HTTPClient, location []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	for attempt := 0; ; attempt++ {
		bucket := fmt.Sprintf("/tc-user-revoke-observation-%d", attempt)
		body := location
		if attempt%2 == 0 {
			body = nil // implicitly selected user default is also restricted
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, client.Endpoint+bucket, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		client.Sign(req, body, time.Now().UTC())
		response, err := client.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			t.Fatal(readErr)
		}
		if response.StatusCode == http.StatusForbidden {
			harness.RequireRGWUserPlacementDenied(t, data)
			for i, body := range [][]byte{nil, location} {
				harness.RequireRGWUserPlacementDenied(t, client.Request(t, ctx, http.MethodPut, fmt.Sprintf("/tc-user-revoke-confirm-%d", i), body, http.StatusForbidden))
			}
			t.Logf("new bucket requests observed revoked placement permission after %d transient cache grants", attempt)
			return
		}
		if response.StatusCode != http.StatusOK {
			t.Fatalf("revoked placement returned unexpected HTTP %d", response.StatusCode)
		}
		client.Request(t, ctx, http.MethodDelete, bucket, nil, http.StatusNoContent)
		select {
		case <-ctx.Done():
			t.Fatalf("revoked placement continued to allow new buckets: %v", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}
