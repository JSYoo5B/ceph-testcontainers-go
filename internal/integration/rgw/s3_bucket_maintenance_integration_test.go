package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/testcontainers/testcontainers-go"
)

// Public composition for caller-created S3 buckets. It keeps the actual bucket
// identity before scoped Admin mutations; this is not a general adoption API.
func TestRGWBucketMaintenance(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		host, network := mode.Host, mode.Name
		t.Run(network, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
			defer cancel()
			opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, _ := harness.NewServiceCluster(t, opts...)
			// Keep the owned queue under this recipe's explicit process step.
			// Otherwise the native background worker can consume it first.
			reshardConfig, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "client.admin", Name: "rgw_dynamic_resharding", Value: "false"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
				defer stop()
				if err := reshardConfig.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
			gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
			if err != nil {
				t.Fatal(err)
			}
			user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tc-maintenance"})
			if err != nil {
				t.Fatal(err)
			}
			access, secret, err := user.CreationKey().Credentials()
			if err != nil {
				t.Fatal(err)
			}
			endpoint, err := gateway.S3Endpoint(ctx)
			if err != nil {
				t.Fatal(err)
			}
			client := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 15 * time.Second}}
			// Each native command has its own bound: one that hangs fails
			// there, and not at the end of this subtest's whole context.
			admin := func(args ...string) []byte {
				t.Helper()
				return rgwRequireAdminStep(t, ctx, cluster, gateway, args...)
			}
			const limited, outside = "tc-maintenance-limited", "tc-maintenance-outside"
			for _, bucket := range []string{limited, outside} {
				client.Request(t, ctx, http.MethodPut, "/"+bucket, nil, http.StatusOK)
			}
			readBucket := func(bucket string) rgwMaintenanceBucket {
				t.Helper()
				var state rgwMaintenanceBucket
				data := admin("bucket", "stats", "--bucket", bucket)
				if err := json.Unmarshal(data, &state); err != nil || state.ID == "" || state.Owner != user.ID() || state.Bucket != bucket {
					t.Fatalf("native owned bucket identity: %s %v", data, err)
				}
				return state
			}
			prior := readBucket(limited)
			otherPrior := readBucket(outside)
			// Quota is for this particular bucket, independent of the user's
			// default bucket policy. Native cache configuration stays unchanged.
			admin("quota", "set", "--quota-scope", "bucket", "--bucket", limited, "--max-objects", "1", "--max-size", "2097152")
			configured := readBucket(limited)
			sample, err := user.BucketStats(ctx, limited)
			if err != nil || sample.Identity.ID != prior.ID || sample.Quota == nil || sample.Quota.Enabled || sample.Quota.MaxObjects != 1 || sample.PlacementRule == nil || sample.NumShards == nil || *sample.NumShards != uint64(prior.Shards) {
				t.Fatal("configured bucket observation", sample, err)
			}
			handle, err := user.OverrideBucketQuota(ctx, sample.Identity, rgw.Quota{Enabled: true, MaxObjects: 1, MaxSizeBytes: 4 << 20})
			t.Cleanup(func() {
				cleanup, done := context.WithTimeout(context.Background(), time.Minute)
				defer done()
				if err := handle.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := user.OverrideBucketQuota(ctx, sample.Identity, *sample.Quota); err == nil {
				t.Fatal("accepted concurrent override")
			}
			state := readBucket(limited)
			if state.ID != prior.ID || !state.Quota.Enabled || state.Quota.MaxObjects != 1 || state.Quota.MaxSize != 4<<20 {
				t.Fatalf("individual bucket quota: %+v", state)
			}
			if readBucket(outside).Quota != otherPrior.Quota {
				t.Fatal("individual quota changed another bucket")
			}
			payload := bytes.Repeat([]byte("bucket maintenance durable bytes\n"), 2048)
			client.Request(t, ctx, http.MethodPut, "/"+limited+"/kept", payload, http.StatusOK)
			admin("user", "stats", "--uid", user.ID(), "--sync-stats")
			deadline := time.Now().Add(2 * time.Minute)
			for {
				code, body, _ := rgwMaintenanceRequest(t, ctx, client, http.MethodPut, "/"+limited+"/rejected", []byte("over quota"))
				if code == http.StatusForbidden {
					if !bytes.Contains(body, []byte("<Code>QuotaExceeded</Code>")) {
						t.Fatalf("quota rejected for unrelated reason: %s", body)
					}
					break
				}
				if code != http.StatusOK {
					t.Fatalf("quota probe unexpected status %d: %s", code, body)
				}
				client.Request(t, ctx, http.MethodDelete, "/"+limited+"/rejected", nil, http.StatusNoContent)
				if time.Now().After(deadline) {
					t.Fatal("native individual quota never enforced")
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Second):
				}
			}
			client.Request(t, ctx, http.MethodGet, "/"+limited+"/rejected", nil, http.StatusNotFound)
			for _, key := range []string{"unaffected-a", "unaffected-b"} {
				client.Request(t, ctx, http.MethodPut, "/"+outside+"/"+key, payload, http.StatusOK)
			}
			one := expect.BucketAccounting{Baseline: sample.Identity, Category: rgw.BucketCategoryObjects, Objects: 1, SizeBytes: uint64(len(payload))}
			waitBucketAccounting(t, ctx, user, one)
			sibling, err := user.BucketStats(ctx, outside)
			if err != nil {
				t.Fatal(err)
			}
			requireOtherBucket(t, one, sibling, expect.BucketAccountingMismatchBucket)
			waitBucketAccounting(t, ctx, user, expect.BucketAccounting{Baseline: sibling.Identity, Category: rgw.BucketCategoryObjects, Objects: 2, SizeBytes: 2 * uint64(len(payload))})
			if err := handle.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			if state = readBucket(limited); state.ID != prior.ID || state.Quota != configured.Quota {
				t.Fatal("quota did not restore admission")
			}
			deadline = time.Now().Add(time.Minute)
			for {
				code, body, _ := rgwMaintenanceRequest(t, ctx, client, http.MethodPut, "/"+limited+"/after-disable", payload)
				if code == http.StatusOK {
					break
				}
				if code != http.StatusForbidden || !bytes.Contains(body, []byte("<Code>QuotaExceeded</Code>")) || time.Now().After(deadline) {
					t.Fatalf("restored write failed: %d", code)
				}
				time.Sleep(time.Second)
			}
			// Queue -> process -> native status. The test owns a fresh cluster;
			// process handles its whole queue, which contains only this task.
			const shards = 17
			if prior.Shards >= shards {
				t.Fatalf("fixture cannot prove shard increase from %d to %d", prior.Shards, shards)
			}
			admin("reshard", "add", "--bucket", limited, "--num-shards", strconv.Itoa(shards))
			observe := func(name string, queued bool, count int) rgw.BucketReshardState {
				t.Helper()
				r, err := user.BucketReshard(ctx, name)
				if err != nil || !r.Stable || !r.QueueComplete || r.Queued != queued || len(r.ShardStates) != count {
					t.Fatalf("reshard observation %s stable=%t complete=%t queued=%t rows=%d: %v", name, r.Stable, r.QueueComplete, r.Queued, len(r.ShardStates), err)
				}
				return r
			}
			pending := observe(limited, true, int(prior.Shards))
			if pending.Before.Identity != sample.Identity {
				t.Fatal("queued instance changed")
			}
			observe(outside, false, int(otherPrior.Shards))
			queue := admin("reshard", "list")
			if !bytes.Contains(queue, []byte(limited)) {
				t.Fatalf("owned bucket missing native queue: %s", queue)
			}
			admin("reshard", "process")
			completed := observe(limited, false, shards)
			for _, row := range completed.ShardStates {
				if row != "not-resharding" {
					t.Fatal("non-idle shard after processing")
				}
			}
			client.Request(t, ctx, http.MethodPut, "/"+limited+"/post-reshard", payload, http.StatusOK)
			state = readBucket(limited)
			if state.Shards != shards || state.Quota.Enabled || state.Quota.MaxObjects != 1 {
				t.Fatalf("reshard did not preserve quota: %+v", state)
			}
			var statuses []struct {
				State string `json:"reshard_status"`
			}
			status := admin("reshard", "status", "--bucket", limited)
			if err := json.Unmarshal(status, &statuses); err != nil || len(statuses) != shards {
				t.Fatalf("native shard readiness: %s %v", status, err)
			}
			for _, shard := range statuses {
				if shard.State != "not-resharding" {
					t.Fatalf("native shard still active: %s", status)
				}
			}
			if queue = admin("reshard", "list"); bytes.Contains(queue, []byte(limited)) {
				t.Fatalf("native queue not completed: %s", queue)
			}
			if other := readBucket(outside); other.ID != otherPrior.ID || other.Shards != otherPrior.Shards || other.Quota != otherPrior.Quota {
				t.Fatal("reshard changed another bucket")
			}
			for _, site := range []struct {
				bucket string
				keys   []string
			}{{limited, []string{"kept", "after-disable", "post-reshard"}}, {outside, []string{"unaffected-a", "unaffected-b"}}} {
				keys := client.ListKeys(t, ctx, "/"+site.bucket)
				if len(keys) != len(site.keys) {
					t.Fatalf("reshard listing lost or added entries: %v", keys)
				}
				for _, key := range site.keys {
					path := "/" + site.bucket + "/" + key
					if actual := client.Request(t, ctx, http.MethodGet, path, nil, http.StatusOK); !bytes.Equal(actual, payload) {
						t.Fatal("reshard changed S3 bytes")
					}
					client.Request(t, ctx, http.MethodDelete, path, nil, http.StatusNoContent)
				}
				client.Request(t, ctx, http.MethodDelete, "/"+site.bucket, nil, http.StatusNoContent)
			}
			client.Request(t, ctx, http.MethodPut, "/"+limited, nil, http.StatusOK)
			recreated, err := user.BucketStats(ctx, limited)
			if err != nil || recreated.Identity.ID == sample.Identity.ID {
				t.Fatal("missing new bucket instance", err)
			}
			client.Request(t, ctx, http.MethodPut, "/"+limited+"/kept", payload, http.StatusOK)
			again := one
			again.Baseline = recreated.Identity
			// The new instance holds what the first one held.
			requireOtherBucket(t, one, waitBucketAccounting(t, ctx, user, again), expect.BucketAccountingMismatchInstance)
			client.Request(t, ctx, http.MethodDelete, "/"+limited+"/kept", nil, http.StatusNoContent)
			again.Objects, again.SizeBytes = 0, 0
			waitBucketAccounting(t, ctx, user, again)
			replacement, err := user.BucketReshard(ctx, limited)
			if err != nil || !replacement.Stable || replacement.Before.Identity != recreated.Identity || replacement.Before.Identity.ID == completed.After.Identity.ID {
				t.Fatal("reshard read did not follow the recreated instance", err)
			}
			if _, err := user.OverrideBucketQuota(ctx, sample.Identity, *sample.Quota); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("accepted stale identity (want invalid request, got %v)", err)
			}
			checkTenantBucketQuota(t, ctx, gateway, client, limited, user, recreated)
			other, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tc-other-owner"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := other.BucketStats(ctx, limited); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("accepted unrelated owner (want invalid request, got %v)", err)
			}
			if err := other.Remove(ctx); err != nil {
				t.Fatal(err)
			}
			client.Request(t, ctx, http.MethodDelete, "/"+limited, nil, http.StatusNoContent)
			if err := user.Remove(ctx); err != nil {
				t.Fatal(err)
			}
			t.Logf("native individual quota denied excess object and preserved sibling bucket; Restore reinstated the original policy and writes succeeded; queued reshard %d→%d completed with all shard statuses idle, five payloads/listings/policies preserved, owned S3 cleanup", prior.Shards, shards)
		})
	}
}

// The same S3 name in two tenants must select two distinct policies.
func checkTenantBucketQuota(t *testing.T, ctx context.Context, gateway *rgw.Gateway, client harness.S3HTTPClient, name string, original *rgw.User, baseline rgw.BucketStats) {
	t.Helper()
	u, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tc-maintenance", Tenant: "team"})
	if err != nil {
		t.Fatal(err)
	}
	client.AccessKey, client.SecretKey, err = u.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	client.Request(t, ctx, http.MethodPut, "/"+name, nil, http.StatusOK)
	before, err := u.BucketStats(ctx, name)
	if err != nil || before.Identity.Tenant != "team" || before.Identity.ID == baseline.Identity.ID || before.Quota == nil {
		t.Fatalf("tenant bucket: %+v, %v", before, err)
	}
	payload := []byte("one object of the tenant's bucket\n")
	client.Request(t, ctx, http.MethodPut, "/"+name+"/kept", payload, http.StatusOK)
	want := expect.BucketAccounting{Baseline: before.Identity, Category: rgw.BucketCategoryObjects, Objects: 1, SizeBytes: uint64(len(payload))}
	held := waitBucketAccounting(t, ctx, u, want)
	want.Baseline = baseline.Identity
	requireOtherBucket(t, want, held, expect.BucketAccountingMismatchTenant)
	if got := client.Request(t, ctx, http.MethodGet, "/"+name+"/kept", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("tenant object changed")
	}
	client.Request(t, ctx, http.MethodDelete, "/"+name+"/kept", nil, http.StatusNoContent)
	h, err := u.OverrideBucketQuota(ctx, before.Identity, rgw.Quota{Enabled: true, MaxObjects: 2, MaxSizeBytes: -1})
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := h.Restore(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := original.BucketStats(ctx, name)
	if err != nil || unchanged.Identity != baseline.Identity || unchanged.Quota == nil || baseline.Quota == nil || *unchanged.Quota != *baseline.Quota {
		t.Fatal("default tenant policy changed", err)
	}
	if err := h.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	restored, err := u.BucketStats(ctx, name)
	if err != nil || restored.Quota == nil || *restored.Quota != *before.Quota {
		t.Fatal("tenant policy not restored", err)
	}
	client.Request(t, ctx, http.MethodDelete, "/"+name, nil, http.StatusNoContent)
	if err := u.Remove(ctx); err != nil {
		t.Fatal(err)
	}
}
