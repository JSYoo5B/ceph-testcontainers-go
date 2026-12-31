package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
)

// Bucket metadata still replicates globally, but this policy enables object
// data only for one bucket/prefix and only from source to destination.
func TestMultiClusterRGWSelectivePolicy(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 14*time.Minute)
	defer cancel()
	link, sourceS3, destinationS3 := newRGWScenario(t, ctx, "tc-selective-policy")
	permission, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "selective", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := permission.CreateFlow(ctx, multisite.SyncFlowConfig{SourceZone: "source", DestinationZone: "destination"}); err != nil {
		t.Fatal(err)
	}
	if err := permission.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "bucket-allowance", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	// Publish only this owned policy and reload both gateways before writes,
	// so the original all-bucket policy cannot race this scenario's data.
	if err := permission.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	sourceS3.Endpoint, err = link.Source.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	destinationS3.Endpoint, err = link.Destination.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitRGWScenarioResponse(t, ctx, sourceS3, http.MethodGet, "/", http.StatusOK)
	waitRGWScenarioResponse(t, ctx, destinationS3, http.MethodGet, "/", http.StatusOK)
	const selected, localOnly = "/tc-policy-selected", "/tc-policy-local-only"
	sourceS3.Request(t, ctx, http.MethodPut, selected, nil, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, localOnly, nil, http.StatusOK)
	bucket, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: strings.TrimPrefix(selected, "/")}, multisite.SyncGroupConfig{ID: "selected-prefix", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "prefix", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "published/"}); err != nil {
		t.Fatal(err)
	}
	if err := bucket.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	waitRGWScenarioBucketPolicyImport(t, ctx, link, bucket)
	payload := bytes.Repeat([]byte("selected RGW policy object\n"), 1024)
	for _, path := range []string{selected + "/published/selected", selected + "/private/excluded", localOnly + "/published/excluded"} {
		sourceS3.Request(t, ctx, http.MethodPut, path, payload, http.StatusOK)
		if got := sourceS3.Request(t, ctx, http.MethodGet, path, nil, http.StatusOK); !bytes.Equal(got, payload) {
			t.Fatalf("source fixture changed at %s", path)
		}
	}
	waitMultisiteObject(t, ctx, destinationS3, selected+"/published/selected", http.StatusOK, payload)
	waitRGWScenarioResponse(t, ctx, destinationS3, http.MethodHead, localOnly, http.StatusOK)
	// A secondary object write is valid, but the directional flow excludes
	// its return path. Test that independently from prefix/bucket selection.
	destinationS3.Request(t, ctx, http.MethodPut, selected+"/published/reverse-excluded", payload, http.StatusOK)
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second,
		harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/private/excluded"},
		harness.RGWAbsentObject{Client: destinationS3, Path: localOnly + "/published/excluded"},
		harness.RGWAbsentObject{Client: sourceS3, Path: selected + "/published/reverse-excluded"},
	)
	t.Log("selective policy: enabled bucket/prefix replicated; another prefix, another bucket and the reverse direction stayed absent during a 35-second observation window")

	// Bucket policy changes are dynamic and do not need a period commit.
	// Verify new writes after the change, without asserting historical
	// backfill or deletion of objects previously selected by the old prefix.
	if err := bucket.SetPipePrefix(ctx, "prefix", "reports/"); err != nil {
		t.Fatal(err)
	}
	waitRGWScenarioBucketPolicyImport(t, ctx, link, bucket)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/reports/after-policy-change", payload, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/published/after-policy-change", payload, http.StatusOK)
	waitMultisiteObject(t, ctx, destinationS3, selected+"/reports/after-policy-change", http.StatusOK, payload)
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/published/after-policy-change"})
	sourceS3.Request(t, ctx, http.MethodDelete, selected+"/reports/after-policy-change", nil, http.StatusNoContent)
	waitMultisiteObject(t, ctx, destinationS3, selected+"/reports/after-policy-change", http.StatusNotFound, nil)
	if got := destinationS3.Request(t, ctx, http.MethodGet, selected+"/published/selected", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("changing a policy unexpectedly changed the already replicated object")
	}
	t.Log("live prefix update selected the new reports/ write, excluded a new published/ write, propagated a selected deletion and retained the old copied object")

	// Remove one of two pipes with disjoint prefixes. Only its prefix stops
	// replicating. Priority is checked as stored policy, because it does not
	// reliably choose between overlapping pipes.
	if got := rgwNativePipePriorities(t, ctx, link.Source, bucket.ID(), selected); !maps.Equal(got, map[string]int{"prefix": 0}) {
		t.Fatalf("native pipe priorities before the second pipe = %v", got)
	}
	if err := bucket.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "drafts", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "drafts/", Priority: 7}); err != nil {
		t.Fatal(err)
	}
	if got := rgwNativePipePriorities(t, ctx, link.Source, bucket.ID(), selected); !maps.Equal(got, map[string]int{"prefix": 0, "drafts": 7}) {
		t.Fatalf("native pipe priorities with the second pipe = %v", got)
	}
	waitRGWScenarioBucketPolicyImport(t, ctx, link, bucket)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/drafts/before-removal", payload, http.StatusOK)
	waitMultisiteObject(t, ctx, destinationS3, selected+"/drafts/before-removal", http.StatusOK, payload)
	if err := bucket.RemovePipe(ctx, "drafts"); err != nil {
		t.Fatal(err)
	}
	if got := rgwNativePipePriorities(t, ctx, link.Source, bucket.ID(), selected); !maps.Equal(got, map[string]int{"prefix": 0}) {
		t.Fatalf("native pipe priorities after the removal = %v", got)
	}
	waitRGWScenarioBucketPolicyImport(t, ctx, link, bucket)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/drafts/after-removal", payload, http.StatusOK)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/reports/after-removal", payload, http.StatusOK)
	waitMultisiteObject(t, ctx, destinationS3, selected+"/reports/after-removal", http.StatusOK, payload)
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: destinationS3, Path: selected + "/drafts/after-removal"})
	if got := destinationS3.Request(t, ctx, http.MethodGet, selected+"/drafts/before-removal", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("removing a pipe changed the object it had replicated")
	}
	t.Log("pipe removal excluded a new drafts/ write, kept the reports/ pipe replicating and retained the old copied object")

	// Without a prefix the pipe selects every key of the bucket.
	if err := bucket.SetPipePrefix(ctx, "prefix", ""); err != nil {
		t.Fatal(err)
	}
	waitRGWScenarioBucketPolicyImport(t, ctx, link, bucket)
	sourceS3.Request(t, ctx, http.MethodPut, selected+"/private/after-prefix-removal", payload, http.StatusOK)
	waitMultisiteObject(t, ctx, destinationS3, selected+"/private/after-prefix-removal", http.StatusOK, payload)
}

// rgwNativePipePriorities reads a bucket sync group with radosgw-admin and
// returns the stored priority of each of its pipes by ID.
func rgwNativePipePriorities(t *testing.T, ctx context.Context, gateway *rgw.Gateway, group, bucket string) map[string]int {
	t.Helper()
	var policy struct {
		Pipes []struct {
			ID     string `json:"id"`
			Params struct {
				Priority *int `json:"priority"`
			} `json:"params"`
		} `json:"pipes"`
	}
	raw := harness.RGWBackendAdmin(t, ctx, gateway, "sync", "group", "get", "--group-id", group, "--bucket", strings.TrimPrefix(bucket, "/"))
	if err := json.Unmarshal(raw, &policy); err != nil {
		t.Fatalf("decode sync group %s: %v", group, err)
	}
	priorities := map[string]int{}
	for _, pipe := range policy.Pipes {
		if pipe.Params.Priority == nil {
			t.Fatalf("sync group %s pipe %s stores no priority", group, pipe.ID)
		}
		priorities[pipe.ID] = *pipe.Params.Priority
	}
	return priorities
}
