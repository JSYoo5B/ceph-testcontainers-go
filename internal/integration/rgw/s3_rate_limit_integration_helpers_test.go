package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// testRGWRateLimitOverride throttles a SUT identity through
// User.OverrideRateLimit, first on one bucket the SUT created and then on the
// user itself, and proves on a real gateway: 503 SlowDown on the selected
// scope, admitted requests in the dimension the policy leaves unlimited, an
// unaffected control scope, refusal of an overlapping override, of an outside
// policy edit and of a bucket the SUT replaced, exact restoration of the prior
// native policy and access again after Restore. On Ceph 19 the user scope is
// refused as unsupported and changes nothing. A Ceph 21 user stores no policy
// until one is set, and ratelimit get then fails with ENOENT: the user's
// metadata proves the absence, and Restore leaves the native default stored.
func testRGWRateLimitOverride(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, append([]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}, opts...)...)
	// One gateway: the budgets are counted per gateway process.
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var users []*rgw.User
	var clients []harness.S3HTTPClient
	for _, id := range []string{"tc-ratelimit-sut", "tc-ratelimit-other"} {
		user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		access, secret, err := user.CreationKey().Credentials()
		if err != nil {
			t.Fatal(err)
		}
		users = append(users, user)
		clients = append(clients, harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 15 * time.Second}})
	}
	sut, other := clients[0], clients[1]
	const limited, control, otherBucket = "tc-ratelimit-limited", "tc-ratelimit-control", "tc-ratelimit-other"
	payload := bytes.Repeat([]byte("rate-limited-object\n"), 512)
	// The SUT creates its own buckets; the fixture only references them.
	for _, bucket := range []struct {
		client harness.S3HTTPClient
		name   string
	}{{sut, limited}, {sut, control}, {other, otherBucket}} {
		bucket.client.Request(t, ctx, http.MethodPut, "/"+bucket.name, nil, http.StatusOK)
		bucket.client.Request(t, ctx, http.MethodPut, "/"+bucket.name+"/kept", payload, http.StatusOK)
	}
	decodePolicy := func(data []byte) map[string]any {
		t.Helper()
		var native map[string]map[string]any
		if json.Unmarshal(data, &native) != nil || len(native) != 1 {
			t.Fatal("decode native rate-limit policy")
		}
		for _, policy := range native {
			return policy
		}
		return nil
	}
	readPolicy := func(args ...string) map[string]any {
		t.Helper()
		return decodePolicy(harness.RGWBackendAdmin(t, ctx, gateway, append([]string{"ratelimit", "get"}, args...)...))
	}
	bucketScope := func(bucket string) []string { return []string{"--ratelimit-scope", "bucket", "--bucket", bucket} }
	userScope := []string{"--ratelimit-scope", "user", "--uid", users[0].ID()}
	equalPolicy := func(a, b map[string]any) bool {
		left, _ := json.Marshal(a)
		right, _ := json.Marshal(b)
		return bytes.Equal(left, right)
	}
	// storesUserPolicy reports whether the SUT user's native metadata lists
	// the attribute that stores its rate-limit policy.
	storesUserPolicy := func() bool {
		t.Helper()
		var metadata struct {
			Data struct {
				UserID string `json:"user_id"`
				Attrs  []struct {
					Key string `json:"key"`
				} `json:"attrs"`
			} `json:"data"`
		}
		if json.Unmarshal(harness.RGWBackendAdmin(t, ctx, gateway, "metadata", "get", "user:"+users[0].ID()), &metadata) != nil ||
			metadata.Data.UserID != users[0].ID() || metadata.Data.Attrs == nil {
			t.Fatal("decode native user metadata")
		}
		for _, attr := range metadata.Data.Attrs {
			if attr.Key == "user.rgw.ratelimit" {
				return true
			}
		}
		return false
	}
	// readUserPolicy reads the SUT user's policy; unset is a Ceph 21 ENOENT
	// (exit 254) for the user, which the metadata confirms as stored nowhere.
	type userPolicy struct {
		unset  bool
		policy map[string]any
	}
	readUserPolicy := func() userPolicy {
		t.Helper()
		data, err := rgwAdminStep(ctx, gateway, append([]string{"ratelimit", "get"}, userScope...)...)
		if err != nil {
			var failure *ceph.NativeFailure
			if !errors.As(err, &failure) || failure.ExitCode != 254 || failure.Errno != "ENOENT" {
				t.Fatalf("RGW backend native ratelimit get: %v", err)
			}
			if storesUserPolicy() {
				t.Fatal("ratelimit get reports ENOENT for a user that stores a policy")
			}
			return userPolicy{unset: true}
		}
		return userPolicy{policy: decodePolicy(data)}
	}
	equalUserPolicy := func(a, b userPolicy) bool { return a.unset == b.unset && equalPolicy(a.policy, b.policy) }
	// A disabled, non-default prior policy, so restoration must put back
	// every field rather than merely disable the override's policy.
	harness.RGWBackendAdmin(t, ctx, gateway, append([]string{"ratelimit", "set", "--max-write-ops", "1000", "--max-read-bytes", "1048576"}, bucketScope(limited)...)...)
	limitedBefore, controlBefore, userBefore := readPolicy(bucketScope(limited)...), readPolicy(bucketScope(control)...), readUserPolicy()
	if limitedBefore["enabled"] != false || limitedBefore["max_write_ops"] != float64(1000) {
		t.Fatalf("prior native bucket policy was not stored: %v", limitedBefore)
	}

	get := func(callCtx context.Context, client harness.S3HTTPClient, bucket string) harness.RGWBackendResponse {
		return harness.RGWBackendSigned(t, callCtx, client, "s3", http.MethodGet, "/"+bucket+"/kept", nil, nil)
	}
	put := func(callCtx context.Context, client harness.S3HTTPClient, bucket string) harness.RGWBackendResponse {
		return harness.RGWBackendSigned(t, callCtx, client, "s3", http.MethodPut, "/"+bucket+"/kept", payload, nil)
	}
	// waitSlowDown polls until the gateway rejects with native 503 SlowDown,
	// checking that every admitted request still did its work.
	waitSlowDown := func(operation string, probe func(context.Context) harness.RGWBackendResponse) {
		t.Helper()
		rgwRecordsWait(t, ctx, operation, func(callCtx context.Context) bool {
			response := probe(callCtx)
			switch {
			case response.Code == http.StatusOK:
				if strings.HasPrefix(response.Operation, http.MethodGet+" ") && !bytes.Equal(response.Body, payload) {
					t.Fatalf("%s: admitted read changed the object", operation)
				}
				return false
			case response.Code == http.StatusServiceUnavailable && rgwRecordsErrorCode(response.Body) == "SlowDown":
				return true
			}
			t.Fatalf("%s: status=%d code=%s, want 200 or 503 SlowDown (body redacted)", operation, response.Code, rgwRecordsErrorCode(response.Body))
			return false
		})
	}
	requireAdmitted := func(operation string, probe func(context.Context) harness.RGWBackendResponse) {
		t.Helper()
		for range 3 {
			response := probe(ctx)
			harness.RGWBackendRequire(t, response, http.StatusOK)
			if strings.HasPrefix(response.Operation, http.MethodGet+" ") && !bytes.Equal(response.Body, payload) {
				t.Fatalf("%s: read changed the object", operation)
			}
		}
	}
	waitAdmitted := func(probe func(context.Context) harness.RGWBackendResponse) {
		t.Helper()
		for range 3 {
			response := harness.RGWBackendWaitStatus(t, ctx, probe, http.StatusOK)
			if strings.HasPrefix(response.Operation, http.MethodGet+" ") && !bytes.Equal(response.Body, payload) {
				t.Fatal("read after Restore changed the object")
			}
		}
	}

	t.Log("bucket scope: reads of one SUT bucket throttled")
	read := rgw.RateLimit{Enabled: true, MaxReadOps: 1}
	change, err := users[0].OverrideRateLimit(ctx, rgw.RateLimitScope{Bucket: limited}, read)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		_ = change.Restore(cleanup)
	})
	if err != nil {
		t.Fatal(err)
	}
	applied := readPolicy(bucketScope(limited)...)
	if applied["enabled"] != true || applied["max_read_ops"] != float64(1) || applied["max_write_ops"] != float64(0) || applied["max_read_bytes"] != float64(0) ||
		!equalPolicy(readPolicy(bucketScope(control)...), controlBefore) || !equalUserPolicy(readUserPolicy(), userBefore) {
		t.Fatalf("native readback of the bucket override: %v", applied)
	}
	waitSlowDown("bucket read SlowDown", func(callCtx context.Context) harness.RGWBackendResponse { return get(callCtx, sut, limited) })
	// Writes to the throttled bucket stay admitted (unlimited dimension), and
	// so do reads of the SUT's control bucket and of another user's bucket.
	requireAdmitted("write to the throttled bucket", func(callCtx context.Context) harness.RGWBackendResponse { return put(callCtx, sut, limited) })
	requireAdmitted("control bucket read", func(callCtx context.Context) harness.RGWBackendResponse { return get(callCtx, sut, control) })
	requireAdmitted("other user read", func(callCtx context.Context) harness.RGWBackendResponse { return get(callCtx, other, otherBucket) })

	second, refusal := users[0].OverrideRateLimit(ctx, rgw.RateLimitScope{Bucket: limited}, rgw.RateLimit{Enabled: true, MaxReadOps: 5})
	if !errors.Is(refusal, ceph.ErrInvalidRequest) || second == nil {
		t.Fatalf("overlapping bucket override: %v", refusal)
	}
	if policy := readPolicy(bucketScope(limited)...); !equalPolicy(policy, applied) {
		t.Fatalf("refused overlap changed the native bucket policy before Restore: %v, want %v", policy, applied)
	}
	if err := second.Restore(ctx); err != nil {
		t.Fatalf("restore refused handle: %v", err)
	}
	if policy := readPolicy(bucketScope(limited)...); !equalPolicy(policy, applied) {
		t.Fatalf("Restore of the refused overlap changed the native bucket policy: %v, want %v", policy, applied)
	}
	// An outside edit is refused instead of overwritten.
	harness.RGWBackendAdmin(t, ctx, gateway, append([]string{"ratelimit", "set", "--max-read-ops", "5"}, bucketScope(limited)...)...)
	if err := change.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Restore after an outside edit: %v, want ceph.ErrInvalidRequest", err)
	}
	if policy := readPolicy(bucketScope(limited)...); policy["max_read_ops"] != float64(5) {
		t.Fatalf("a refused Restore changed the outside policy: %v", policy)
	}
	harness.RGWBackendAdmin(t, ctx, gateway, append([]string{"ratelimit", "set", "--max-read-ops", "1"}, bucketScope(limited)...)...)
	if err := change.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if restored := readPolicy(bucketScope(limited)...); !equalPolicy(restored, limitedBefore) || !equalPolicy(readPolicy(bucketScope(control)...), controlBefore) {
		t.Fatalf("Restore did not put back the exact prior policy: %v, want %v", restored, limitedBefore)
	}
	waitAdmitted(func(callCtx context.Context) harness.RGWBackendResponse { return get(callCtx, sut, limited) })

	t.Log("user scope: check signed writes")
	write := rgw.RateLimit{Enabled: true, MaxWriteOps: 1}
	userSupported := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWUserRateLimit)
	userChange, err := users[0].OverrideRateLimit(ctx, rgw.RateLimitScope{}, write)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		_ = userChange.Restore(cleanup)
	})
	if !userSupported {
		// A Ceph 19 gateway stores a user policy and never applies it to
		// requests the user's S3 keys sign: the override is refused before
		// any change, so the policy and access stay as they were.
		if refusal := harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityRGWUserRateLimit, "user-scope rate limit"); refusal.Target != "gateway default" {
			t.Fatalf("user-scope refusal names %q, want the gateway", refusal.Target)
		}
		if policy := readUserPolicy(); !equalUserPolicy(policy, userBefore) {
			t.Fatalf("a refused user override changed the user policy: %v, want %v", policy, userBefore)
		}
		if err := userChange.Restore(ctx); err != nil {
			t.Fatalf("Restore of a refused user override: %v", err)
		}
		requireAdmitted("write after a refused user override", func(callCtx context.Context) harness.RGWBackendResponse { return put(callCtx, sut, control) })
	} else {
		if err != nil {
			t.Fatal(err)
		}
		if policy := readPolicy(userScope...); policy["enabled"] != true || policy["max_write_ops"] != float64(1) || policy["max_read_ops"] != float64(0) {
			t.Fatalf("native readback of the user override: %v", policy)
		}
		waitSlowDown("user write SlowDown", func(callCtx context.Context) harness.RGWBackendResponse { return put(callCtx, sut, control) })
		requireAdmitted("user read", func(callCtx context.Context) harness.RGWBackendResponse { return get(callCtx, sut, control) })
		requireAdmitted("other user write", func(callCtx context.Context) harness.RGWBackendResponse { return put(callCtx, other, otherBucket) })
		if err := userChange.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		restored := readUserPolicy()
		if userBefore.unset {
			// radosgw-admin cannot delete a stored policy: Restore stores the
			// native default, every budget zero and disabled.
			if restored.unset || restored.policy["enabled"] != false || !storesUserPolicy() {
				t.Fatalf("Restore of an unset user policy: %+v, want the stored native default", restored)
			}
			for name, value := range restored.policy {
				if name != "enabled" && value != float64(0) {
					t.Fatalf("Restore of an unset user policy left %s=%v, want the native default", name, value)
				}
			}
		} else if !equalUserPolicy(restored, userBefore) {
			t.Fatalf("Restore did not put back the exact prior user policy: %+v, want %+v", restored, userBefore)
		}
		waitAdmitted(func(callCtx context.Context) harness.RGWBackendResponse { return put(callCtx, sut, control) })
		t.Log("signed user write returned SlowDown, user read and other user write succeeded, signed write succeeded after restore")
	}

	t.Log("bucket scope: a bucket the SUT replaces is refused")
	replaced, err := users[0].OverrideRateLimit(ctx, rgw.RateLimitScope{Bucket: limited}, read)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		_ = replaced.Restore(cleanup)
	})
	if err != nil {
		t.Fatal(err)
	}
	// The handle does not own the bucket: the SUT deletes it and creates it
	// again (deletion is a write, which the policy leaves unlimited).
	sut.Request(t, ctx, http.MethodDelete, "/"+limited+"/kept", nil, http.StatusNoContent)
	sut.Request(t, ctx, http.MethodDelete, "/"+limited, nil, http.StatusNoContent)
	sut.Request(t, ctx, http.MethodPut, "/"+limited, nil, http.StatusOK)
	sut.Request(t, ctx, http.MethodPut, "/"+limited+"/kept", payload, http.StatusOK)
	fresh := readPolicy(bucketScope(limited)...)
	if err := replaced.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Restore of a replaced bucket: %v, want ceph.ErrInvalidRequest", err)
	}
	if policy := readPolicy(bucketScope(limited)...); !equalPolicy(policy, fresh) || policy["enabled"] != false {
		t.Fatalf("a refused Restore changed the new bucket's policy: %v", policy)
	}
	waitAdmitted(func(callCtx context.Context) harness.RGWBackendResponse { return get(callCtx, sut, limited) })
	userResult := "503 SlowDown on the user scope"
	if userBefore.unset {
		userResult += " from an unset policy, restored to the stored native default"
	}
	if !userSupported {
		userResult = "user scope refused as unsupported without a change"
	}
	t.Logf("native rate limit: 503 SlowDown on the selected bucket scope, %s, unlimited dimension and control scopes admitted, overlap/outside edit/replaced bucket refused, exact prior policies restored, access after Restore", userResult)
}

// testRGWRateLimitGatewayRelease runs the gateway on another release than the
// cluster, in both directions: a newer gateway on a Squid cluster applies a
// user's policy, and a Squid gateway on a newer cluster is named by the refusal.
func testRGWRateLimitGatewayRelease(t *testing.T, older, newer harness.PairRelease) {
	t.Run("newer-gateway", func(t *testing.T) { testRGWRateLimitMixedGateway(t, older, newer) })
	t.Run("older-gateway", func(t *testing.T) { testRGWRateLimitMixedGateway(t, newer, older) })
}

func testRGWRateLimitMixedGateway(t *testing.T, clusterRelease, gatewayRelease harness.PairRelease) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	images := clusterRelease.Images
	images.RGW = gatewayRelease.Images.RGW
	cluster, _ := harness.NewPairCluster(t, ceph.Run, images, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	requireGatewayBuild(t, ctx, gateway, gatewayRelease.Release)
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tc-ratelimit-release"})
	if err != nil {
		t.Fatal(err)
	}
	access, secret, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	client := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 15 * time.Second}}
	const bucket = "/tc-ratelimit-release"
	client.Request(t, ctx, http.MethodPut, bucket, nil, http.StatusOK)
	// Every write creates an object: overwriting is not what the test is about.
	writes := 0
	put := func(callCtx context.Context) harness.RGWBackendResponse {
		writes++
		return harness.RGWBackendSigned(t, callCtx, client, "s3", http.MethodPut, bucket+"/object-"+strconv.Itoa(writes), []byte("payload"), nil)
	}

	change, err := user.OverrideRateLimit(ctx, rgw.RateLimitScope{}, rgw.RateLimit{Enabled: true, MaxWriteOps: 1})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		_ = change.Restore(cleanup)
	})
	if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWUserRateLimit) {
		if refusal := harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityRGWUserRateLimit, "user-scope rate limit"); refusal.Target != "gateway default" {
			t.Fatalf("unexpected refusal target %q", refusal.Target)
		}
		for range 3 {
			harness.RGWBackendRequire(t, put(ctx), http.StatusOK)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	rgwRecordsWait(t, ctx, "user write SlowDown", func(callCtx context.Context) bool {
		response := put(callCtx)
		if response.Code != http.StatusOK && (response.Code != http.StatusServiceUnavailable || rgwRecordsErrorCode(response.Body) != "SlowDown") {
			t.Fatalf("status=%d code=%s, want 200 or 503 SlowDown", response.Code, rgwRecordsErrorCode(response.Body))
		}
		return response.Code == http.StatusServiceUnavailable
	})
	if err := change.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	harness.RGWBackendRequire(t, harness.RGWBackendWaitStatus(t, ctx, put, http.StatusOK), http.StatusOK)
}
