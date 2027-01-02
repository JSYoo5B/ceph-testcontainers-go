package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

func testRGWUserAdministration(t *testing.T, customizers ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, append(customizers, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))...)
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{Name: "fixture", SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	create := func(id, caps string) (*rgw.User, harness.S3HTTPClient) {
		t.Helper()
		user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: id, AdminCaps: caps})
		if err != nil {
			t.Fatal(err)
		}
		access, secret, err := user.CreationKey().Credentials()
		if err != nil {
			t.Fatal(err)
		}
		return user, harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 15 * time.Second}}
	}
	alice, aliceS3 := create("tc-fixture-alice", "")
	bob, bobS3 := create("tc-fixture-bob", "")
	observer, observerS3 := create("tc-fixture-observer", "users=read")
	if _, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: alice.ID(), DisplayName: "overwrite"}); err == nil {
		t.Fatal("existing RGW identity was accepted")
	}
	const bucket = "/tc-rgw-internal-alice"
	const bobBucket = "/tc-rgw-internal-bob"
	payload := []byte("RGW owned user fixture roundtrip")
	aliceS3.Request(t, ctx, http.MethodPut, bucket, nil, http.StatusOK)
	aliceS3.Request(t, ctx, http.MethodPut, bucket+"/payload", payload, http.StatusOK)
	nativeRequests := func() uint64 {
		t.Helper()
		raw := harness.ExecOutput(t, ctx, gateway.Container, "sh", "-c", `for s in /var/run/ceph/*.asok; do ceph --admin-daemon "$s" perf dump rgw 2>/dev/null && exit; done; exit 1`)
		var native map[string]map[string]json.RawMessage
		var requests uint64
		if json.Unmarshal([]byte(raw), &native) != nil || json.Unmarshal(native["rgw"]["req"], &requests) != nil {
			t.Fatalf("native RGW request count: %.200s", raw)
		}
		return requests
	}
	requestSample := func() (sample ceph.CounterSnapshot, low, high uint64) {
		t.Helper()
		low = nativeRequests()
		sample, err := gateway.Counters(ctx, "rgw")
		if err != nil || len(sample.Rows) != 1 || sample.ContainerID != gateway.GetContainerID() {
			t.Fatalf("RGW counters: %v", err)
		}
		high = nativeRequests()
		req := sample.Rows[0].Values["req"].Integer
		if low == 0 || req == nil || *req < low || *req > high {
			t.Fatalf("RGW req outside native bounds [%d,%d]: %+v", low, high, sample.Rows[0].Values["req"])
		}
		return sample, low, high
	}
	requestsBefore, lowBefore, highBefore := requestSample()
	if got := aliceS3.Request(t, ctx, http.MethodGet, bucket+"/payload", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("counted request read other bytes")
	}
	requestsAfter, lowAfter, highAfter := requestSample()
	counted := expect.CounterIncrease{Field: "req", Minimum: 1}
	increase, err := counted.Evaluate(requestsBefore, requestsAfter)
	if err != nil || !increase.Matched || highBefore < lowAfter && increase.Increase < lowAfter-highBefore || increase.Increase > highAfter-lowBefore {
		t.Fatalf("one GET: %v %v, native bounds [%d,%d] -> [%d,%d]", increase, err, lowBefore, highBefore, lowAfter, highAfter)
	}
	if idle, err := counted.Evaluate(requestsAfter, requestsAfter); err != nil || idle.Matched || !idle.Comparable {
		t.Fatalf("one sample against itself: %v %v", idle, err)
	}
	t.Logf("RGW_COUNTER_INCREASE %s increase=%d", increase, increase.Increase)
	bobS3.Request(t, ctx, http.MethodGet, bucket+"/payload", nil, http.StatusForbidden)
	bobS3.Request(t, ctx, http.MethodPut, bobBucket, nil, http.StatusOK)
	bobS3.Request(t, ctx, http.MethodPut, bobBucket+"/payload", payload, http.StatusOK)
	t.Log("two independent ordinary S3 users: own writes succeeded, cross-user private object access denied")

	// A scoped Admin Ops capability enables client-side rgw/admin testing
	// without granting Ceph's global RGW admin or multisite system flag.
	aliceS3.Request(t, ctx, http.MethodGet, "/admin/user?uid="+alice.ID(), nil, http.StatusForbidden)
	var nativeAdminInfo struct {
		ID string `json:"user_id"`
	}
	if err := json.Unmarshal(observerS3.Request(t, ctx, http.MethodGet, "/admin/user?uid="+alice.ID(), nil, http.StatusOK), &nativeAdminInfo); err != nil || nativeAdminInfo.ID != alice.ID() {
		t.Fatal("explicit users=read capability did not expose the expected Admin Ops user info")
	}
	observerInfo, err := observer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if observerInfo.Admin || observerInfo.System || !slices.ContainsFunc(observerInfo.AdminCaps, func(cap rgw.AdminCapability) bool {
		return cap.Type == "users" && cap.Permission == "read"
	}) {
		t.Fatal("Admin Ops user did not retain only its explicitly requested capability")
	}
	t.Log("ordinary user Admin Ops denied; explicit users=read permits Admin Ops GET without global admin/system flags")

	userQuota := rgw.Quota{Enabled: true, MaxSizeBytes: 1 << 20, MaxObjects: 8}
	bucketQuota := rgw.Quota{Enabled: true, MaxSizeBytes: 1 << 19, MaxObjects: 4}
	if err := alice.SetQuota(ctx, userQuota); err != nil {
		t.Fatal(err)
	}
	if err := alice.SetBucketQuota(ctx, bucketQuota); err != nil {
		t.Fatal(err)
	}
	aliceInfo, err := alice.Info(ctx)
	if err != nil || aliceInfo.UserQuota != userQuota || aliceInfo.BucketQuota != bucketQuota || aliceInfo.Admin || aliceInfo.System {
		t.Fatal("RGW native quota policy did not persist with the expected byte/object limits")
	}
	for name, set := range map[string]func(context.Context, rgw.Quota) error{
		"user": alice.SetQuota, "bucket": alice.SetBucketQuota,
	} {
		err := set(ctx, rgw.Quota{MaxSizeBytes: 1025, MaxObjects: 1})
		if !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("%s unaligned quota returned %v, want ErrInvalidRequest", name, err)
		}
		info, err := alice.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.UserQuota != userQuota || info.BucketQuota != bucketQuota {
			t.Fatalf("%s rejected quota changed native policies: user=%+v bucket=%+v", name, info.UserQuota, info.BucketQuota)
		}
	}
	quotaUser, quotaS3 := create("tc-fixture-quota", "")
	rgwFixtureUserAggregateQuota(t, ctx, gateway, quotaUser, quotaS3, bob, bobS3)

	if err := alice.Suspend(ctx, true); err != nil {
		t.Fatal(err)
	}
	rgwFixtureWaitStatus(t, ctx, aliceS3, bucket+"/payload", http.StatusForbidden)
	bobS3.Request(t, ctx, http.MethodPut, bobBucket+"/while-alice-suspended", payload, http.StatusOK)
	if info, err := alice.Info(ctx); err != nil || !info.Suspended {
		t.Fatal("native suspension flag did not persist")
	}
	if err := alice.Suspend(ctx, false); err != nil {
		t.Fatal(err)
	}
	if actual := rgwFixtureWaitStatus(t, ctx, aliceS3, bucket+"/payload", http.StatusOK); !bytes.Equal(actual, payload) {
		t.Fatal("suspending and resuming user changed its stored object")
	}
	t.Log("suspension denied new signed HTTP requests; another identity stayed writable; resumption restored the original object")

	if err := alice.Remove(ctx); err == nil {
		t.Fatal("user owning a populated bucket was removed without purge-data")
	}
	if actual := aliceS3.Request(t, ctx, http.MethodGet, bucket+"/payload", nil, http.StatusOK); !bytes.Equal(actual, payload) {
		t.Fatal("failed user removal purged caller data")
	}
	aliceS3.Request(t, ctx, http.MethodDelete, bucket+"/payload", nil, http.StatusNoContent)
	aliceS3.Request(t, ctx, http.MethodDelete, bucket, nil, http.StatusNoContent)
	if err := alice.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := alice.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	rgwFixtureWaitStatus(t, ctx, aliceS3, "/", http.StatusForbidden)
	if _, err := alice.Info(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("removed owned handle still allowed native policy access (want invalid request, got %v)", err)
	}

	for _, key := range []string{"payload", "while-alice-suspended"} {
		bobS3.Request(t, ctx, http.MethodDelete, bobBucket+"/"+key, nil, http.StatusNoContent)
	}
	bobS3.Request(t, ctx, http.MethodDelete, bobBucket, nil, http.StatusNoContent)
	for _, user := range []*rgw.User{bob, observer} {
		if err := user.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("nonempty identity removal refused without data loss; empty users removed idempotently and fresh requests with old keys denied")

	// The restarted gateway keeps its container and name. Send more requests
	// than the baseline counted, so that only its start time tells them apart.
	// Some releases leave the old socket behind. A second entry is certain here.
	const unrelated = "/var/run/ceph/unrelated.asok"
	harness.ExecOutput(t, ctx, gateway.Container, "python3", "-c", "import socket, sys; socket.socket(socket.AF_UNIX).bind(sys.argv[1])", unrelated)
	grace := 3 * time.Second
	if err := gateway.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	if err := gateway.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if endpoint, err = gateway.S3Endpoint(ctx); err != nil {
		t.Fatal(err)
	}
	anonymous := &http.Client{Timeout: 15 * time.Second}
	for range *requestsBefore.Rows[0].Values["req"].Integer + 1 {
		response, err := anonymous.Get(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
	}
	restarted, _, _ := requestSample()
	if got, base := *restarted.Rows[0].Values["req"].Integer, *requestsBefore.Rows[0].Values["req"].Integer; restarted.ContainerID != requestsBefore.ContainerID || got <= base {
		t.Fatalf("restart control: container %s, req %d after %d", restarted.ContainerID, got, base)
	}
	rejected, err := counted.Evaluate(requestsBefore, restarted)
	if err != nil || rejected.Matched || rejected.Comparable || len(rejected.Mismatches) != 1 || rejected.Mismatches[0].Reason != expect.CounterIncreaseStart {
		t.Fatalf("a larger count of the restarted gateway: %v %v", rejected, err)
	}
	harness.ExecOutput(t, ctx, gateway.Container, "test", "-S", unrelated)
	t.Logf("RGW_COUNTER_RESTART %s", rejected)
}

// An ordinary user's quota is shared by its buckets. Account aggregate quota
// and an individual bucket quota are separate server admission conditions.
func rgwFixtureUserAggregateQuota(t *testing.T, ctx context.Context, gateway *rgw.Gateway, user *rgw.User, client harness.S3HTTPClient, neighbor *rgw.User, neighborS3 harness.S3HTTPClient) {
	t.Helper()
	before, err := user.Info(ctx)
	if err != nil || before.ID != user.ID() || before.Type != "rgw" || before.AccountID != "" || before.Admin || before.System || before.Suspended || before.UserQuota.Enabled || before.BucketQuota.Enabled {
		t.Fatal("user-quota fixture requires a fresh ordinary owned user with independent bucket quota disabled")
	}
	neighborBefore, err := neighbor.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const first, second, outside = "/tc-user-quota-first", "/tc-user-quota-second", "/tc-user-quota-outside"
	bucketIDs := make(map[string]string)
	readBucketID := func(bucket string, owner *rgw.User) string {
		t.Helper()
		var native struct {
			ID, Bucket, Owner string
		}
		data, err := gateway.Admin(ctx, "bucket", "stats", "--bucket", strings.TrimPrefix(bucket, "/"))
		if err != nil || json.Unmarshal(data, &native) != nil || native.ID == "" || native.Bucket != strings.TrimPrefix(bucket, "/") || native.Owner != owner.ID() {
			t.Fatal("user-quota fixture native bucket identity changed")
		}
		return native.ID
	}
	for _, bucket := range []string{first, second} {
		client.Request(t, ctx, http.MethodPut, bucket, nil, http.StatusOK)
		bucketIDs[bucket] = readBucketID(bucket, user)
	}
	neighborS3.Request(t, ctx, http.MethodPut, outside, nil, http.StatusOK)
	bucketIDs[outside] = readBucketID(outside, neighbor)
	limited := rgw.Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 1}
	if err := user.SetQuota(ctx, limited); err != nil {
		t.Fatal(err)
	}
	current, err := user.Info(ctx)
	if err != nil || current.UserQuota != limited {
		t.Fatal("ordinary aggregate user quota did not read back")
	}
	current.UserQuota = before.UserQuota
	if !reflect.DeepEqual(current, before) {
		t.Fatal("ordinary user quota changed unrelated native identity or policy")
	}
	payload := []byte("one ordinary user, two buckets, aggregate admission")
	client.Request(t, ctx, http.MethodPut, first+"/kept", payload, http.StatusOK)
	rgwSyncStats(t, ctx, nil, gateway, "user", "stats", "--uid", user.ID(), "--sync-stats")
	// The second bucket is empty, and its bucket quota remains disabled. Only
	// this ordinary user's aggregate quota can reject its first object.
	rgwFixtureUserQuotaWrite(t, ctx, client, second+"/rejected", payload, false)
	client.Request(t, ctx, http.MethodGet, second+"/rejected", nil, http.StatusNotFound)
	if actual := client.Request(t, ctx, http.MethodGet, first+"/kept", nil, http.StatusOK); !bytes.Equal(actual, payload) {
		t.Fatal("ordinary user quota rejection changed stored bytes")
	}
	neighborS3.Request(t, ctx, http.MethodPut, outside+"/unaffected", payload, http.StatusOK)
	if actual := neighborS3.Request(t, ctx, http.MethodGet, outside+"/unaffected", nil, http.StatusOK); !bytes.Equal(actual, payload) {
		t.Fatal("ordinary user quota changed another principal's admission or bytes")
	}
	for _, bucket := range []string{first, second, outside} {
		owner := user
		if bucket == outside {
			owner = neighbor
		}
		if readBucketID(bucket, owner) != bucketIDs[bucket] {
			t.Fatal("user-quota restore refuses a replaced native bucket")
		}
	}
	current, err = user.Info(ctx)
	if err != nil || current.UserQuota != limited {
		t.Fatal("user-quota restore refuses an outside policy edit")
	}
	current.UserQuota = before.UserQuota
	if !reflect.DeepEqual(current, before) {
		t.Fatal("user-quota restore refuses changed native identity or unrelated policy")
	}
	if err := user.SetQuota(ctx, before.UserQuota); err != nil {
		t.Fatal(err)
	}
	if restored, err := user.Info(ctx); err != nil || !reflect.DeepEqual(restored, before) {
		t.Fatal("user-quota restore did not preserve exact original native policy and owned key")
	}
	rgwFixtureUserQuotaWrite(t, ctx, client, second+"/rejected", payload, true)
	for _, bucket := range []string{first, second} {
		key := "kept"
		if bucket == second {
			key = "rejected"
		}
		if readBucketID(bucket, user) != bucketIDs[bucket] || !bytes.Equal(client.Request(t, ctx, http.MethodGet, bucket+"/"+key, nil, http.StatusOK), payload) {
			t.Fatal("ordinary user quota restore changed native bucket identity, original credentials or exact bytes")
		}
		client.Request(t, ctx, http.MethodDelete, bucket+"/"+key, nil, http.StatusNoContent)
		client.Request(t, ctx, http.MethodDelete, bucket, nil, http.StatusNoContent)
	}
	if unchanged, err := neighbor.Info(ctx); err != nil || !reflect.DeepEqual(unchanged, neighborBefore) {
		t.Fatal("ordinary user quota changed the sibling principal's native policy or owned key")
	}
	neighborS3.Request(t, ctx, http.MethodDelete, outside+"/unaffected", nil, http.StatusNoContent)
	neighborS3.Request(t, ctx, http.MethodDelete, outside, nil, http.StatusNoContent)
	if err := user.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := user.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("ordinary native user aggregate quota: second empty bucket denied with exact QuotaExceeded while per-bucket quota stayed disabled; sibling principal remained writable; original quota/key/bucket IDs and exact bytes recovered after restore; owned objects/buckets/user explicitly removed")
}

func rgwFixtureUserQuotaWrite(t *testing.T, parent context.Context, client harness.S3HTTPClient, path string, payload []byte, wantAdmission bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	started := time.Now()
	for attempt := 0; ; attempt++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodPut, client.Endpoint+path, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		client.Sign(request, payload, time.Now().UTC())
		response, err := client.HTTP.Do(request)
		if err != nil {
			t.Fatal("ordinary user quota HTTP transport failed")
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil || ctx.Err() != nil {
			t.Fatal("ordinary user quota HTTP response failed or exceeded its deadline")
		}
		switch response.StatusCode {
		case http.StatusOK:
			if wantAdmission {
				t.Logf("ordinary user quota restore admitted previously denied bucket write after %s", time.Since(started).Round(time.Millisecond))
				return
			}
			// Native accounting may lag the policy readback. Remove each
			// transiently admitted owned object before observing another write.
			client.Request(t, ctx, http.MethodDelete, path, nil, http.StatusNoContent)
		case http.StatusForbidden:
			var failure struct{ Code string }
			if xml.Unmarshal(body, &failure) != nil || failure.Code != "QuotaExceeded" {
				t.Fatalf("ordinary user quota returned unrelated HTTP denial: code=%s (body redacted)", failure.Code)
			}
			if !wantAdmission {
				t.Logf("ordinary user aggregate QuotaExceeded observed after %s and %d transient accounting-cache grants", time.Since(started).Round(time.Millisecond), attempt)
				return
			}
		default:
			t.Fatalf("ordinary user quota returned unexpected HTTP %d (body redacted)", response.StatusCode)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("ordinary user quota admission=%t did not take effect: %v", wantAdmission, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func rgwFixtureWaitStatus(t *testing.T, ctx context.Context, client harness.S3HTTPClient, path string, wantStatus int) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var lastStatus int
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.Endpoint+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		client.Sign(req, nil, time.Now().UTC())
		response, err := client.HTTP.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if readErr != nil {
				t.Fatal(readErr)
			}
			lastStatus = response.StatusCode
			if lastStatus == wantStatus {
				return body
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("RGW user policy did not affect a new S3 request: last HTTP status %d, want %d: %v", lastStatus, wantStatus, ctx.Err())
		case <-ticker.C:
		}
	}
}
