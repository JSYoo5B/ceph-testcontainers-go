package rgw_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/account"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/testcontainers/testcontainers-go"
)

func testRGWTenantsAndAccounts(t *testing.T, options ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, append(options, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))...)
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{Name: "identities", SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clientFor := func(user *rgw.User) harness.S3HTTPClient {
		t.Helper()
		access, secret, err := user.CreationKey().Credentials()
		if err != nil {
			t.Fatal(err)
		}
		return harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 20 * time.Second}}
	}
	users := make([]*rgw.User, 3)
	clients := make([]harness.S3HTTPClient, 3)
	const localID, sharedBucket = "tc-same-user", "/tc-same-bucket"
	payloads := [][]byte{[]byte("legacy namespace payload"), []byte("tenant alpha payload"), []byte("tenant beta payload")}
	for i, tenant := range []string{"", "tenant_alpha", "tenant_beta"} {
		users[i], err = gateway.CreateUser(ctx, rgw.UserConfig{ID: localID, Tenant: tenant, AdminCaps: "users=read"})
		if err != nil {
			t.Fatal(err)
		}
		info, err := (users[i]).Info(ctx)
		wantID := localID
		if tenant != "" {
			wantID = tenant + "$" + localID
		}
		if err != nil || users[i].ID() != wantID || info.ID != wantID || info.LocalID != localID || info.Tenant != tenant || info.AccountID != "" || info.Admin || info.System {
			t.Fatalf("native tenant identity was not exact: error=%v handleID=%q canonicalID=%q localID=%q tenant=%q accountID=%q admin=%t system=%t; expected canonicalID=%q localID=%q tenant=%q", err, users[i].ID(), info.ID, info.LocalID, info.Tenant, info.AccountID, info.Admin, info.System, wantID, localID, tenant)
		}
		clients[i] = clientFor(users[i])
		clients[i].Request(t, ctx, http.MethodPut, sharedBucket, nil, http.StatusOK)
		clients[i].Request(t, ctx, http.MethodPut, sharedBucket+"/object", payloads[i], http.StatusOK)
	}
	for i, client := range clients {
		if actual := client.Request(t, ctx, http.MethodGet, sharedBucket+"/object", nil, http.StatusOK); !bytes.Equal(actual, payloads[i]) {
			t.Fatal("same UID/bucket names mixed tenant object bytes")
		}
		var listing struct {
			Buckets []struct {
				Name string `xml:"Name"`
			} `xml:"Buckets>Bucket"`
		}
		if xml.Unmarshal(client.Request(t, ctx, http.MethodGet, "/", nil, http.StatusOK), &listing) != nil || len(listing.Buckets) != 1 || listing.Buckets[0].Name != strings.TrimPrefix(sharedBucket, "/") {
			t.Fatal("tenant list buckets exposed another namespace")
		}
	}
	// Explicit tenant paths must be signed with their escaped colon and denied
	// for another tenant's ordinary identity, rather than fail authentication.
	denied := rgwTenantRequest(t, ctx, clients[2], http.MethodGet, "/tenant_alpha:"+strings.TrimPrefix(sharedBucket, "/")+"/object", nil, http.StatusForbidden)
	harness.RequireRGWUserPlacementDenied(t, denied)
	if _, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: localID, Tenant: "tenant_alpha"}); err == nil {
		t.Fatal("existing tenant UID could be overwritten")
	}
	quota := rgw.Quota{Enabled: true, MaxSizeBytes: 1 << 20, MaxObjects: 8}
	if err := (users[1]).SetQuota(ctx, quota); err != nil {
		t.Fatal(err)
	}
	if err := (users[1]).SetBucketQuota(ctx, quota); err != nil {
		t.Fatal(err)
	}
	alpha, err := (users[1]).Info(ctx)
	beta, betaErr := (users[2]).Info(ctx)
	if err != nil || betaErr != nil || alpha.UserQuota != quota || alpha.BucketQuota != quota || beta.UserQuota == quota || beta.BucketQuota == quota {
		t.Fatal("tenant quota operation changed the wrong native user")
	}
	unlimited := rgw.Quota{MaxSizeBytes: -1, MaxObjects: -1}
	for _, user := range []*rgw.User{users[0], users[1]} {
		if err := user.SetQuota(ctx, unlimited); err != nil {
			t.Fatal(err)
		}
		if err := user.SetBucketQuota(ctx, unlimited); err != nil {
			t.Fatal(err)
		}
		info, err := user.Info(ctx)
		if err != nil || info.UserQuota != unlimited || info.BucketQuota != unlimited {
			t.Fatalf("native legacy/tenant unlimited quota failed: error=%v user_quota=%+v bucket_quota=%+v", err, info.UserQuota, info.BucketQuota)
		}
	}
	if err := (users[1]).Suspend(ctx, true); err != nil {
		t.Fatal(err)
	}
	rgwFixtureWaitStatus(t, ctx, clients[1], sharedBucket+"/object", http.StatusForbidden)
	if actual := clients[2].Request(t, ctx, http.MethodGet, sharedBucket+"/object", nil, http.StatusOK); !bytes.Equal(actual, payloads[2]) {
		t.Fatal("suspending one tenant changed another tenant")
	}
	if err := (users[1]).Suspend(ctx, false); err != nil {
		t.Fatal(err)
	}
	if actual := rgwFixtureWaitStatus(t, ctx, clients[1], sharedBucket+"/object", http.StatusOK); !bytes.Equal(actual, payloads[1]) {
		t.Fatal("tenant suspension lost data")
	}
	if err := (users[1]).Remove(ctx); err == nil {
		t.Fatal("populated tenant user removed without purge")
	}
	for i, user := range users {
		clients[i].Request(t, ctx, http.MethodDelete, sharedBucket+"/object", nil, http.StatusNoContent)
		clients[i].Request(t, ctx, http.MethodDelete, sharedBucket, nil, http.StatusNoContent)
		if err := user.Remove(ctx); err != nil {
			t.Fatal(err)
		}
		if err := user.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("legacy plus two tenants reused identical local UID/bucket/object names with distinct native full IDs and bytes; explicit cross-tenant access denied; quota/suspend/removal affected only the selected identity")

	owned, err := account.Create(ctx, gateway, account.Config{Name: "Fixture Account", Tenant: "account_tenant"})
	if accountCreationRefused(t, ctx, cluster, gateway, owned, err) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := account.Create(ctx, gateway, account.Config{ID: owned.ID(), Name: "overwrite"}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("fresh account API adopted existing ID (want invalid request, got %v)", err)
	}
	roots := make([]*rgw.User, 2)
	rootClients := make([]harness.S3HTTPClient, 2)
	for i := range roots {
		roots[i], err = gateway.CreateUser(ctx, rgw.UserConfig{ID: fmt.Sprintf("tc-account-root-%d", i), DisplayName: fmt.Sprintf("FixtureRoot%d", i), Account: owned})
		if err != nil {
			t.Fatal(err)
		}
		info, err := (roots[i]).Info(ctx)
		if err != nil || info.AccountID != owned.ID() || info.Type != "root" || info.Tenant != "account_tenant" || info.Admin || info.System {
			t.Fatalf("account root native identity wrong: error=%v canonicalID=%q localID=%q tenant=%q type=%q accountID=%q admin=%t system=%t", err, info.ID, info.LocalID, info.Tenant, info.Type, info.AccountID, info.Admin, info.System)
		}
		rootClients[i] = clientFor(roots[i])
	}
	accountQuota := rgw.Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 1}
	accountBucketQuota := rgw.Quota{Enabled: true, MaxSizeBytes: 1 << 20, MaxObjects: 8}
	if err := owned.SetQuota(ctx, accountQuota); err != nil {
		info, readErr := owned.Info(ctx)
		t.Fatalf("set account quota failed: %v; readback_error=%v actual_account_quota=%+v actual_bucket_quota=%+v requested=%+v", err, readErr, info.AccountQuota, info.BucketQuota, accountQuota)
	}
	if err := owned.SetBucketQuota(ctx, accountBucketQuota); err != nil {
		info, readErr := owned.Info(ctx)
		t.Fatalf("set account bucket quota failed: %v; readback_error=%v actual_account_quota=%+v actual_bucket_quota=%+v requested=%+v", err, readErr, info.AccountQuota, info.BucketQuota, accountBucketQuota)
	}
	if err := (roots[0]).SetQuota(ctx, accountQuota); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("account fixture accepted ineffective per-user quota (want invalid request, got %v)", err)
	}
	info, err := owned.Info(ctx)
	if err != nil || info.AccountQuota != accountQuota || info.BucketQuota != accountBucketQuota {
		t.Fatal("native account aggregate and per-bucket quota did not persist")
	}
	const accountBucketA, accountBucketB = "/tc-account-bucket-a", "/tc-account-bucket-b"
	rootClients[0].Request(t, ctx, http.MethodPut, accountBucketA, nil, http.StatusOK)
	rootClients[1].Request(t, ctx, http.MethodPut, accountBucketB, nil, http.StatusOK)
	accountPayload := []byte("account owns this object across root identities")
	rootClients[0].Request(t, ctx, http.MethodPut, accountBucketA+"/one", accountPayload, http.StatusOK)
	if actual := rootClients[1].Request(t, ctx, http.MethodGet, accountBucketA+"/one", nil, http.StatusOK); !bytes.Equal(actual, accountPayload) {
		t.Fatal("second account root could not read account-owned data")
	}
	var acl struct {
		Owner struct {
			ID string `xml:"ID"`
		} `xml:"Owner"`
	}
	if xml.Unmarshal(rootClients[1].Request(t, ctx, http.MethodGet, accountBucketA+"?acl", nil, http.StatusOK), &acl) != nil || acl.Owner.ID != owned.ID() {
		t.Fatal("S3 bucket owner is not the native account ID")
	}
	rgwSyncStats(t, ctx, nil, gateway, "account", "stats", "--account-id", owned.ID(), "--sync-stats")
	// The two roots have different user IDs. Only root 0 wrote an object, but
	// native user stats for either root aggregate the same account owner.
	for _, root := range roots {
		usage, err := root.Usage(ctx)
		if err != nil {
			t.Fatalf("native account aggregate read for %s: %v", root.ID(), err)
		}
		want := expect.UserUsage{UserID: root.ID(), Tenant: "account_tenant", Scope: expect.UsageScopeAccount, OwnerID: owned.ID(), Objects: 1, SizeBytes: uint64(len(accountPayload))}
		if result, err := want.Evaluate(usage); err != nil || !result.Matched {
			t.Fatalf("native account aggregate mislabeled as individual user: %v; usage=%+v error=%v", result, usage, err)
		}
		t.Logf("RGW_USER_USAGE stage=account-after-write scope=%s owner_id=%q user_id=%q num_objects=%d size_bytes=%d size_actual_bytes=%d", usage.Scope, usage.OwnerID, usage.UserID, usage.NumObjects, usage.SizeBytes, usage.SizeActualBytes)
	}
	rgwAccountWaitAggregateQuotaDenied(t, ctx, gateway, owned, rootClients[1], accountBucketB)
	var refusal *ceph.NativeFailure
	if err := owned.Remove(ctx); !errors.As(err, &refusal) || refusal.ExitCode == 0 || refusal.Reason != "" || refusal.Errno != "ENOTEMPTY" || !strings.HasSuffix(err.Error(), "; native output is redacted") {
		t.Fatalf("nonempty account removal returned %v", err)
	}
	if actual := rootClients[0].Request(t, ctx, http.MethodGet, accountBucketA+"/one", nil, http.StatusOK); !bytes.Equal(actual, accountPayload) {
		t.Fatal("failed account removal changed data/credentials")
	}
	rootClients[0].Request(t, ctx, http.MethodDelete, accountBucketA+"/one", nil, http.StatusNoContent)
	rootClients[0].Request(t, ctx, http.MethodDelete, accountBucketA, nil, http.StatusNoContent)
	rootClients[1].Request(t, ctx, http.MethodDelete, accountBucketB, nil, http.StatusNoContent)
	// Even with all buckets empty, account removal must retain its root users.
	if err := owned.Remove(ctx); err == nil {
		t.Fatal("account with remaining roots removed")
	}
	for _, root := range roots {
		if err := root.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	copyAccount := *owned
	if err := owned.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := (&copyAccount).Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := owned.Info(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("removed account handle remained active (want invalid request, got %v)", err)
	}
	t.Log("fresh tenanted account and two non-admin/non-system roots shared account-owned bytes/ACL owner; aggregate one-object quota denied another root's write to another bucket; bucket policy read back; nonpurge removal refused while resources remained, and final cleanup was idempotent")
}

// accountCreationRefused reports whether the release of cluster lacks accounts.
// It then requires that account.Create through gateway was refused.
func accountCreationRefused(t *testing.T, ctx context.Context, cluster *ceph.Container, gateway *rgw.Gateway, a *account.Account, err error) bool {
	t.Helper()
	if harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWAccounts) {
		return false
	}
	refusal := harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityRGWAccounts, "RGW accounts")
	if err := checkAccountRefusal(refusal, gateway, a); err != nil {
		t.Fatal(err)
	}
	return true
}

// checkAccountRefusal requires that the refusal names gateway and came without
// an account handle.
func checkAccountRefusal(refusal *ceph.OperationError, gateway *rgw.Gateway, a *account.Account) error {
	if want := "gateway " + gateway.DaemonName; a != nil || refusal.Target != want {
		return fmt.Errorf("account refusal returned handle=%t target=%q, want no handle and target %q", a != nil, refusal.Target, want)
	}
	return nil
}

func rgwTenantRequest(t *testing.T, ctx context.Context, client harness.S3HTTPClient, method, path string, body []byte, wantStatus int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, client.Endpoint+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.URL.RawPath = strings.ReplaceAll(req.URL.EscapedPath(), ":", "%3A")
	client.Sign(req, body, time.Now().UTC())
	response, err := client.HTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != wantStatus {
		t.Fatalf("S3 explicit tenant path returned HTTP %d expected %d error=%v", response.StatusCode, wantStatus, err)
	}
	return data
}

func rgwAccountWaitAggregateQuotaDenied(t *testing.T, parent context.Context, gateway *rgw.Gateway, owned *account.Account, client harness.S3HTTPClient, bucket string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	started := time.Now()
	for attempt := 0; ; attempt++ {
		path := fmt.Sprintf("%s/over-aggregate-%d", bucket, attempt)
		payload := []byte("second root, second bucket, over account aggregate quota")
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, client.Endpoint+path, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		client.Sign(req, payload, time.Now().UTC())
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
			var result struct{ Code string }
			if xml.Unmarshal(data, &result) != nil || result.Code != "QuotaExceeded" {
				t.Fatalf("over-account-quota write returned unexpected S3 code %q", result.Code)
			}
			client.Request(t, ctx, http.MethodGet, path, nil, http.StatusNotFound)
			t.Logf("actual account aggregate quota denied another root/bucket with QuotaExceeded after %s and %d transient accounting-cache grants", time.Since(started).Round(time.Millisecond), attempt)
			return
		}
		if response.StatusCode != http.StatusOK {
			t.Fatalf("account quota probe returned unexpected HTTP %d", response.StatusCode)
		}
		client.Request(t, ctx, http.MethodDelete, path, nil, http.StatusNoContent)
		if attempt%4 == 0 {
			rgwSyncStats(t, ctx, nil, gateway, "account", "stats", "--account-id", owned.ID(), "--sync-stats")
		}
		select {
		case <-ctx.Done():
			t.Fatalf("account quota did not reject a second bucket/user write: %v", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
