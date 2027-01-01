package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/account"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/testcontainers/testcontainers-go"
)

func testRGWAccountRootSync(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	source, destination, _, _ := harness.NewMultiClusterPair(t, append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))...)
	image, _ := harness.IntegrationImages(t)
	rgwImage := os.Getenv("CEPH_TEST_RGW_IMAGE")
	if rgwImage == "" {
		rgwImage = image
	}
	link, err := multisite.Run(ctx, rgwImage, multisite.WithConfig(multisite.Config{Source: source, Destination: destination, Realm: "tc-sync-accounts", SourceZone: "source", DestinationZone: "destination"}))
	if link != nil {
		t.Cleanup(func() {
			if t.Failed() {
				inspect, stop := context.WithTimeout(context.Background(), 35*time.Second)
				state, inspectErr := link.SyncStatus(inspect, "destination")
				stop()
				t.Logf("account sync diagnostic status=%+v error=%v", state, inspectErr)
			}
			cleanup, stop := context.WithTimeout(context.Background(), 3*time.Minute)
			defer stop()
			if err := link.Terminate(cleanup); err != nil {
				t.Errorf("terminate account sync fixture: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	permission, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{}, multisite.SyncGroupConfig{ID: "account-permission", Status: multisite.SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := permission.CreateFlow(ctx, multisite.SyncFlowConfig{SourceZone: "source", DestinationZone: "destination"}); err != nil {
		t.Fatal(err)
	}
	if err := permission.CreatePipe(ctx, multisite.SyncPipeConfig{ID: "permit", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := permission.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := link.WaitSyncReady(ctx, "destination", "source"); err != nil {
		t.Fatal(err)
	}
	sourceEndpoint, err := link.Source.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	destinationEndpoint, err := link.Destination.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The cross-tenant pipe uses no account, so it also runs on a release that
	// refuses accounts or account pipes.
	if !t.Run("account root", func(t *testing.T) {
		testRGWAccountRootUserSync(t, ctx, link, source, destination, sourceEndpoint, destinationEndpoint)
	}) || !t.Run("cross-tenant system mode", func(t *testing.T) {
		testRGWCrossTenantSystemSync(t, ctx, link, sourceEndpoint, destinationEndpoint)
	}) {
		return
	}
	if err := permission.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := permission.Apply(ctx); err != nil {
		t.Fatal(err)
	}
}

// testRGWAccountRootUserSync replicates between two buckets of one account
// through a user-mode pipe of its root user. A release without accounts, or
// without such pipes, must refuse them before any change.
func testRGWAccountRootUserSync(t *testing.T, ctx context.Context, link *multisite.Fixture, source, destination *ceph.Container, sourceEndpoint, destinationEndpoint string) {
	t.Helper()
	owned, err := account.Create(ctx, link.Source, account.Config{Name: "tc-sync-account"})
	if accountCreationRefused(t, ctx, source, link.Source, owned, err) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	root, err := link.Source.CreateUser(ctx, rgw.UserConfig{ID: "tc-sync-account-root", DisplayName: "tc-sync-account-root", Account: owned})
	if err != nil {
		t.Fatal(err)
	}
	info, err := root.Info(ctx)
	if err != nil || info.AccountID != owned.ID() || info.Type != "root" || info.Admin || info.System {
		t.Fatal("native root identity was not confirmed against its creation-owned account")
	}
	primary := rgwSyncUserClient(t, root, sourceEndpoint, link.Source.Region)
	secondary := rgwSyncUserClient(t, root, destinationEndpoint, link.Source.Region)
	const input, output = "/tc-sync-account-input", "/tc-sync-account-output"
	for _, bucket := range []string{input, output} {
		primary.Request(t, ctx, http.MethodPut, bucket, nil, http.StatusOK)
	}
	selected, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: strings.TrimPrefix(input, "/")}, multisite.SyncGroupConfig{ID: "account-root", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	pipe := multisite.SyncPipeConfig{ID: "same-account-user", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &multisite.SyncBucketSelector{Name: strings.TrimPrefix(input, "/")}, DestinationBucket: &multisite.SyncBucketSelector{Name: strings.TrimPrefix(output, "/")}, Prefix: "replica/", User: root}
	err = selected.CreatePipe(ctx, pipe)
	// Ceph 19 checks grants by user ID only. Grants to the account ID
	// leave each source fetch failing with EPERM, so the fixture refuses
	// the pipe before any change if either zone lacks the capability.
	var lacking *ceph.Container
	for _, cluster := range []*ceph.Container{source, destination} {
		if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWAccountUserModePipe) && lacking == nil {
			lacking = cluster
		}
	}
	if lacking != nil {
		refusal := harness.RequireCapabilityRefused(t, err, lacking, harness.CapabilityRGWAccountUserModePipe, "EPERM")
		if !strings.HasPrefix(refusal.Target, "zone ") {
			t.Fatalf("account user-mode pipe refusal names %q, want a zone", refusal.Target)
		}
		if err := selected.Remove(ctx); err != nil {
			t.Fatal(err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	harness.WaitRGWTranslationPolicyReady(t, ctx, selected)
	if _, err := link.WaitSyncReady(ctx, "destination", "source"); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("creation-owned account root native user-mode replication\n"), 1024)
	primary.Request(t, ctx, http.MethodPut, input+"/replica/initial", payload, http.StatusOK)
	harness.WaitOwnedSyncObject(t, ctx, secondary, output+"/replica/initial", http.StatusOK, payload)
	harness.WaitOwnedBucketCheckpoint(t, ctx, selected, pipe.ID)
	outputIdentity := captureRGWSyncAccountBucket(t, ctx, link.Source, output, owned.ID(), "")
	captureRGWSyncAccountBucket(t, ctx, link.Destination, output, owned.ID(), outputIdentity)
	waitRGWSyncBucketPolicy(t, ctx, primary, output, nil)
	waitRGWSyncBucketPolicy(t, ctx, secondary, output, nil)

	// Deny the native replication action while retaining normal client access.
	// The destination's replicated bucket policy is observed before the write.
	deny, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{"Effect": "Deny", "Principal": "*", "Action": "s3:ReplicateObject", "Resource": "*"}}})
	captureRGWSyncAccountBucket(t, ctx, link.Source, output, owned.ID(), outputIdentity)
	harness.S3FeatureRequest(t, ctx, primary, http.MethodPut, output+"?policy", deny, nil, http.StatusNoContent)
	waitRGWSyncBucketPolicy(t, ctx, secondary, output, deny)
	primary.Request(t, ctx, http.MethodPut, input+"/replica/denied", payload, http.StatusOK)
	if got := primary.Request(t, ctx, http.MethodGet, input+"/replica/denied", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("replication-only denial changed source S3 read/write")
	}
	secondary.Request(t, ctx, http.MethodPut, output+"/client-control", payload, http.StatusOK)
	if got := secondary.Request(t, ctx, http.MethodGet, output+"/client-control", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("replication-only denial changed destination S3 read/write")
	}
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: secondary, Path: output + "/replica/denied"})
	// Native user-mode permission denial skips the entry and advances its
	// checkpoint. Require that progress while Deny still applies so a stalled
	// replication worker cannot satisfy the negative test merely by doing nothing.
	harness.WaitOwnedBucketCheckpoint(t, ctx, selected, pipe.ID)
	harness.RequireRGWObjectsAbsent(t, ctx, time.Second, harness.RGWAbsentObject{Client: secondary, Path: output + "/replica/denied"})
	captureRGWSyncAccountBucket(t, ctx, link.Source, output, owned.ID(), outputIdentity)
	captureRGWSyncAccountBucket(t, ctx, link.Destination, output, owned.ID(), outputIdentity)
	harness.S3FeatureRequest(t, ctx, primary, http.MethodDelete, output+"?policy", nil, nil, http.StatusNoContent)
	waitRGWSyncBucketPolicy(t, ctx, secondary, output, nil)
	primary.Request(t, ctx, http.MethodPut, input+"/replica/after-policy-clear", payload, http.StatusOK)
	harness.WaitOwnedSyncObject(t, ctx, secondary, output+"/replica/after-policy-clear", http.StatusOK, payload)
	harness.WaitOwnedBucketCheckpoint(t, ctx, selected, pipe.ID)
	if err := selected.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if got := secondary.Request(t, ctx, http.MethodGet, output+"/replica/initial", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("account-root policy removal changed previous replica bytes")
	}
	t.Log("confirmed account-root canonical UID copied same-account buckets; native s3:ReplicateObject Deny blocked exact future key while normal S3 remained healthy, policy removal restored new bytes/checkpoint")
}

func rgwSyncUserClient(t *testing.T, user *rgw.User, endpoint, region string) harness.S3HTTPClient {
	t.Helper()
	access, secret, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	return harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: region, HTTP: &http.Client{Timeout: 15 * time.Second}}
}

func waitRGWSyncBucketPolicy(t *testing.T, ctx context.Context, client harness.S3HTTPClient, bucket string, expected []byte) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	var want any
	if expected != nil {
		if err := json.Unmarshal(expected, &want); err != nil {
			t.Fatal(err)
		}
	}
	lastStatus := 0
	for {
		if err := wait.Err(); err != nil {
			t.Fatalf("wait replicated bucket policy: %v; status=%d", err, lastStatus)
		}
		request, err := http.NewRequestWithContext(wait, http.MethodGet, client.Endpoint+bucket+"?policy", nil)
		if err != nil {
			t.Fatal(err)
		}
		client.Sign(request, nil, time.Now())
		response, err := client.HTTP.Do(request)
		if err == nil {
			body, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
			_ = response.Body.Close()
			lastStatus = response.StatusCode
			if err := wait.Err(); err != nil {
				t.Fatalf("wait replicated bucket policy: %v; status=%d", err, lastStatus)
			}
			var missing struct {
				Code string `xml:"Code"`
			}
			if expected == nil && response.StatusCode == http.StatusNotFound && readErr == nil && xml.Unmarshal(body, &missing) == nil && missing.Code == "NoSuchBucketPolicy" {
				return
			}
			var got any
			if expected != nil && response.StatusCode == http.StatusOK && readErr == nil && json.Unmarshal(body, &got) == nil && reflect.DeepEqual(got, want) {
				return
			}
		}
		select {
		case <-wait.Done():
			t.Fatalf("wait replicated bucket policy: %v; status=%d", wait.Err(), lastStatus)
		case <-time.After(time.Second):
		}
	}
}

func captureRGWSyncAccountBucket(t *testing.T, ctx context.Context, gateway *rgw.Gateway, path, owner, expectedID string) string {
	t.Helper()
	name := strings.TrimPrefix(path, "/")
	data, err := gateway.Admin(ctx, "bucket", "stats", "--bucket", name)
	if err != nil {
		t.Fatal(err)
	}
	var native struct {
		Name  string `json:"bucket"`
		ID    string `json:"id"`
		Owner string `json:"owner"`
	}
	if err := json.Unmarshal(data, &native); err != nil || native.Name != name || native.ID == "" || native.Owner != owner || (expectedID != "" && native.ID != expectedID) {
		t.Fatalf("account sync bucket name/instance/owner changed: name=%s id=%s owner=%s decode_error=%v", native.Name, native.ID, native.Owner, err)
	}
	return native.ID
}

func testRGWCrossTenantSystemSync(t *testing.T, ctx context.Context, link *multisite.Fixture, sourceEndpoint, destinationEndpoint string) {
	t.Helper()
	alpha, err := link.Source.CreateUser(ctx, rgw.UserConfig{ID: "tc-system-cross-tenant", Tenant: "system_alpha"})
	if err != nil {
		t.Fatal(err)
	}
	beta, err := link.Source.CreateUser(ctx, rgw.UserConfig{ID: "tc-system-cross-tenant", Tenant: "system_beta"})
	if err != nil {
		t.Fatal(err)
	}
	primaryAlpha := rgwSyncUserClient(t, alpha, sourceEndpoint, link.Source.Region)
	primaryBeta := rgwSyncUserClient(t, beta, sourceEndpoint, link.Source.Region)
	secondaryAlpha := rgwSyncUserClient(t, alpha, destinationEndpoint, link.Source.Region)
	secondaryBeta := rgwSyncUserClient(t, beta, destinationEndpoint, link.Source.Region)
	const input, output = "/tc-system-tenant-input", "/tc-system-tenant-output"
	primaryAlpha.Request(t, ctx, http.MethodPut, input, nil, http.StatusOK)
	primaryBeta.Request(t, ctx, http.MethodPut, output, nil, http.StatusOK)
	group, err := link.CreateSyncGroup(ctx, multisite.SyncPolicyScope{Bucket: strings.TrimPrefix(input, "/"), Tenant: "system_alpha"}, multisite.SyncGroupConfig{ID: "system-cross-tenant", Status: multisite.SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	pipe := multisite.SyncPipeConfig{ID: "exact-tenant-instances", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &multisite.SyncBucketSelector{Name: strings.TrimPrefix(input, "/"), Tenant: "system_alpha"}, DestinationBucket: &multisite.SyncBucketSelector{Name: strings.TrimPrefix(output, "/"), Tenant: "system_beta"}, Prefix: "system/"}
	if err := group.CreatePipe(ctx, pipe); err != nil {
		t.Fatal(err)
	}
	// Register after the owned pipe exists: Cleanup runs before the multisite
	// fixture's earlier Terminate, using a fresh bounded context after failure.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		inspect, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		attempt, cancel := context.WithTimeout(inspect, 20*time.Second)
		state, err := group.BucketSyncStatus(attempt, pipe.ID, "source", "destination")
		cancel()
		t.Logf("cross-tenant bucket diagnostic realm=%s period=%s zonegroup=%s realm_epoch=%d source_zone=%s/%s source_bucket=%s/%s:%s destination_zone=%s/%s destination_bucket=%s/%s:%s state=%s shards=%d behind_shards=%d caught_up=%t status_error=%s", state.RealmID, state.PeriodID, state.ZonegroupID, state.RealmEpoch, state.SourceZone, state.SourceZoneID, state.SourceBucket.Tenant, state.SourceBucket.Name, state.SourceBucket.ID, state.Zone, state.ZoneID, state.DestinationBucket.Tenant, state.DestinationBucket.Name, state.DestinationBucket.ID, state.State, state.Shards, state.BehindShards, state.CaughtUp, harness.RGWSyncDiagnosticError(err))
		rgwCrossTenantObjectStatDiagnostic(t, inspect, link.Destination, state.DestinationBucket)
		const path = "/system_beta:tc-system-tenant-output/system/selected"
		rgwCrossTenantS3Diagnostic(t, inspect, "alpha", secondaryAlpha, path)
		rgwCrossTenantS3Diagnostic(t, inspect, "beta", secondaryBeta, path)
	})
	harness.WaitRGWTranslationPolicyReady(t, ctx, group)
	if _, err := link.WaitSyncReady(ctx, "destination", "source"); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("system mode exact cross-tenant bucket selector\n"), 1024)
	primaryAlpha.Request(t, ctx, http.MethodPut, input+"/system/selected", payload, http.StatusOK)
	// System mode preserves the source object's ACL when no owner translation
	// is requested. Address the destination tenant explicitly as that owner.
	harness.WaitOwnedSyncObject(t, ctx, secondaryAlpha, "/system_beta:tc-system-tenant-output/system/selected", http.StatusOK, payload)
	harness.WaitOwnedBucketCheckpoint(t, ctx, group, pipe.ID)
	secondaryBeta.Request(t, ctx, http.MethodHead, output, nil, http.StatusOK)
	primaryAlpha.Request(t, ctx, http.MethodPut, input+"/private/excluded", payload, http.StatusOK)
	harness.RequireRGWObjectsAbsent(t, ctx, 35*time.Second, harness.RGWAbsentObject{Client: secondaryBeta, Path: output + "/private/excluded"})
	if err := group.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if got := secondaryAlpha.Request(t, ctx, http.MethodGet, "/system_beta:tc-system-tenant-output/system/selected", nil, http.StatusOK); !bytes.Equal(got, payload) {
		t.Fatal("cross-tenant system policy removal changed previous replica")
	}
	t.Log("system mode with no principal/owner translation copied exact bytes between captured buckets in different tenants and retained source object access; another prefix remained absent")
}

func rgwCrossTenantObjectStatDiagnostic(t *testing.T, ctx context.Context, gateway *rgw.Gateway, identity multisite.SyncBucketIdentity) {
	t.Helper()
	attempt, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	args := []string{"object", "stat", "--bucket", "system_beta/tc-system-tenant-output", "--object", "system/selected"}
	scope := "name_only"
	if identity.Tenant == "system_beta" && identity.Name == "tc-system-tenant-output" && identity.ID != "" {
		args = append(args, "--bucket-id", identity.ID)
		scope = "captured_instance"
	}
	data, err := gateway.Admin(attempt, args...)
	if err == nil {
		err = attempt.Err()
	}
	if err != nil {
		t.Logf("cross-tenant native object stat scope=%s command_success=false object_exists=unconfirmed status_error=%s", scope, harness.RGWSyncDiagnosticError(err))
		return
	}
	// Native v20.2.4 opens its first JSON section as object_metadata. The
	// JSONFormatter suppresses the first section's name, so name/size are root
	// fields (radosgw-admin.cc 9028–9030; Formatter.cc 193–229).
	var native struct {
		Name string  `json:"name"`
		Size *uint64 `json:"size"`
	}
	decodeErr := json.Unmarshal(data, &native)
	if decodeErr != nil || native.Name != "system/selected" || native.Size == nil {
		t.Logf("cross-tenant native object stat scope=%s command_success=true object_exists=unconfirmed status_error=invalid_safe_fields", scope)
		return
	}
	t.Logf("cross-tenant native object stat scope=%s incarnation_confirmed=%t command_success=true object_exists=true size=%d status_error=none", scope, scope == "captured_instance", *native.Size)
}

func rgwCrossTenantS3Diagnostic(t *testing.T, ctx context.Context, principal string, client harness.S3HTTPClient, path string) {
	t.Helper()
	attempt, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(attempt, http.MethodGet, client.Endpoint+path, nil)
	if err != nil {
		t.Logf("cross-tenant S3 diagnostic principal=%s status=0 code=unconfirmed status_error=%s", principal, harness.RGWSyncDiagnosticError(err))
		return
	}
	client.Sign(request, nil, time.Now().UTC())
	response, err := client.HTTP.Do(request)
	if err != nil {
		t.Logf("cross-tenant S3 diagnostic principal=%s status=0 code=unconfirmed status_error=%s", principal, harness.RGWSyncDiagnosticError(err))
		return
	}
	defer func() { _ = response.Body.Close() }()
	body, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err := attempt.Err(); err != nil {
		readErr = err
	}
	code := "none"
	if response.StatusCode != http.StatusOK {
		var native struct {
			Code string `xml:"Code"`
		}
		code = "unrecognized_redacted"
		if readErr == nil && xml.Unmarshal(body, &native) == nil {
			// Only known protocol codes are printable; an unexpected upstream
			// response cannot inject body text into diagnostic logs.
			switch native.Code {
			case "NoSuchKey", "NoSuchBucket", "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "RequestTimeTooSkewed", "InternalError", "ServiceUnavailable":
				code = native.Code
			}
		}
	}
	t.Logf("cross-tenant S3 diagnostic principal=%s status=%d code=%s response_bytes=%d status_error=%s", principal, response.StatusCode, code, len(body), harness.RGWSyncDiagnosticError(readErr))
}
