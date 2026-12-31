package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

func runRGWS3ClientFeatures(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, _ := harness.NewServiceCluster(t, opts...)
	// Native test clock: one lifecycle day is two seconds. Disable only the
	// background worker; explicitly process our fresh bucket with the native CLI.
	for _, setting := range []ceph.ConfigSetting{
		{Section: "client.admin", Name: "rgw_lc_debug_interval", Value: "2"},
		{Section: "client.admin", Name: "rgw_enable_lc_threads", Value: "false"},
	} {
		change, err := override.SetConfig(ctx, cluster, setting)
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			if err := change.Restore(cleanup); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	// The stored settings alone do not show what this process runs with.
	for name, want := range map[string]string{"rgw_lc_debug_interval": "2", "rgw_enable_lc_threads": "false"} {
		if got, err := gateway.EffectiveConfig(ctx, name); err != nil || got.Value() != want {
			t.Fatalf("live %s = %q, want %q: %v", name, got.Value(), want, err)
		}
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	users := make([]*rgw.User, 2)
	clients := make([]harness.S3HTTPClient, 2)
	for i, id := range []string{"tc-s3-owner", "tc-s3-reader"} {
		users[i], err = gateway.CreateUser(ctx, rgw.UserConfig{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		access, secret, err := users[i].CreationKey().Credentials()
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 20 * time.Second}}
	}
	owner, reader := clients[0], clients[1]
	req := func(client harness.S3HTTPClient, method, path string, payload []byte, headers http.Header, want int) ([]byte, http.Header) {
		t.Helper()
		return harness.S3FeatureRequest(t, ctx, client, method, path, payload, headers, want)
	}
	const versionBucket = "/tc-s3-versions"
	req(owner, http.MethodPut, versionBucket, nil, nil, http.StatusOK)
	req(owner, http.MethodPut, versionBucket+"?versioning", []byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`), nil, http.StatusOK)
	first := []byte("frozen version one")
	second := []byte("current version two")
	_, head1 := req(owner, http.MethodPut, versionBucket+"/versioned", first, nil, http.StatusOK)
	_, head2 := req(owner, http.MethodPut, versionBucket+"/versioned", second, nil, http.StatusOK)
	v1, v2 := head1.Get("X-Amz-Version-Id"), head2.Get("X-Amz-Version-Id")
	if v1 == "" || v2 == "" || v1 == v2 {
		t.Fatal("native S3 version IDs not distinct")
	}
	for _, version := range []struct {
		id   string
		data []byte
	}{{v1, first}, {v2, second}} {
		actual, _ := req(owner, http.MethodGet, versionBucket+"/versioned?versionId="+url.QueryEscape(version.id), nil, nil, http.StatusOK)
		if !bytes.Equal(actual, version.data) {
			t.Fatal("native prior version bytes changed")
		}
	}
	_, marker := req(owner, http.MethodDelete, versionBucket+"/versioned", nil, nil, http.StatusNoContent)
	markerID := marker.Get("X-Amz-Version-Id")
	if marker.Get("X-Amz-Delete-Marker") != "true" || markerID == "" {
		t.Fatal("native delete marker missing")
	}
	req(owner, http.MethodGet, versionBucket+"/versioned", nil, nil, http.StatusNotFound)
	listing, _ := req(owner, http.MethodGet, versionBucket+"?versions", nil, nil, http.StatusOK)
	if err := checkS3VersionListing(listing, strings.TrimPrefix(versionBucket, "/"), "versioned", v1, v2, markerID); err != nil {
		t.Fatalf("native version listing: %v: %s", err, listing)
	}
	for _, id := range []string{v1, v2, markerID} {
		req(owner, http.MethodDelete, versionBucket+"/versioned?versionId="+url.QueryEscape(id), nil, nil, http.StatusNoContent)
	}
	req(owner, http.MethodDelete, versionBucket, nil, nil, http.StatusNoContent)

	const bucket = "/tc-s3-protocol"
	req(owner, http.MethodPut, bucket, nil, nil, http.StatusOK)
	upload := func(key string) string {
		t.Helper()
		data, _ := req(owner, http.MethodPost, bucket+"/"+key+"?uploads", nil, nil, http.StatusOK)
		var state struct {
			ID string `xml:"UploadId"`
		}
		if xml.Unmarshal(data, &state) != nil || state.ID == "" {
			t.Fatalf("native multipart upload ID: %s", data)
		}
		return state.ID
	}
	id := upload("multipart")
	parts := [][]byte{bytes.Repeat([]byte("abcde"), 1<<20), bytes.Repeat([]byte("tail"), 4096)}
	var completion strings.Builder
	completion.WriteString("<CompleteMultipartUpload>")
	for i, part := range parts {
		_, headers := req(owner, http.MethodPut, fmt.Sprintf("%s/multipart?partNumber=%d&uploadId=%s", bucket, i+1, url.QueryEscape(id)), part, nil, http.StatusOK)
		etag := headers.Get("ETag")
		if etag == "" {
			t.Fatal("native multipart part ETag missing")
		}
		fmt.Fprintf(&completion, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, etag)
	}
	completion.WriteString("</CompleteMultipartUpload>")
	done, _ := req(owner, http.MethodPost, bucket+"/multipart?uploadId="+url.QueryEscape(id), []byte(completion.String()), nil, http.StatusOK)
	if err := checkS3MultipartCompletion(done, strings.TrimPrefix(bucket, "/"), "multipart"); err != nil {
		t.Fatalf("native multipart completion: %v: %s", err, done)
	}
	joined := bytes.Join(parts, nil)
	actual, _ := req(owner, http.MethodGet, bucket+"/multipart", nil, nil, http.StatusOK)
	if !bytes.Equal(actual, joined) {
		t.Fatal("multipart assembled bytes differ")
	}
	toAbort := upload("aborted")
	req(owner, http.MethodPut, bucket+"/aborted?partNumber=1&uploadId="+url.QueryEscape(toAbort), []byte("owned incomplete part"), nil, http.StatusOK)
	req(owner, http.MethodDelete, bucket+"/aborted?uploadId="+url.QueryEscape(toAbort), nil, nil, http.StatusNoContent)
	uploads, _ := req(owner, http.MethodGet, bucket+"?uploads", nil, nil, http.StatusOK)
	if err := checkS3EmptyUploadListing(uploads, strings.TrimPrefix(bucket, "/")); err != nil {
		t.Fatalf("native uploads after abort: %v: %s", err, uploads)
	}
	req(owner, http.MethodGet, bucket+"/aborted", nil, nil, http.StatusNotFound)

	// ACL grant/revoke and bucket policy are client operations; provisioning
	// ordinary distinct principals is the module's responsibility.
	req(reader, http.MethodGet, bucket+"/multipart", nil, nil, http.StatusForbidden)
	req(owner, http.MethodPut, bucket+"/multipart?acl", nil, http.Header{"X-Amz-Acl": []string{"public-read"}}, http.StatusOK)
	actual, _ = req(reader, http.MethodGet, bucket+"/multipart", nil, nil, http.StatusOK)
	if !bytes.Equal(actual, joined) {
		t.Fatal("ACL permitted wrong bytes")
	}
	req(owner, http.MethodPut, bucket+"/multipart?acl", nil, http.Header{"X-Amz-Acl": []string{"private"}}, http.StatusOK)
	req(reader, http.MethodGet, bucket+"/multipart", nil, nil, http.StatusForbidden)
	policy, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{"Effect": "Allow", "Principal": map[string]any{"AWS": "arn:aws:iam:::user/" + users[1].ID()}, "Action": "s3:GetObject", "Resource": "arn:aws:s3:::" + strings.TrimPrefix(bucket, "/") + "/multipart"}}})
	req(owner, http.MethodPut, bucket+"?policy", policy, nil, http.StatusNoContent)
	actual, _ = req(reader, http.MethodGet, bucket+"/multipart", nil, nil, http.StatusOK)
	if !bytes.Equal(actual, joined) {
		t.Fatal("bucket policy permitted wrong bytes")
	}
	req(reader, http.MethodPut, bucket+"/denied-write", []byte("policy excludes write"), nil, http.StatusForbidden)
	// Only DeleteBucketPolicy returns 200 on Quincy, early Reef and early Squid.
	deleted := http.StatusNoContent
	if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWPolicyDeleteNoContent) {
		deleted = http.StatusOK
	}
	if body, _ := req(owner, http.MethodDelete, bucket+"?policy", nil, nil, deleted); len(body) != 0 {
		t.Fatalf("policy deletion returned a body: %s", body)
	}
	missing, _ := req(owner, http.MethodGet, bucket+"?policy", nil, nil, http.StatusNotFound)
	var policyError struct {
		Code string `xml:"Code"`
	}
	if xml.Unmarshal(missing, &policyError) != nil || policyError.Code != "NoSuchBucketPolicy" {
		t.Fatalf("bucket policy after deletion: %s", missing)
	}
	req(reader, http.MethodGet, bucket+"/multipart", nil, nil, http.StatusForbidden)
	req(owner, http.MethodDelete, bucket+"/multipart", nil, nil, http.StatusNoContent)
	req(owner, http.MethodDelete, bucket, nil, nil, http.StatusNoContent)
	rgwS3LifecycleAndObjectLock(t, ctx, gateway, owner, users[0])
	for _, user := range users {
		if err := user.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("native S3 versions/frozen bytes/delete markers, 5 MiB multipart assembly and abort, ACL grant/revoke, ordinary-user bucket policy grant/revoke and denied writes; all client-owned data and users explicitly removed")
}

// DecodeElement checks the XMLName tag and consumes the matching end.
// Keep reading because a second document can follow a valid result.
func decodeS3Result(body []byte, result any) error {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	seen := false
	for {
		token, err := decoder.Token()
		if err == io.EOF && seen {
			return nil
		}
		if err != nil {
			return err
		}
		switch tok := token.(type) {
		case xml.StartElement:
			if seen {
				return fmt.Errorf("second XML root %q", tok.Name.Local)
			}
			if err := decoder.DecodeElement(result, &tok); err != nil {
				return err
			}
			seen = true
		case xml.CharData:
			if len(bytes.TrimSpace(tok)) != 0 {
				return fmt.Errorf("text outside S3 result")
			}
		}
	}
}

// Keep all occurrences so missing, empty or repeated fields cannot pass
// as a single explicit value (in particular, false).
type s3ResultField []string

func (f s3ResultField) is(want string) bool {
	return len(f) == 1 && f[0] == want
}

func checkS3VersionListing(body []byte, bucket, key, first, second, marker string) error {
	type row struct {
		Key, IsLatest s3ResultField
		ID            s3ResultField `xml:"VersionId"`
	}
	var result struct {
		XMLName               xml.Name `xml:"ListVersionsResult"`
		Name, IsTruncated     s3ResultField
		Version, DeleteMarker []row
	}
	if err := decodeS3Result(body, &result); err != nil {
		return err
	}
	if !result.Name.is(bucket) || !result.IsTruncated.is("false") {
		return fmt.Errorf("expected a complete listing for %q", bucket)
	}
	if first == "" || second == "" || marker == "" || first == second || first == marker || second == marker {
		return fmt.Errorf("expected three distinct nonempty version IDs")
	}
	if len(result.Version) != 2 || len(result.DeleteMarker) != 1 {
		return fmt.Errorf("expected two versions and one delete marker")
	}
	m := result.DeleteMarker[0]
	if !m.Key.is(key) || !m.ID.is(marker) || !m.IsLatest.is("true") {
		return fmt.Errorf("expected latest delete marker %q for %q", marker, key)
	}
	remaining := map[string]bool{first: true, second: true}
	for _, v := range result.Version {
		if !v.Key.is(key) || !v.IsLatest.is("false") || len(v.ID) != 1 || !remaining[v.ID[0]] {
			return fmt.Errorf("expected a non-latest version of %q from %v", key, remaining)
		}
		delete(remaining, v.ID[0])
	}
	return nil
}

func checkS3MultipartCompletion(body []byte, bucket, key string) error {
	var result struct {
		XMLName     xml.Name `xml:"CompleteMultipartUploadResult"`
		Bucket, Key s3ResultField
		Error       *struct{}
	}
	if err := decodeS3Result(body, &result); err != nil {
		return err
	}
	if result.Error != nil || !result.Bucket.is(bucket) || !result.Key.is(key) {
		return fmt.Errorf("expected successful completion for %s/%s", bucket, key)
	}
	return nil
}

func checkS3EmptyUploadListing(body []byte, bucket string) error {
	var result struct {
		XMLName             xml.Name `xml:"ListMultipartUploadsResult"`
		Bucket, IsTruncated s3ResultField
		Upload              []struct{}
	}
	if err := decodeS3Result(body, &result); err != nil {
		return err
	}
	if !result.Bucket.is(bucket) || !result.IsTruncated.is("false") || len(result.Upload) != 0 {
		return fmt.Errorf("expected a complete empty upload listing for %q", bucket)
	}
	return nil
}
