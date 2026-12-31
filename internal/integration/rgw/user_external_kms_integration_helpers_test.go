package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func rgwExternalKMS(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	f := harness.NewRGWExternalKMS(t, ctx)
	t.Run("backend-trust", func(t *testing.T) {
		f.ReadExact(t, f.Trusted, "trusted CA")
		for round := range 2 {
			refused := harness.RGWBackendSigned(t, ctx, f.WrongCA, "s3", http.MethodGet, f.Bucket+"/encrypted", nil, nil)
			// The KMS TLS handshake fails inside RGW; it maps that to 500.
			harness.RGWBackendRequire(t, refused, http.StatusInternalServerError)
			f.ReadPlain(t, f.WrongCA, "unrelated CA")
			f.ReadExact(t, f.Trusted, "sibling after refusal")
			t.Logf("round %d: unrelated KMS CA status=%d code=%s; sibling exact bytes", round, refused.Code, harness.RGWBackendErrorCode(refused.Body))
		}
		denied := f.Selected.Clone()
		denied.Set("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id", "denied")
		failed := harness.RGWBackendSigned(t, ctx, f.Trusted, "s3", http.MethodPut, f.Bucket+"/denied-key", []byte("outside the token policy"), denied)
		harness.RGWBackendRequire(t, failed, http.StatusBadRequest, http.StatusForbidden, http.StatusInternalServerError)
		harness.RGWBackendRequire(t, harness.RGWBackendSigned(t, ctx, f.Trusted, "s3", http.MethodGet, f.Bucket+"/denied-key", nil, nil), http.StatusNotFound)
		audit := f.Vault.Audit(t, ctx)
		counts, err := harness.RGWBackendVaultAuditProof(audit)
		if err != nil {
			t.Fatal(err)
		}
		if counts["tc/data/allowed"] < 3 || counts["tc/data/denied"] == 0 {
			t.Fatalf("Vault audit lacks the RGW key reads: allowed=%d denied=%d", counts["tc/data/allowed"], counts["tc/data/denied"])
		}
		trusted, err := f.Gateways[0].ContainerIP(ctx)
		if err != nil {
			t.Fatal(err)
		}
		wrong, err := f.Gateways[1].ContainerIP(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := rgwKMSAuditSources(audit, trusted, wrong); err != nil {
			t.Fatal(err)
		}
		// Change only the Vault CA in the gateway that returned 500, then
		// restart it: the same container, options, token and object must
		// now decrypt. RGW does not promise to read the CA file again while
		// it runs. Umbrella's radosgw, built against libcurl 8, keeps
		// refusing after the file is replaced until it restarts; Tentacle's
		// reads the new file at once.
		if err := f.Gateways[1].CopyToContainer(ctx, f.Vault.CA, harness.RGWKMSCAFile, 0o600); err != nil {
			t.Fatal("replace the unrelated Vault CA")
		}
		stop := 10 * time.Second
		if err := f.Gateways[1].Stop(ctx, &stop); err != nil {
			t.Fatal(err)
		}
		if err := f.Gateways[1].Start(ctx); err != nil {
			t.Fatal(err)
		}
		endpoint, err := f.Gateways[1].S3SecureEndpoint(ctx)
		if err != nil {
			t.Fatal(err)
		}
		f.WrongCA.Endpoint = endpoint
		f.ReadExact(t, f.WrongCA, "same gateway restarted after replacing its Vault CA")
		t.Logf("SSE-KMS over verified HTTPS on both legs; Vault audit allowed=%d denied=%d", counts["tc/data/allowed"], counts["tc/data/denied"])
	})
	t.Run("sse-s3", func(t *testing.T) { rgwExternalSSES3(t, ctx, f) })

	f.Close(t)
}

// rgwExternalSSES3 runs the SSE-S3 half of the recipe: a bucket with default
// encryption encrypts an object whose request names no encryption, reads its
// exact bytes back and takes its own Transit key from Vault, named by the
// bucket ID. What happens to the key when the bucket is deleted differs
// between releases, so the bucket's removal checks only the control key.
// Where the release has no SSE-S3 options, it checks only that Ceph does not
// list them.
func rgwExternalSSES3(t *testing.T, ctx context.Context, f *harness.RGWExternalKMS) {
	if !f.SSES3 {
		// A read of the option names shows the missing prerequisite. A refused
		// write would not: any configuration failure looks the same.
		names, err := f.Cluster.Ceph(ctx, "config", "ls", "--format", "json")
		if err == nil {
			err = rgwSSES3OptionMissing(names)
		}
		if err != nil {
			t.Fatalf("confirm that this release lacks %s: %v", harness.CapabilityRGWSSES3Vault, err)
		}
		t.Logf("SSE-S3 not run: this release lacks the option %s", harness.CapabilityRGWSSES3Vault)
		return
	}
	const bucket = "tc-sse-s3"
	signed := func(method, path string, body []byte, want int) harness.RGWBackendResponse {
		t.Helper()
		response := harness.RGWBackendSigned(t, ctx, f.Trusted, "s3", method, "/"+bucket+path, body, nil)
		harness.RGWBackendRequire(t, response, want)
		return response
	}
	signed(http.MethodPut, "", nil, http.StatusOK)
	signed(http.MethodPut, "?encryption", []byte(`<ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`), http.StatusOK)
	data := bytes.Repeat([]byte("sse-s3-default-encryption\n"), 4096)
	put := signed(http.MethodPut, "/object", data, http.StatusOK)
	read := signed(http.MethodGet, "/object", nil, http.StatusOK)
	for _, response := range []harness.RGWBackendResponse{put, read} {
		if response.Headers.Get("X-Amz-Server-Side-Encryption") != "AES256" {
			t.Fatal("bucket default encryption did not select SSE-S3")
		}
	}
	if !bytes.Equal(read.Body, data) {
		t.Fatal("SSE-S3 read changed bytes")
	}
	var stats harness.RGWBackendBucket
	if err := json.Unmarshal(harness.RGWBackendAdmin(t, ctx, f.Gateways[0], "bucket", "stats", "--bucket", bucket), &stats); err != nil || stats.ID == "" {
		t.Fatalf("SSE-S3 bucket native identity unavailable: %v", err)
	}
	var listed struct {
		Data struct {
			Keys []string `json:"keys"`
		} `json:"data"`
	}
	if err := json.Unmarshal(f.Vault.Call(t, ctx, "LIST", "/v1/tctransit/keys", nil, http.StatusOK), &listed); err != nil {
		t.Fatalf("decode Transit key listing: %v", err)
	}
	want := []string{stats.ID, harness.RGWSSES3Control}
	slices.Sort(want)
	slices.Sort(listed.Data.Keys)
	if !slices.Equal(listed.Data.Keys, want) {
		t.Fatalf("Transit keys = %v, want the bucket ID and the control key %v", listed.Data.Keys, want)
	}
	signed(http.MethodDelete, "/object", nil, http.StatusNoContent)
	signed(http.MethodDelete, "", nil, http.StatusNoContent)
	f.Vault.Call(t, ctx, http.MethodGet, "/v1/tctransit/keys/"+harness.RGWSSES3Control, nil, http.StatusOK)
	t.Log("SSE-S3 bucket default encryption: exact bytes, one Transit key named by the bucket ID")
}

// rgwSSES3OptionMissing checks that names, the JSON of ceph config ls, lists
// the SSE-KMS backend option and not the SSE-S3 one. The first shows that the
// list was read whole enough to hold RGW's options.
func rgwSSES3OptionMissing(names []byte) error {
	var options []string
	if err := json.Unmarshal(names, &options); err != nil {
		return errors.New("decode the option names of ceph config ls")
	}
	if !slices.Contains(options, "rgw_crypt_s3_kms_backend") {
		return errors.New("ceph config ls lacks the SSE-KMS option that every release has")
	}
	if slices.Contains(options, string(harness.CapabilityRGWSSES3Vault)) {
		return errors.New("ceph config ls has the option")
	}
	return nil
}

// rgwKMSAuditSources rejects every selected-key read from the wrong-CA peer,
// including attempts with no authenticated identity or response. The positive
// control counts the trusted gateway's expected token policy separately.
func rgwKMSAuditSources(data []byte, trusted, wrong string) error {
	good, err := netip.ParseAddr(trusted)
	if err != nil {
		return errors.New("trusted gateway address unavailable")
	}
	bad, err := netip.ParseAddr(wrong)
	if err != nil || good.Unmap() == bad.Unmap() {
		return errors.New("gateways need distinct Vault peers")
	}
	reads := 0
	for _, line := range bytes.Split(data, []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var event struct {
			Type    string
			Auth    struct{ Policies []string }
			Request struct {
				Path, Operation string
				Remote          string `json:"remote_address"`
			}
		}
		if json.Unmarshal(line, &event) != nil {
			return errors.New("malformed Vault audit record")
		}
		if event.Type != "request" || event.Request.Path != "tc/data/allowed" || event.Request.Operation != "read" {
			continue
		}
		peer, err := netip.ParseAddr(event.Request.Remote)
		if err != nil {
			return errors.New("Vault selected-key request has no usable peer address")
		}
		if peer.Unmap() == bad.Unmap() {
			return errors.New("Vault received a selected-key request from the wrong-CA gateway")
		}
		if slices.Equal(event.Auth.Policies, []string{"rgw-read-owned"}) {
			if peer.Unmap() != good.Unmap() {
				return errors.New("Vault received the expected token policy from an unexpected peer")
			}
			reads++
		}
	}
	if reads == 0 {
		return errors.New("no Vault read attributed to the trusted gateway")
	}
	return nil
}
