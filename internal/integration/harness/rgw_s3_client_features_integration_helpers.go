//go:build all || (integration && features)

package harness

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"
)

func S3FeatureRequest(t *testing.T, ctx context.Context, client S3HTTPClient, method, path string, payload []byte, headers http.Header, want int) ([]byte, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, client.Endpoint+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range headers {
		req.Header[name] = slices.Clone(values)
	}
	if len(payload) > 0 {
		digest := md5.Sum(payload)
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(digest[:]))
	}
	S3FeatureSign(req, client, payload, time.Now().UTC(), "s3")
	response, err := client.HTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != want {
		t.Fatalf("S3 feature %s %s returned %d want %d: %s", method, path, response.StatusCode, want, body)
	}
	return body, response.Header.Clone()
}
