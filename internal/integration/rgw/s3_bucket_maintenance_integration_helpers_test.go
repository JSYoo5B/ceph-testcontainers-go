package rgw_test

import (
	"bytes"
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
)

type rgwMaintenanceQuota struct {
	Enabled    bool  `json:"enabled"`
	MaxObjects int64 `json:"max_objects"`
	MaxSize    int64 `json:"max_size"`
}

type rgwMaintenanceBucket struct {
	Bucket string              `json:"bucket"`
	ID     string              `json:"id"`
	Owner  string              `json:"owner"`
	Shards int                 `json:"num_shards"`
	Quota  rgwMaintenanceQuota `json:"bucket_quota"`
}

func rgwMaintenanceRequest(t *testing.T, ctx context.Context, client harness.S3HTTPClient, method, path string, payload []byte) (int, []byte, http.Header) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, method, client.Endpoint+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	client.Sign(request, payload, time.Now().UTC())
	response, err := client.HTTP.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var data bytes.Buffer
	if _, err := data.ReadFrom(response.Body); err != nil {
		t.Fatal(err)
	}
	// The response metadata is usable by the client recipe without printing
	// the request's Authorization header or secret credentials.
	return response.StatusCode, data.Bytes(), response.Header.Clone()
}

// waitBucketAccounting reads the bucket until its accounting matches want.
// Another bucket identity fails at once, because no wait can repair it.
func waitBucketAccounting(t *testing.T, ctx context.Context, user *rgw.User, want expect.BucketAccounting) rgw.BucketStats {
	t.Helper()
	var last expect.BucketAccountingEvaluation
	seen, err := harness.Observe(ctx, time.Minute, 30*time.Second, time.Second, func(ctx context.Context) (rgw.BucketStats, bool, error) {
		stats, err := user.BucketStats(ctx, want.Baseline.Name)
		if err != nil {
			return stats, false, err
		}
		if last, err = want.Evaluate(stats); err != nil {
			t.Fatal(err)
		}
		if last.Observed != want.Baseline {
			t.Fatal(last)
		}
		return stats, last.Matched, nil
	})
	if err != nil {
		t.Fatal(last, err)
	}
	t.Log(last)
	return seen.Value
}

// requireOtherBucket checks that stats of another bucket never meets want and
// that the difference in identity is what explains it.
func requireOtherBucket(t *testing.T, want expect.BucketAccounting, stats rgw.BucketStats, reason expect.BucketAccountingMismatchReason) {
	t.Helper()
	result, err := want.Evaluate(stats)
	if err != nil || result.Matched || result.Usage != nil || !slices.ContainsFunc(result.Mismatches, func(m expect.BucketAccountingMismatch) bool { return m.Reason == reason }) {
		t.Fatalf("want a %s mismatch: %v %v", reason, result, err)
	}
}
