//go:build all || (integration && features)

package rgw_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

func restartNotificationGateway(t *testing.T, ctx context.Context, g *rgw.Gateway, s3 *harness.S3HTTPClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	before, err := g.State(ctx)
	if err != nil || before == nil || !before.Running || before.StartedAt == "" {
		t.Fatalf("gateway before stop: %+v %v", before, err)
	}
	grace := 10 * time.Second
	if err := g.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	stopped, err := g.State(ctx)
	if err != nil || stopped == nil || stopped.Running || stopped.StartedAt != before.StartedAt {
		t.Fatalf("gateway after stop: %+v %v", stopped, err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := g.State(ctx)
	if err != nil || after == nil || !after.Running || after.StartedAt == "" || after.StartedAt == before.StartedAt {
		t.Fatalf("gateway after start: %+v %v", after, err)
	}
	t.Logf("RGW_NOTIFY gateway stopped and restarted %s -> %s", before.StartedAt, after.StartedAt)
	endpoint, err := g.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s3.Endpoint = endpoint
	seen, err := harness.Observe(ctx, time.Minute, 10*time.Second, time.Second, func(probe context.Context) (int, bool, error) {
		status, _, err := harness.RGWScenarioRequest(probe, *s3, http.MethodGet, "/")
		return status, err == nil && status == http.StatusOK, err
	})
	if err != nil {
		t.Fatalf("restarted gateway not ready: last HTTP status %d: %v", seen.Value, err)
	}
}

func notificationRule(id, topic, prefix string) string {
	return `<TopicConfiguration><Id>` + id + `</Id><Topic>` + topic + `</Topic>` +
		`<Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event>` +
		`<Filter><S3Key><FilterRule><Name>prefix</Name><Value>` + prefix + `</Value></FilterRule></S3Key></Filter></TopicConfiguration>`
}
