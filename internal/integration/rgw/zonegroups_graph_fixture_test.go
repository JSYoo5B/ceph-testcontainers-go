package rgw_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

type threeZoneLogGateway struct {
	testcontainers.Container
	readWithDeadline bool
}

func TestThreeZoneLocalGETSummary(t *testing.T) {
	for _, tc := range []struct {
		exit         int
		result, want string
	}{
		{0, "83 403", "curl_exit=0 wrote=true http=403"},
		{28, "83 000", "curl_exit=28 wrote=true http=000"},
		{7, "0 000", "curl_exit=7 wrote=false http=000"},
		{127, "", "probe unavailable"},
		{0, "83 200\nprivate-output", "probe unavailable"},
		{0, "83 20", "probe unavailable"},
	} {
		if got := threeZoneProbeSummary(tc.exit, tc.result); got != tc.want {
			t.Fatalf("probe summary = %q, want %q", got, tc.want)
		}
	}
}

func (*threeZoneLogGateway) State(context.Context) (*container.State, error) {
	return &container.State{Running: true}, nil
}

func (g *threeZoneLogGateway) Logs(ctx context.Context) (io.ReadCloser, error) {
	_, g.readWithDeadline = ctx.Deadline()
	return io.NopCloser(strings.NewReader("2026-01-02T03:04:05.123+0000 abc  1 ====== starting new request req=0x123 =====\n")), nil
}

// A partial fixture has no admin client. The gateway evidence must still
// be collected before the fixture is terminated.
func TestThreeZoneDiagnosticsCollectGatewayLogs(t *testing.T) {
	gateway := &threeZoneLogGateway{}
	zone := multisite.Zone{Name: "b", Gateway: &rgw.Gateway{Container: gateway}}
	logThreeZoneMetadata(t, t.Context(), &multisite.Fixture{}, zone)
	if !gateway.readWithDeadline {
		t.Fatal("missing bounded gateway log read")
	}
}

// Only the last 16,000 bytes count. Ignore an earlier completion of a reused
// ID, an unrelated completion, and request-like text inside a client message.
func TestThreeZoneGatewayLogSummary(t *testing.T) {
	source, destination, _ := newDiagnosticGateways()
	const start = "2026-01-02T03:04:05.123+0000 abc  1 ====== starting new request req=0x123 =====\n"
	const done = "2026-01-02T03:04:05.124+0000 bcd  1 ====== req done req=0x123 op status=0 http_status=200 latency=0.001s ======\n"
	other := strings.Replace(start, "0x123", "0xabc", 1)
	source.logs = start + strings.Repeat("x", 40000) + "\n" + done + start + other + done +
		"2026-01-02T03:04:05.125+0000 abc  1 ====== req done req=0x456 op status=0 ======\n" +
		"2026-01-02T04:04:06.789+0100 abc  1 beast: private-user /private-bucket?marker=private-value ====== req done req=0xabc ======\n"
	destination.logs = start + done
	for _, tc := range []struct {
		gateway *diagnosticGateway
		want    string
	}{
		{source, "last=2026-01-02T03:04:06.789Z tail_starts=2 tail_unfinished=1"},
		{destination, "last=2026-01-02T03:04:05.124Z tail_starts=1 tail_unfinished=0"},
	} {
		if got := threeZoneGatewayLog(t.Context(), tc.gateway); got != tc.want {
			t.Fatalf("gateway summary = %q, want %q", got, tc.want)
		}
	}
}

func TestThreeZoneGatewayLogRejectsMissingEvidence(t *testing.T) {
	gateway, _, _ := newDiagnosticGateways()
	gateway.logs = "private-output\n"
	if got := threeZoneGatewayLog(t.Context(), gateway); got != "no timestamped records" {
		t.Fatalf("unrecognized log: %q", got)
	}
	gateway.logs = "2026-01-02T03:04:05.123+0000 abc  1 private-output\n"
	gateway.readErr = errors.New("private-read-error")
	if got := threeZoneGatewayLog(t.Context(), gateway); got != "incomplete" {
		t.Fatalf("partial read: %q", got)
	}
	gateway.logsErr = errors.New("private-backend-error")
	if got := threeZoneGatewayLog(t.Context(), gateway); got != "unavailable" {
		t.Fatalf("unavailable log: %q", got)
	}
}
