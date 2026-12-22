//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package rgw_test

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"net/http"
	"net/netip"
	"testing"
	"time"
)

func TestIngressAcceptsOnlyCompletedGET(t *testing.T) {
	for _, tc := range []struct {
		status, exit int
		want         bool
	}{
		{http.StatusOK, 0, true},
		{http.StatusOK, 18, false}, // the payload arrived but Content-Length promised more
		{http.StatusServiceUnavailable, 0, false},
	} {
		a := ingressAttempt{Status: tc.status, CurlExit: tc.exit, SHA256: "expected", Served: "zone-a"}
		if got := a.succeeded(); got != tc.want {
			t.Errorf("attempt %+v accepted=%t, want %t", a, got, tc.want)
		}
	}
}

func TestIngressRejectsDelayOnUnselectedCrossZonePath(t *testing.T) {
	fast := harness.ZoneRTT{Requested: 20, OK: 20, Median: 0.2, P10: 0.1, P90: 0.3}
	slow := harness.ZoneRTT{Requested: 20, OK: 20, Median: 40.2, P10: 40.1, P90: 40.3}
	base := ingressRTTs{local: fast, selected: fast, unselected: fast}
	shaped := ingressRTTs{local: fast, selected: slow, unselected: fast}
	if err := shaped.check(base, 40*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	shaped.unselected = slow
	if err := shaped.check(base, 40*time.Millisecond); err == nil {
		t.Fatal("accepted delay on all cross-zone traffic")
	}
}

func TestIngressWatcherInstance(t *testing.T) {
	watchers := []ceph.ObjectWatcher{{Address: "172.18.0.8:0/1", ClientID: 4157}, {Address: "172.18.0.9:0/2", ClientID: 4172}}
	a, b := netip.MustParseAddr("172.18.0.8"), netip.MustParseAddr("172.18.0.9")
	for decimal, want := range map[bool][2]string{false: {"103d", "104c"}, true: {"4157", "4172"}} {
		first, err := ingressWatcherInstance(watchers, a, decimal)
		if err != nil || first != want[0] {
			t.Fatalf("first gateway: %s, %v", first, err)
		}
		second, err := ingressWatcherInstance(watchers, b, decimal)
		if err != nil || second != want[1] || second == first {
			t.Fatalf("second gateway: %s, %v", second, err)
		}
	}
	for _, bad := range [][]ceph.ObjectWatcher{watchers[1:], {watchers[0], watchers[0]}, {{Address: "invalid"}}} {
		if _, err := ingressWatcherInstance(bad, a, false); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}
