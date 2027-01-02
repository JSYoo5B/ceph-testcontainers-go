package rgw

import (
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
	"github.com/testcontainers/testcontainers-go"
)

// An outside quota edit releases the override: every copy keeps the same
// refusal and a new override of the instance is accepted.
func TestRGWBucketQuotaOutsideEditReleasesTheOverride(t *testing.T) {
	const prior = `{"enabled":false,"max_objects":2,"max_size":-1}`
	base := gwtest.NewPlacementContainer()
	f := &bucketGateway{AccountContainer: gwtest.NewAccountContainer(base), id: "i", policy: prior}
	f.AllowDefaultUserScope = true
	f.write = func(cmd string) error {
		switch cmd {
		case "quota enable":
			f.policy = `{"enabled":true,"max_objects":1,"max_size":-1}`
		case "quota disable":
			f.policy = `{"enabled":false,"max_objects":1,"max_size":-1}`
		case "quota set":
			f.policy = prior
		}
		return nil
	}
	owner := testCluster(base, testhelper.TestConfig{StartupTimeout: time.Minute}, map[string]testcontainers.Container{"rgw": f})
	g := registerTestGateway(newGateway(gatewayParams{cluster: owner, container: f, config: Config{Name: "default"}, ports: gwbase.Ports{HTTP: 7480}}))
	user, err := g.CreateUser(t.Context(), UserConfig{ID: "reader", Tenant: "team"})
	if err != nil {
		t.Fatal(err)
	}
	stats, err := user.BucketStats(t.Context(), "one")
	if err != nil {
		t.Fatal(err)
	}
	h, err := user.OverrideBucketQuota(t.Context(), stats.Identity, Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 1})
	if err != nil {
		t.Fatal(err)
	}
	f.policy = `{"enabled":true,"max_objects":99,"max_size":-1}`
	refusal := h.Restore(t.Context())
	if !errors.Is(refusal, ceph.ErrInvalidRequest) {
		t.Fatalf("Restore after an outside edit: %v", refusal)
	}
	f.policy = prior
	copied := *h
	if err := copied.Restore(t.Context()); err != refusal {
		t.Fatalf("copy after displacement: %v", err)
	}
	next, err := user.OverrideBucketQuota(t.Context(), stats.Identity, Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 1})
	if err != nil {
		t.Fatalf("override after displacement: %v", err)
	}
	if err := next.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}
