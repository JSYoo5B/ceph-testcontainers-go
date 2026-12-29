package integration_test

import (
	"context"
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// The whole-section config get uses stored option names as object keys,
// including on MONs that print the base name in config dump JSON. Compare
// the unmasked listener options in these fresh clusters without logging values.
func managerListenerSettings(t *testing.T, ctx context.Context, cluster *ceph.Container, module string) map[string]string {
	t.Helper()
	prefix := "mgr/" + module + "/"
	listener := func(name string) bool {
		return strings.HasPrefix(name, prefix) && (strings.HasSuffix(name, "/server_addr") ||
			strings.HasSuffix(name, "/server_port") || strings.HasSuffix(name, "/ssl_server_port"))
	}
	data, err := cluster.Ceph(ctx, "config", "get", "mgr", "--format", "json")
	var options map[string]struct{ Section, Value string }
	if err != nil || json.Unmarshal(data, &options) != nil || options == nil {
		t.Fatal("cannot read native manager settings")
	}
	native := make(map[string]string)
	for name, option := range options {
		if listener(name) && option.Section == "mgr" {
			native[name] = option.Value
		}
	}
	entries, err := harness.ObserveCluster(cluster).Configuration(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stored := make(map[string]string)
	for _, entry := range entries {
		if listener(entry.Name) {
			if entry.Section != "mgr" || entry.Mask != "" {
				t.Fatalf("unexpected section or mask for %s listener", module)
			}
			stored[entry.Name] = entry.Value
		}
	}
	if !maps.Equal(native, stored) {
		t.Fatalf("%s listener entries disagree with config get mgr", module)
	}
	return native
}

// Register before Start or SetConfig so even a partial setup has its
// restoration checked after the handles' cleanup and before cluster teardown.
func checkManagerListenerCleanup(t *testing.T, ctx context.Context, cluster *ceph.Container, module string) {
	t.Helper()
	before := managerListenerSettings(t, ctx, cluster, module)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if !maps.Equal(managerListenerSettings(t, cleanup, cluster, module), before) {
			t.Errorf("%s listener settings differ after cleanup", module)
		}
	})
}
