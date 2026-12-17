//go:build all || integration

package integration_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// osdUpFrom returns the OSD map epoch from which the OSD's current process is
// up, or 0 while it is down.
func osdUpFrom(t *testing.T, ctx context.Context, cluster *ceph.Container, id int) int {
	t.Helper()
	osd, ok := readOSDMap(t, ctx, cluster).osd(id)
	if !ok {
		t.Fatalf("osd.%d absent from osd dump", id)
	}
	if osd.Up == 1 {
		return osd.UpFrom
	}
	return 0
}

func readOSDMap(t *testing.T, ctx context.Context, cluster *ceph.Container) osdMap {
	t.Helper()
	out, err := cluster.Ceph(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		t.Fatal("osd dump:", err)
	}
	dump, err := parseOSDMap(out)
	if err != nil {
		t.Fatalf("osd dump: %v: %.512s", err, out)
	}
	return dump
}
