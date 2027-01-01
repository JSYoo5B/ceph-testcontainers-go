package integration_test

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// Use the existing size-two mapping on three OSDs. A bystander can also
// allocate space for unrelated PGs, so compare it with its own report.
func checkPlacementCapacity(t *testing.T, ctx context.Context, c *ceph.Container, client testcontainers.Container, p ceph.ObjectPlacement) {
	t.Helper()
	osds, err := c.OSDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var target, control *ceph.OSDContainer
	for _, o := range osds {
		if o.ID == p.ActingPrimary {
			target = o
		}
		if !slices.Contains(p.Acting, o.ID) {
			control = o
		}
	}
	if target == nil || control == nil {
		t.Fatalf("missing target or control for %+v", p)
	}
	// The report counts whole KiB of allocated data. The object is new data of
	// 8 MiB that does not compress, and it replaces the few bytes that the
	// placement check wrote. 256 KiB is the margin for other data that the
	// cluster releases between the two reports.
	const written, margin = 8 << 20, 256 << 10
	before := nativeCapacity(t, ctx, c, target, p.FSID, 0)
	nativeCapacity(t, ctx, c, control, p.FSID, 0)
	const write = `import os, subprocess, sys
cmd = ["rados", "-p", sys.argv[1], "-N", sys.argv[2]]
payload = os.urandom(8 << 20)
subprocess.run(cmd + ["put", sys.argv[3], "-"], input=payload, check=True)
if subprocess.check_output(cmd + ["get", sys.argv[3], "-"]) != payload:
    raise RuntimeError("capacity write did not round trip")`
	harness.ExecCommand(t, ctx, client, "timeout", "60", "python3", "-c", write, p.PoolName, p.Namespace, p.Object)
	nativeCapacity(t, ctx, c, target, p.FSID, before+written-margin)
	nativeCapacity(t, ctx, c, control, p.FSID, 0)
}

// A report may advance between the two reads. Require agreement within a
// bounded window, including the data increase on the selected OSD.
func nativeCapacity(t *testing.T, parent context.Context, c *ceph.Container, o *ceph.OSDContainer, fsid string, minData uint64) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	for {
		got, err := o.Capacity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != o.ID || got.FSID != fsid || got.UUID == "" ||
			got.TotalBytes == nil || got.UsedBytes == nil || got.AvailableBytes == nil ||
			got.DataBytes == nil || got.OMAPBytes == nil || got.MetadataBytes == nil ||
			got.PGs == nil || got.UtilizationPercent == nil {
			t.Fatalf("incomplete osd.%d capacity %+v", o.ID, got)
		}
		raw, err := c.Ceph(ctx, "osd", "df", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var df struct {
			Nodes []struct {
				ID        int     `json:"id"`
				Total     uint64  `json:"kb"`
				Used      uint64  `json:"kb_used"`
				Available uint64  `json:"kb_avail"`
				Data      uint64  `json:"kb_used_data"`
				OMAP      uint64  `json:"kb_used_omap"`
				Meta      uint64  `json:"kb_used_meta"`
				PGs       uint64  `json:"pgs"`
				Percent   float64 `json:"utilization"`
			} `json:"nodes"`
		}
		if err := json.Unmarshal(raw, &df); err != nil {
			t.Fatal(err)
		}
		for _, row := range df.Nodes {
			if row.ID == o.ID && row.Total > 0 &&
				*got.TotalBytes == row.Total*1024 &&
				*got.UsedBytes == row.Used*1024 &&
				*got.AvailableBytes == row.Available*1024 &&
				*got.DataBytes == row.Data*1024 &&
				*got.OMAPBytes == row.OMAP*1024 &&
				*got.MetadataBytes == row.Meta*1024 &&
				*got.PGs == row.PGs &&
				*got.UtilizationPercent == row.Percent &&
				*got.DataBytes >= minData {
				t.Logf("osd.%d native capacity matched, data=%d bytes used=%d bytes", o.ID, *got.DataBytes, *got.UsedBytes)
				return *got.DataBytes
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("osd.%d data=%d want >=%d and agreement with %s", o.ID, *got.DataBytes, minData, raw)
		case <-time.After(time.Second):
		}
	}
}
