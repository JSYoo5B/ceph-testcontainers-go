//go:build all || (integration && features)

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// waitOSDPolicyState polls OSDStates until want, which selects one OSD,
// matches, and returns that OSD's state from the matching observation.
func waitOSDPolicyState(t *testing.T, ctx context.Context, cluster *ceph.Container, want expect.OSDs) ceph.OSDState {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last expect.OSDEvaluation
	for {
		states, err := harness.ObserveCluster(cluster).OSDStates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if last, err = want.Evaluate(states); err != nil {
			t.Fatal(err)
		}
		if last.Matched {
			for _, state := range last.Observed {
				if state.ID == want.Select[0].ID {
					return state
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("OSD state not observed: %v: %v", last, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

const osdPolicyProbe = `import rados,sys
phase=sys.argv[1]
payload=bytes(range(256))*64
c=rados.Rados(conffile="/etc/ceph/ceph.conf")
c.conf_set("rados_osd_op_timeout","10")
c.connect(timeout=10)
try:
    with c.open_ioctx("tc-osd-policy") as io:
        for n in range(64):
            name="seed-"+str(n)
            if phase=="seed": io.write_full(name,payload)
            assert io.read(name,len(payload))==payload
        io.write_full("after-"+phase,payload[::-1])
        assert io.read("after-"+phase,len(payload))==payload[::-1]
    print("OSD native payload phase passed:",phase)
finally: c.shutdown()
`

// Exercise the same monitor settings with global noout as a masking
// control. Stop only one OSD at a time to retain min_size for every PG.
func checkIndividualNoOut(t *testing.T, ctx context.Context, c *ceph.Container, selected, control *ceph.OSDContainer, probe func(string)) {
	t.Helper()
	requireBit := func(global, local bool) {
		t.Helper()
		data, err := c.Ceph(ctx, "osd", "dump", "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var dump struct {
			Flags *string
			OSDs  []struct {
				OSD   int
				State []string
			}
		}
		if err := json.Unmarshal(data, &dump); err != nil || dump.Flags == nil || slices.Contains(strings.Split(*dump.Flags, ","), "noout") != global {
			t.Fatal("unexpected global noout", err)
		}
		seen := 0
		for _, row := range dump.OSDs {
			if row.OSD != selected.ID && row.OSD != control.ID {
				continue
			}
			if !slices.Contains(row.State, "exists") || slices.Contains(row.State, "noout") != (row.OSD == selected.ID && local) {
				t.Fatalf("unexpected explicit flags: %+v", row)
			}
			seen++
		}
		if seen != 2 {
			t.Fatalf("found %d selected and control rows", seen)
		}
	}
	hold := func(h *override.OSDFlagHandle, err error) *override.OSDFlagHandle {
		t.Helper()
		t.Cleanup(func() {
			if err := h.Restore(context.Background()); err != nil {
				t.Errorf("restore noout: %v", err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	// An explicit bit set by another writer must survive a no-op lease.
	name := "osd." + strconv.Itoa(selected.ID)
	harness.CephCommand(t, ctx, c, "osd", "add-noout", name)
	existing := hold(override.SetIndividualOSDNoOut(ctx, c, selected.ID))
	if err := existing.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	requireBit(false, true)
	harness.CephCommand(t, ctx, c, "osd", "rm-noout", name)
	global := hold(override.SetOSDFlag(ctx, c, ceph.OSDFlagNoOut, true))
	requireBit(true, false)
	local := hold(override.SetIndividualOSDNoOut(ctx, c, selected.ID))
	requireBit(true, true)
	if err := global.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	requireBit(false, true)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := local.Restore(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled restore", err)
	}
	if other, err := override.SetIndividualOSDNoOut(ctx, c, selected.ID); err == nil || other.Restore(ctx) != nil {
		t.Fatal("overlapping individual noout")
	}
	states, err := harness.ObserveCluster(c).OSDStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	down := func(o *ceph.OSDContainer, in bool) expect.OSDs {
		i := slices.IndexFunc(states, func(s ceph.OSDState) bool { return s.ID == o.ID })
		if i < 0 {
			t.Fatalf("missing osd.%d", o.ID)
		}
		return expect.OSDs{Select: []ceph.OSDState{states[i]}, Up: false, In: in}
	}
	restart := func(o *ceph.OSDContainer) {
		t.Helper()
		if err := o.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := o.SetIn(ctx, true); err != nil {
			t.Fatal(err)
		}
		if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	grace := 5 * time.Second
	if err := control.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	waitOSDPolicyState(t, ctx, c, down(control, false))
	restart(control)
	if err := selected.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	waitOSDPolicyState(t, ctx, c, down(selected, true))
	// The caller sets mon_osd_down_out_interval to 3 s, and the control
	// above went out under it. Twice that interval passes before the
	// selected OSD must still be in.
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(2 * 3 * time.Second):
	}
	requireOSDs(t, ctx, c, "individual noout", down(selected, true))
	requireBit(false, true)
	probe("individual-noout")
	if err := local.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	requireBit(false, false)
	waitOSDPolicyState(t, ctx, c, down(selected, false))
	restart(selected)
	probe("individual-restored")
}
