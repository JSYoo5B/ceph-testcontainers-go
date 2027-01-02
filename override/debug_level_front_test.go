package override

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

// TestSetDebugLevelRefusalsReturnNotAppliedHandles is the table of the refusals
// that happen before a window is opened. Every row returns a non-nil handle, a
// receipt that copies the request as given with the refusal as its reason, no
// command, and a Restore that is a no-op.
func TestSetDebugLevelRefusalsReturnNotAppliedHandles(t *testing.T) {
	good := DebugLevelSetting{Daemon: "osd.0", Name: "debug_osd", Level: "1"}
	for name, test := range map[string]struct {
		config  *testhelper.TestConfig
		nilC    bool
		ctx     func() context.Context
		setting DebugLevelSetting
		kind    error
		want    string
	}{
		"nil cluster": {nilC: true, setting: good, kind: ceph.ErrInvalidRequest, want: "the cluster is nil"},
		"ended context": {setting: good, want: "context canceled", ctx: func() context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx
		}},
		"MON":               {setting: DebugLevelSetting{Daemon: "mon.a", Name: "debug_ms", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "must be an OSD"},
		"RGW":               {setting: DebugLevelSetting{Daemon: "rgw.a", Name: "debug_ms", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "must be an OSD, MGR or MDS"},
		"unowned MGR":       {setting: DebugLevelSetting{Daemon: "mgr.z", Name: "debug_mgr", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "not a running-capable"},
		"unowned MDS":       {setting: DebugLevelSetting{Daemon: "mds.fs-a", Name: "debug_mds", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "not a running-capable"},
		"OSD option on MGR": {setting: DebugLevelSetting{Daemon: "mgr.a", Name: "debug_osd", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "select debug_ms or debug_mgr"},
		"MDS option on OSD": {setting: DebugLevelSetting{Daemon: "osd.0", Name: "debug_mds", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "select debug_ms or debug_osd"},
		"auth on MDS":       {setting: DebugLevelSetting{Daemon: "mds.fs-a", Name: "debug_auth", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "select debug_ms or debug_mds"},
		"fault flag":        {setting: DebugLevelSetting{Daemon: "osd.0", Name: "ms_blackhole_client", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "not supported"},
		"malformed":         {setting: DebugLevelSetting{Daemon: "osd.01", Name: "debug_ms", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "must be an OSD"},
		"option":            {setting: DebugLevelSetting{Daemon: "osd.0", Name: "debug_mon", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "not supported"},
		"level":             {setting: DebugLevelSetting{Daemon: "osd.0", Name: "debug_osd", Level: "100"}, kind: ceph.ErrInvalidRequest, want: "N or N/M"},
		"unknown OSD":       {setting: DebugLevelSetting{Daemon: "osd.7", Name: "debug_osd", Level: "1"}, kind: ceph.ErrInvalidRequest, want: "not a running-capable OSD"},
		"closed cluster":    {config: &testhelper.TestConfig{Closed: true, OSDs: 1}, setting: good, want: "terminated"},
	} {
		t.Run(name, func(t *testing.T) {
			native := &blocklistFixture{}
			config := testhelper.TestConfig{StartupTimeout: time.Second}
			if test.config != nil {
				config = *test.config
				config.StartupTimeout = time.Second
			}
			var c *ceph.Container
			if !test.nilC {
				c = testhelper.TestCluster(native, config)
			}
			ctx := t.Context()
			if test.ctx != nil {
				ctx = test.ctx()
			}
			h, err := SetDebugLevel(ctx, c, test.setting)
			if h == nil || err == nil {
				t.Fatalf("handle %v err %v", h, err)
			}
			if test.kind != nil && !errors.Is(err, test.kind) {
				t.Errorf("error %v is not %v", err, test.kind)
			}
			if test.want != "" && !strings.Contains(err.Error(), test.want) {
				t.Errorf("error %q lacks %q", err, test.want)
			}
			if test.nilC {
				var op *ceph.OperationError
				if !errors.As(err, &op) || op.Op != "override.SetDebugLevel" {
					t.Errorf("error %v does not carry the operation", err)
				}
			}
			receipt := h.Receipt()
			if receipt.State != DebugLevelNotApplied || receipt.Reason != err.Error() || receipt.Daemon != test.setting.Daemon ||
				receipt.Name != test.setting.Name || receipt.Requested != test.setting.Level || receipt.Applied != "" || receipt.Restored != "" ||
				receipt.Generation != "" || receipt.Prior != "" || len(receipt.Transitions) != 1 {
				t.Errorf("receipt %+v for %v", receipt, err)
			}
			if native.commands != 0 {
				t.Errorf("a refused call ran %d commands", native.commands)
			}
			ended, cancel := context.WithCancel(t.Context())
			cancel()
			if err := restoreWithin(ended, t, h); err != nil {
				t.Errorf("Restore of a not-applied window: %v", err)
			}
			if h.Receipt().State != DebugLevelNotApplied || len(h.Receipt().Transitions) != 1 {
				t.Errorf("Restore changed the receipt: %+v", h.Receipt())
			}
			if err := restoreWithin(t.Context(), t, h); err != nil {
				t.Errorf("second Restore: %v", err)
			}
		})
	}
}

// TestSetDebugLevelRefusalLeavesNoSlot shows that a refusal at the cluster
// holds no registry slot: the same window can be opened right after it.
func TestSetDebugLevelRefusalLeavesNoSlot(t *testing.T) {
	c := testhelper.TestCluster(nil, testhelper.TestConfig{StartupTimeout: time.Second})
	if _, err := SetDebugLevel(t.Context(), c, DebugLevelSetting{Daemon: "osd.7", Name: "debug_osd", Level: "1"}); err == nil {
		t.Fatal("unknown OSD accepted")
	}
	registry := overridehook.DebugWindowRegistry(c)
	if slotHeld(registry) {
		t.Fatal("a refused call kept its slot")
	}
}

// TestDebugLevelZeroHandleIsUnavailable pins what a handle without a window
// does: Receipt has no state, which Finalization records as absent, and
// Restore is an error, not a restoration.
func TestDebugLevelZeroHandleIsUnavailable(t *testing.T) {
	for name, h := range map[string]*DebugLevelHandle{"nil": nil, "zero value": {}} {
		receipt := h.Receipt()
		if receipt.State != "" || receipt.Transitions == nil || len(receipt.Transitions) != 0 {
			t.Errorf("%s: receipt %+v", name, receipt)
		}
		if err := h.Restore(t.Context()); err == nil {
			t.Errorf("%s: Restore reported success", name)
		}
	}
	if got := (DebugLevelHandle{}).String(); got != "Ceph debug level override" {
		t.Errorf("String of the zero value: %q", got)
	}
}
