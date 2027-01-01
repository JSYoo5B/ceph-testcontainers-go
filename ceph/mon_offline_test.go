package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
)

func TestMonOfflineHandlesRefuseStaleForeignAndIncompleteStores(t *testing.T) {
	c := &Container{}
	store, err := c.monStores.Begin("b")
	if err != nil {
		t.Fatal(err)
	}
	store.Phase = monstore.Bound
	d := &DetachedMonitor{cluster: c, name: "b", store: store, ready: true}
	c.monitorTopology().recordDetachedMonitor(d)
	if err := c.currentDetachedMonitor(d); err != nil {
		t.Fatal(err)
	}
	other := &Container{}
	if err := other.currentDetachedMonitor(d); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("foreign handle: %v", err)
	}
	d.ready = false
	if err := c.currentDetachedMonitor(d); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("incomplete detach: %v", err)
	}
	d.ready = true
	store.Attachment = &monstore.Attachment{ID: "new-generation"}
	if err := c.currentDetachedMonitor(d); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("attached generation: %v", err)
	}
	store.Attachment = nil
	c.monitorTopology().forgetDetachedMonitor("b")
	if err := c.currentDetachedMonitor(d); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("consumed handle: %v", err)
	}
}

func TestMonOfflineRefusesUnsupportedOrUnownedDaemonBeforeDocker(t *testing.T) {
	c := &Container{}
	m := &MonitorContainer{owner: c, DaemonName: "b"}
	if _, err := m.Detach(context.Background()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unsupported storage: %v", err)
	}
	c.settings.monitorVolume = true
	if _, err := m.Detach(context.Background()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unowned daemon: %v", err)
	}
	var d *DetachedMonitor
	if _, err := d.Reopen(t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("nil reopen: %v", err)
	}
	if _, err := d.OpenOfflineTool(t.Context(), "image"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("nil tool: %v", err)
	}
}

func TestMonOfflineRefusesChangedNativeMembership(t *testing.T) {
	d := &DetachedMonitor{name: "b", fsid: "original-cluster", member: quorumMember{Name: "b"}}
	var status QuorumStatus
	status.MonMap.FSID = d.fsid
	status.MonMap.Mons = append(status.MonMap.Mons, d.member)
	if err := d.checkMonmap(status); err != nil {
		t.Fatal(err)
	}
	status.MonMap.FSID = "foreign-cluster"
	if err := d.checkMonmap(status); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("foreign cluster: %v", err)
	}
	status.MonMap.FSID = d.fsid
	status.MonMap.Mons = nil
	if err := d.checkMonmap(status); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("removed member: %v", err)
	}
	status.MonMap.Mons = append(status.MonMap.Mons, d.member)
	status.MonMap.Mons[0].PublicAddrs.Addrvec = append(status.MonMap.Mons[0].PublicAddrs.Addrvec, struct {
		Type string `json:"type"`
		Addr string `json:"addr"`
	}{Type: "v2", Addr: "192.0.2.10:3300/0"})
	if err := d.checkMonmap(status); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("changed address: %v", err)
	}
}

func TestMonOfflinePendingDetachFencesOtherHandleOperations(t *testing.T) {
	c := &Container{}
	m := &MonitorContainer{owner: c, DaemonName: "b"}
	c.members.roster.addMonitor("b", m)
	d := &DetachedMonitor{cluster: c, name: "b", source: m}
	c.monitorTopology().recordDetachedMonitor(d)
	if _, err := c.monitorTopology().currentMonitor(m); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("pending detach left the old MON usable: %v", err)
	}
}

func TestCoordinatedMonitorOutageFencesPartialGroups(t *testing.T) {
	c := &Container{}
	g := &DetachedMonitors{}
	for _, name := range []string{"a", "b", "c"} {
		store, err := c.monStores.Begin(name)
		if err != nil {
			t.Fatal(err)
		}
		store.Phase = monstore.Bound
		d := &DetachedMonitor{cluster: c, name: name, store: store, group: g, ready: true}
		g.members = append(g.members, d)
		c.monitorTopology().recordDetachedMonitor(d)
	}
	handles := g.Monitors()
	handles[0] = nil
	if err := g.checkGroup(c, true); err != nil {
		t.Fatal(err)
	}
	first, last := g.members[0], g.members[2]
	refused := func(err error) {
		t.Helper()
		if !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("expected invalid request, got %v", err)
		}
	}
	_, err := first.Reopen(t.Context())
	refused(err)
	last.ready = false
	_, err = first.OpenOfflineTool(t.Context(), "image")
	refused(err)
	err = g.Reopen(t.Context())
	refused(err)
	if !strings.Contains(err.Error(), "Terminate") || strings.Contains(err.Error(), "retry Detach") {
		t.Fatal(err)
	}
	last.ready = true
	last.tool = &MonitorOfflineTool{}
	refused(g.Reopen(t.Context()))
	last.tool = nil
	c.monitorTopology().forgetDetachedMonitor(first.name)
	refused(g.Reopen(t.Context()))
	_, err = last.OpenOfflineTool(t.Context(), "image")
	refused(err)
}

func TestRecoveryOSDRejectsUnpreparedAndChangedGenerations(t *testing.T) {
	f := newRetainedFixture(t)
	c := f.cluster
	ctx := t.Context()
	d, err := osdHandle(t, ctx, c, 3).Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	store, err := c.monStores.Begin("b")
	if err != nil {
		t.Fatal(err)
	}
	store.Phase = monstore.Bound
	g := &DetachedMonitors{}
	mon := &DetachedMonitor{group: g, cluster: c, name: "b", store: store, ready: true}
	g.members = []*DetachedMonitor{mon}
	c.monitorTopology().recordDetachedMonitor(mon)
	refuse := func(handle *DetachedOSD) {
		t.Helper()
		if tool, err := g.OpenOSDOfflineTool(ctx, handle, "image", "maps"); tool != nil || !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("collector admitted or reached Docker: %v", err)
		}
	}
	refuse(d)
	g.prepared = map[*DetachedOSD]osdStoreIdentity{d: d.store}
	refuse(&DetachedOSD{cluster: &Container{}})
	stale := *d
	refuse(&stale)
	mon.ready = false
	refuse(d)
	mon.ready = true
	f.helper.write("block", "a longer synthetic block")
	reads := f.control.keyReads
	refuse(d)
	if reads != f.control.keyReads || d.offlineTool != nil || d.reopened {
		t.Fatal("offline rejection queried the MON key or consumed the OSD")
	}
}

func TestRecoveryInspectionFailures(t *testing.T) {
	for _, reason := range []string{"store.db", "keyring", "kv_backend"} {
		_, err := inspectionOutput("sh", NativeCommandResult{ExitCode: 64, Stdout: []byte(reason)})
		if !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), reason) {
			t.Fatal(reason, err)
		}
	}
	for _, code := range []int{1, 2, 3, 64, 139} {
		_, err := inspectionOutput("sh", NativeCommandResult{ExitCode: code, Stderr: []byte("RocksDB unavailable")})
		var failure *NativeFailure
		if errors.Is(err, ErrInvalidRequest) || !errors.As(err, &failure) || failure.ExitCode != code || !strings.Contains(failure.Reason, "RocksDB") {
			t.Fatal(code, err)
		}
	}
	for _, r := range []NativeCommandResult{{TimedOut: true}, {StdoutTruncated: true}, {StderrTruncated: true}} {
		if _, err := inspectionOutput("sh", r); !errors.Is(err, ErrNativeCommandIncomplete) {
			t.Fatal(err)
		}
	}
}

func TestReopenPreservesRefreshedControlBeforeStoreCheck(t *testing.T) {
	c, control := newMonitorConfigFixture()
	store, err := c.monStores.Begin("b")
	if err != nil {
		t.Fatal(err)
	}
	// No endpoint: stop at the offline volume check, before Docker.
	store.Phase = monstore.Bound
	d := &DetachedMonitor{cluster: c, name: "b", store: store, ready: true, survivors: "[v2:192.0.2.1:3300]"}
	c.monitorTopology().recordDetachedMonitor(d)
	if _, err := d.Reopen(t.Context()); err == nil || !strings.Contains(err.Error(), "not exclusively offline") || control.writes != 0 || control.reads != 0 {
		t.Fatalf("Reopen touched the current control file before checking the store: reads=%d writes=%d err=%v", control.reads, control.writes, err)
	}
}

func TestDetachRetryUsesCurrentSurvivorsAndMajority(t *testing.T) {
	c, control := newMonitorConfigFixture()
	d := &DetachedMonitor{name: "b", survivors: "old"}
	if err := c.refreshDetachSurvivors(t.Context(), d, true); err != nil || !strings.Contains(d.survivors, ":3313") || strings.Contains(d.survivors, ":3312") {
		t.Fatalf("current survivors %q: %v", d.survivors, err)
	}
	last := d.survivors
	control.native = []byte(strings.Replace(string(control.native), `"a","b","c"`, `"a","b"`, 1))
	if err := c.refreshDetachSurvivors(t.Context(), d, false); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("retry without majority: %v", err)
	}
	control.native = nil
	if err := c.refreshDetachSurvivors(t.Context(), d, true); err != nil || d.survivors != last {
		t.Fatalf("gone without quorum: %q %v", d.survivors, err)
	}
	if err := c.offlineMonitorControl(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	writes := control.writes
	if err := c.refreshDetachSurvivors(t.Context(), d, true); err != nil {
		t.Fatal(err)
	}
	if err := c.offlineMonitorControl(t.Context(), d); err != nil || control.writes != writes {
		t.Fatalf("replayed obsolete addresses: writes=%d err=%v", control.writes, err)
	}
}

func TestOfflineToolCloseOwnership(t *testing.T) {
	c := &Container{}
	mon := &DetachedMonitor{cluster: c, store: &monstore.Volume{}}
	osd := &DetachedOSD{cluster: c}
	m := &MonitorOfflineTool{detached: mon, tool: &offlineStoreTool{}}
	o := &OSDOfflineTool{detached: osd, tool: &offlineStoreTool{}}
	mon.tool, osd.offlineTool = m, o
	mCopy, oCopy := *m, *o
	for _, tc := range []struct {
		name                  string
		closeCopy, closeOwner func(context.Context) error
		closeWith             func(context.Context, func(context.Context) error) error
		owned, free           func() bool
		reserve               func()
	}{
		{"MON", mCopy.Close, m.Close, m.closeWith, func() bool { return mon.tool == m }, func() bool { return mon.tool == nil }, func() { mon.tool = &MonitorOfflineTool{detached: mon} }},
		{"OSD", oCopy.Close, o.Close, o.closeWith, func() bool { return osd.offlineTool == o }, func() bool { return osd.offlineTool == nil }, func() { osd.offlineTool = &OSDOfflineTool{detached: osd} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if err := tc.closeCopy(ctx); !errors.Is(err, ErrInvalidRequest) || !tc.owned() {
				t.Fatalf("copy before removal: %v", err)
			}
			failure := errors.New("removal failed")
			if err := tc.closeWith(ctx, func(context.Context) error { return failure }); !errors.Is(err, failure) || !tc.owned() {
				t.Fatalf("failed removal: %v", err)
			}
			if err := tc.closeWith(ctx, func(context.Context) error { return nil }); err != nil || !tc.free() {
				t.Fatalf("retry: %v", err)
			}
			tc.reserve()
			if err := tc.closeOwner(ctx); err != nil || tc.free() {
				t.Fatalf("repeat: %v", err)
			}
			if err := tc.closeCopy(ctx); !errors.Is(err, ErrInvalidRequest) || tc.free() {
				t.Fatalf("stale copy: %v", err)
			}
		})
	}
}
