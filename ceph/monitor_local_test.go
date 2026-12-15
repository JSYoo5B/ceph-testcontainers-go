package ceph

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

const monitorLocalReply = `{"name":"b","rank":1,"state":"probing","election_epoch":15,"quorum":[],"monmap":{"fsid":"` + daemonWatchFSID + `","epoch":6,"mons":[{"name":"b","rank":1},{"name":"a","rank":0}]}}`

func TestMonitorLocalStatus(t *testing.T) {
	c, _ := adminSocketCluster()
	c.bootstrap.config = []byte("[global]\nfsid = " + daemonWatchFSID + "\nmon_host = mon\n")
	c.bootstrap.keyring = []byte("confirmed")
	control := &adminLifetimeModel{id: "control", stdout: monitorLocalReply}
	c.Container = control
	world := &rotationWorld{daemonID: "monitor", started: "first"}
	m := &MonitorContainer{Container: &rotationDaemon{w: world}, owner: c, DaemonName: "b"}
	c.members.roster.addMonitor("b", m)
	var missing *MonitorContainer
	if _, err := missing.LocalStatus(t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unowned monitor: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.LocalStatus(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled observation: %v", err)
	}
	s, err := m.LocalStatus(t.Context())
	if err != nil || s.Generation == "" || s.Name != "b" || s.FSID != daemonWatchFSID ||
		s.State != "probing" || s.ElectionEpoch != 15 || s.MonMapEpoch != 6 ||
		!slices.Equal(s.Members, []string{"a", "b"}) || s.QuorumNames == nil || len(s.QuorumNames) != 0 {
		t.Fatalf("explicit empty quorum: %+v, %v", s, err)
	}
	control.stdout = strings.Replace(monitorLocalReply, `"quorum":[]`, `"quorum":[1,0]`, 1)
	control.stdout = strings.Replace(control.stdout, "probing", "peon", 1)
	formed, err := m.LocalStatus(t.Context())
	if err != nil || !slices.Equal(formed.QuorumNames, []string{"b", "a"}) || formed.Generation != s.Generation {
		t.Fatalf("formed: %+v, %v", formed, err)
	}
	control.during = func() { world.started = "second" }
	if got, err := m.LocalStatus(t.Context()); err == nil || got.QuorumNames != nil {
		t.Fatalf("restart during read: %+v, %v", got, err)
	}
	control.during = nil
	control.fail = true
	if got, err := m.LocalStatus(t.Context()); err == nil || got.QuorumNames != nil {
		t.Fatalf("socket unavailable: %+v, %v", got, err)
	}
	control.fail = false
	control.during = func() { c.members.roster.addMonitor("b", &MonitorContainer{owner: c, DaemonName: "b"}) }
	if got, err := m.LocalStatus(t.Context()); !errors.Is(err, ErrInvalidRequest) || got.QuorumNames != nil {
		t.Fatalf("replacement during read: %+v, %v", got, err)
	}
}

func TestMonitorLocalStatusMalformed(t *testing.T) {
	for _, tc := range []struct{ old, new string }{
		{`"name":"b"`, `"name":"a"`},
		{daemonWatchFSID, daemonWatchOtherFSID},
		{`"rank":1`, `"rank":0`},
		{`"state":"probing",`, ""},
		{`"election_epoch":15,`, ""},
		{`"epoch":6,`, ""},
		{`"quorum":[],`, ""},
		{`"quorum":[]`, `"quorum":[],"quorum":[]`},
		{"[]", "null"}, {"[]", "[null]"}, {"[]", "[2]"}, {"[]", "[1,1]"},
		{`"rank":0`, `"rank":1`}, {`"name":"a"`, `"name":"b"`},
		{"}}", "}"},
	} {
		data := strings.Replace(monitorLocalReply, tc.old, tc.new, 1)
		if _, err := decodeMonitorLocalStatus([]byte(data), "b", daemonWatchFSID); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}
