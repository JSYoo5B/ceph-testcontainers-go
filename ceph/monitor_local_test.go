package ceph

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestMonitorLocalStatus(t *testing.T) {
	monitorLocalReply := observationReply(t, "mon-status")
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
		s.State != "peon" || s.ElectionEpoch != 12 || s.MonMapEpoch != 3 ||
		!slices.Equal(s.Members, []string{"a", "b", "c"}) || !slices.Equal(s.QuorumNames, []string{"a", "b", "c"}) {
		t.Fatalf("formed: %+v, %v", s, err)
	}
	control.stdout = strings.Replace(monitorLocalReply, `"quorum":[0,1,2]`, `"quorum":[]`, 1)
	control.stdout = strings.Replace(control.stdout, "peon", "probing", 1)
	empty, err := m.LocalStatus(t.Context())
	if err != nil || empty.State != "probing" || empty.QuorumNames == nil || len(empty.QuorumNames) != 0 || empty.Generation != s.Generation {
		t.Fatalf("explicit empty quorum: %+v, %v", empty, err)
	}
	control.stdout = strings.Replace(monitorLocalReply, `"quorum":[0,1,2]`, `"quorum":[1,0]`, 1)
	formed, err := m.LocalStatus(t.Context())
	if err != nil || !slices.Equal(formed.QuorumNames, []string{"b", "a"}) || formed.Generation != s.Generation {
		t.Fatalf("formed: %+v, %v", formed, err)
	}
	control.during = func() { world.started = "second" }
	if got, err := m.LocalStatus(t.Context()); !errors.Is(err, ErrSampleChanged) || got.QuorumNames != nil {
		t.Fatalf("restart during read: %+v, %v", got, err)
	}
	control.during = func() { world.started = "" }
	if _, err := m.LocalStatus(t.Context()); !errors.Is(err, ErrSampleChanged) || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("stop during read: %v", err)
	}
	if _, err := m.LocalStatus(t.Context()); !errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrSampleChanged) {
		t.Fatalf("stopped before read: %v", err)
	}
	world.started = "third"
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
	monitorLocalReply := observationReply(t, "mon-status")
	for _, tc := range []struct{ old, new string }{
		{`"name":"b"`, `"name":"a"`},
		{daemonWatchFSID, daemonWatchOtherFSID},
		{`"rank":1`, `"rank":0`},
		{`"state":"peon",`, ""},
		{`"election_epoch":12,`, ""},
		{`"epoch":3,`, ""},
		{`"quorum":[0,1,2],`, ""},
		{`"quorum":[0,1,2]`, `"quorum":[0,1,2],"quorum":[0,1,2]`},
		{"[0,1,2]", "null"}, {"[0,1,2]", "[null]"}, {"[0,1,2]", "[3]"}, {"[0,1,2]", "[1,1]"},
		{`"rank":0`, `"rank":1`}, {`"name":"a"`, `"name":"b"`},
		{"}", ""},
	} {
		data := strings.Replace(monitorLocalReply, tc.old, tc.new, 1)
		if data == monitorLocalReply {
			t.Fatalf("missing fixture field %q", tc.old)
		}
		if _, err := decodeMonitorLocalStatus([]byte(data), "b", daemonWatchFSID); err == nil {
			t.Errorf("accepted replacement of %q with %q", tc.old, tc.new)
		}
	}
}
