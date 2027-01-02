package multicluster

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

func TestInitialMirrorDaemonNameSequence(t *testing.T) {
	for index, want := range map[int]string{0: "a", 1: "b", 25: "z", 26: "node-27", 27: "node-28", 99: "node-100", 199: "node-200"} {
		if got := InitialMirrorDaemonName(index); got != want {
			t.Errorf("index %d: got %q want %q", index, got, want)
		}
	}
	seen := make(map[string]int)
	for index := range 200 {
		name := InitialMirrorDaemonName(index)
		if previous, ok := seen[name]; ok {
			t.Fatalf("name %q repeated at %d and %d", name, previous, index)
		}
		seen[name] = index
		// Both mirror packages name their initial daemons with this
		// sequence and check AddDaemon names with their own rule.
		for _, rule := range []naming.MirrorDaemonRule{naming.RBDMirrorDaemons, naming.CephFSMirrorDaemons} {
			if !naming.ValidMirrorDaemonName(name, rule) {
				t.Fatalf("initial daemon name %q is refused by the rule %+v", name, rule)
			}
		}
	}
}
