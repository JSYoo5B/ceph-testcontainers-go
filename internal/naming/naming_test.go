package naming

import (
	"strings"
	"testing"
)

// TestValidMirrorDaemonName runs the names on which the two mirror packages
// differ through both rules. cephfs/mirror admits dots and a leading hyphen;
// rbd/mirror admits neither.
func TestValidMirrorDaemonName(t *testing.T) {
	cephfs, rbd := CephFSMirrorDaemons, RBDMirrorDaemons
	for _, c := range []struct {
		name        string
		cephfs, rbd bool
	}{
		{"a", true, true},
		{"node-27", true, true},
		{"receiver_B", true, true},
		{"_a", true, true},
		{"a-", true, true},
		{strings.Repeat("a", 63), true, true},
		{"a.b", true, false},
		{".a", true, false},
		{"-a", true, false},
		{"-.", true, false},
		{"", false, false},
		{strings.Repeat("a", 64), false, false},
		{"a b", false, false},
		{"a/b", false, false},
		{"a+b", false, false},
		{"ä", false, false},
	} {
		if got := ValidMirrorDaemonName(c.name, cephfs); got != c.cephfs {
			t.Errorf("cephfs rule, %q: %v", c.name, got)
		}
		if got := ValidMirrorDaemonName(c.name, rbd); got != c.rbd {
			t.Errorf("rbd rule, %q: %v", c.name, got)
		}
	}
}

// TestValidPoolReference compares both rules with the ones they replace:
// ExistingPool alone, and the rbd/mirror Config.Pool rule as it was written.
func TestValidPoolReference(t *testing.T) {
	released := func(pool string) bool {
		return !(pool == "" || strings.HasPrefix(pool, "-") || strings.ContainsAny(pool, "/ \t\r\n"))
	}
	cli := PoolReferenceRule{CLIArgument: true}
	for _, c := range []struct {
		name          string
		existing, cli bool
	}{
		{"images", true, true},
		{".mgr", true, true},
		{"a.b-c_d", true, true},
		{strings.Repeat("a", 128), true, true},
		{strings.Repeat("a", 129), false, true},
		{"pool@x", false, true},
		{"pool+1", false, true},
		{"poolé", false, true},
		{"", false, false},
		{"-pool", false, false},
		{"a/b", false, false},
		{"a b", false, false},
		{"a\tb", false, false},
		{"a\nb", false, false},
		{"a\rb", false, false},
	} {
		if got := ValidPoolReference(c.name, PoolReferenceRule{}); got != c.existing || got != ExistingPool.MatchString(c.name) {
			t.Errorf("ExistingPool rule, %q: %v", c.name, got)
		}
		if got := ValidPoolReference(c.name, cli); got != c.cli || got != released(c.name) {
			t.Errorf("CLI argument rule, %q: %v", c.name, got)
		}
	}
}
