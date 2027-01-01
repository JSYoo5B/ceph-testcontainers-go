package mgrcommand_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

const commands = `{"cmd000":{"sig":["fs","subvolume","snapshot","info",{"name":"vol_name","type":"CephString"}],"help":""}}`

const (
	managerMap    = "mgr dump --format json"
	activeManager = `{"active_gid":4101,"active_name":"x","available":true}`
)

func reads(ctr *clustertest.CannedCommandContainer) int {
	count := 0
	for _, call := range ctr.Calls {
		if len(call) == 1 && call[0] == mgrcommand.DescriptionsCommand {
			count++
		}
	}
	return count
}

func TestListedReadsTheCommandListOncePerCluster(t *testing.T) {
	ctr := &clustertest.CannedCommandContainer{Output: map[string]string{managerMap: activeManager, mgrcommand.DescriptionsCommand: commands}, Fail: mgrcommand.DescriptionsCommand}
	cluster := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second})
	// A failed read is not kept: the next call reads again.
	for range 2 {
		if _, err := mgrcommand.Listed(t.Context(), cluster, "fs", "subvolume", "snapshot", "info"); err == nil {
			t.Fatal("a failed read reported a command list")
		}
	}
	if got := reads(ctr); got != 2 {
		t.Fatalf("failed reads = %d, want 2", got)
	}
	ctr.Fail = ""
	var wg sync.WaitGroup
	results := make([]bool, 8)
	errs := make([]error, 8)
	for i := range results {
		wg.Go(func() {
			words := []string{"fs", "subvolume", "snapshot", "info"}
			if i%2 == 1 {
				words = []string{"fs", "subvolume", "snapshot", "getpath"}
			}
			results[i], errs[i] = mgrcommand.Listed(t.Context(), cluster, words...)
		})
	}
	wg.Wait()
	for i := range results {
		if errs[i] != nil || results[i] != (i%2 == 0) {
			t.Fatalf("call %d: listed = %t, %v", i, results[i], errs[i])
		}
	}
	if got := reads(ctr); got != 3 {
		t.Fatalf("reads after concurrent calls = %d, want one more than the 2 failed reads", got)
	}
	// Another cluster reads its own list.
	other := &clustertest.CannedCommandContainer{Output: map[string]string{managerMap: activeManager, mgrcommand.DescriptionsCommand: `{"cmd000":{"sig":["fs","subvolume","snapshot","getpath"],"help":""}}`}}
	if listed, err := mgrcommand.Listed(t.Context(), testhelper.TestCluster(other, testhelper.TestConfig{StartupTimeout: time.Second}), "fs", "subvolume", "snapshot", "getpath"); err != nil || !listed || reads(other) != 1 {
		t.Fatalf("other cluster: listed = %t, %v, reads %d", listed, err, reads(other))
	}
}

func TestHideAffectsOneCommandOnOneCluster(t *testing.T) {
	makeCluster := func() *ceph.Container {
		return testhelper.TestCluster(&clustertest.CannedCommandContainer{Output: map[string]string{managerMap: activeManager, mgrcommand.DescriptionsCommand: `{"a":{"sig":["fs","one"]},"b":{"sig":["fs","two"]}}`}}, testhelper.TestConfig{StartupTimeout: time.Second})
	}
	a, b := makeCluster(), makeCluster()
	check := func(c *ceph.Container, word string, want bool) {
		t.Helper()
		got, err := mgrcommand.Listed(t.Context(), c, "fs", word)
		if err != nil || got != want {
			t.Fatalf("%s listed=%v want %v: %v", word, got, want, err)
		}
	}
	restore := mgrcommand.Hide(a, "fs", "one")
	check(a, "one", false)
	check(a, "two", true)
	check(b, "one", true)
	restore()
	check(a, "one", true)
}

// Each MGR that becomes active, also the same daemon after a restart, gives
// its own command list with one read.
func TestListedFollowsTheActiveMGR(t *testing.T) {
	ctr := &clustertest.CannedCommandContainer{Output: map[string]string{managerMap: activeManager, mgrcommand.DescriptionsCommand: `{"a":{"sig":["fs","one"]}}`}}
	cluster := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second})
	restore := mgrcommand.Hide(cluster, "fs", "hidden")
	defer restore()
	check := func(step string, one bool, want int) {
		t.Helper()
		for range 2 {
			for word, listed := range map[string]bool{"one": one, "two": !one, "hidden": false} {
				if got, err := mgrcommand.Listed(t.Context(), cluster, "fs", word); err != nil || got != listed {
					t.Fatalf("%s: %s listed = %t, %v", step, word, got, err)
				}
			}
		}
		if got := reads(ctr); got != want {
			t.Fatalf("%s: %d list reads, want %d", step, got, want)
		}
	}
	check("first MGR", true, 1)
	ctr.Output[managerMap] = `{"active_gid":4202,"active_name":"y","available":true}`
	ctr.Output[mgrcommand.DescriptionsCommand] = `{"b":{"sig":["fs","two"]},"c":{"sig":["fs","hidden"]}}`
	check("second MGR", false, 2)
	ctr.Output[managerMap] = `{"active_gid":4303,"active_name":"y","available":true}`
	check("restarted MGR", false, 3)
}

// A list read while no MGR is available is not kept, because the map does not
// name the MGR that answers.
func TestListedKeepsNoListWithoutAnAvailableMGR(t *testing.T) {
	ctr := &clustertest.CannedCommandContainer{Output: map[string]string{managerMap: `{"active_gid":0,"active_name":"","available":false}`, mgrcommand.DescriptionsCommand: commands}}
	cluster := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second})
	for want := 1; want <= 2; want++ {
		if listed, err := mgrcommand.Listed(t.Context(), cluster, "fs", "subvolume", "snapshot", "info"); err != nil || !listed || reads(ctr) != want {
			t.Fatalf("listed = %t, %v after %d reads", listed, err, reads(ctr))
		}
	}
	for _, output := range []string{"", "[]", `{"available":true}`} {
		ctr.Output[managerMap] = output
		if _, err := mgrcommand.Listed(t.Context(), cluster, "fs", "subvolume", "snapshot", "info"); err == nil || reads(ctr) != 2 {
			t.Fatalf("MGR map %q: %v after %d list reads", output, err, reads(ctr))
		}
	}
}

func TestUnsupportedNamesTheActiveMGR(t *testing.T) {
	ctr := &clustertest.CannedCommandContainer{Output: map[string]string{"tell mgr version": `{"version":"17.2.3","release":"quincy","release_type":"stable"}`}}
	cluster := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second})
	testhelper.TestSetCephVersion(cluster, "18.2.8")
	for _, want := range []string{"17.2.3", ""} {
		var refusal *ceph.OperationError
		if err := mgrcommand.Unsupported(t.Context(), cluster, "read", "fs volume info"); !errors.As(err, &refusal) || !errors.Is(err, ceph.ErrUnsupported) ||
			refusal.Target != "active MGR" || refusal.Version != want || refusal.Capability != "fs volume info" {
			t.Fatalf("refusal = %v, want the release %q", err, want)
		}
		delete(ctr.Output, "tell mgr version")
	}
}
