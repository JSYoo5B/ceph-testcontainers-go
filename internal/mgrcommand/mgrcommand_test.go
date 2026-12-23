package mgrcommand_test

import (
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

const commands = `{"cmd000":{"sig":["fs","subvolume","snapshot","info",{"name":"vol_name","type":"CephString"}],"help":""}}`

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
	ctr := &clustertest.CannedCommandContainer{Output: map[string]string{mgrcommand.DescriptionsCommand: commands}, Fail: mgrcommand.DescriptionsCommand}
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
	other := &clustertest.CannedCommandContainer{Output: map[string]string{mgrcommand.DescriptionsCommand: `{"cmd000":{"sig":["fs","subvolume","snapshot","getpath"],"help":""}}`}}
	if listed, err := mgrcommand.Listed(t.Context(), testhelper.TestCluster(other, testhelper.TestConfig{StartupTimeout: time.Second}), "fs", "subvolume", "snapshot", "getpath"); err != nil || !listed || reads(other) != 1 {
		t.Fatalf("other cluster: listed = %t, %v, reads %d", listed, err, reads(other))
	}
}

func TestHideAffectsOneCommandOnOneCluster(t *testing.T) {
	makeCluster := func() *ceph.Container {
		return testhelper.TestCluster(&clustertest.CannedCommandContainer{Output: map[string]string{mgrcommand.DescriptionsCommand: `{"a":{"sig":["fs","one"]},"b":{"sig":["fs","two"]}}`}}, testhelper.TestConfig{StartupTimeout: time.Second})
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
