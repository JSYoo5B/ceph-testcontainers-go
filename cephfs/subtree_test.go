package cephfs

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestSubtreeAuthority(t *testing.T) {
	chain := map[string]uint64{"/": 1, "/a": 10, "/a/b": 11}
	daemon := MDSDaemonStatus{Rank: 1, GID: 124}
	const row = `{"is_auth":true,"auth_first":1,"auth_second":-2,"dir":{"path":"/a","dirfrag":"0xa"}}`
	const report = "[" + row + "]"
	copyRow := strings.Replace(report, "true", "false", 1)
	read := func(primary, secondary string) (*SubtreeAuthority, error) {
		claims := map[string][]subtreeClaim{}
		if err := collectSubtrees(claims, []byte(primary), daemon, chain); err != nil {
			return nil, err
		}
		if err := collectSubtrees(claims, []byte(secondary), MDSDaemonStatus{Rank: 0}, chain); err != nil {
			return nil, err
		}
		return selectSubtree("/a/b", 41, chain, claims)
	}
	sample, err := read(`{"subtrees":`+report+"}", copyRow)
	if err != nil || sample.Boundary != "/a" || sample.Inode != 11 || len(sample.Fragments) != 1 || sample.Fragments[0].Daemon != daemon {
		t.Fatalf("covering: %+v %v", sample, err)
	}
	direct := strings.NewReplacer("/a", "/a/b", "0xa", "0xb").Replace(report)
	sample, err = read(direct, copyRow)
	if err != nil || sample.Boundary != "/a/b" {
		t.Fatalf("direct: %+v %v", sample, err)
	}
	for _, bad := range []string{"{}", "[]", "null", "[" + row + "," + row + "]", strings.Replace(report, "-2", "0", 1), strings.Replace(report, "0xa", "0xb", 1), strings.Replace(report, "/a", "/ab", 1), strings.Replace(report, "true", "null", 1), copyRow} {
		if got, err := read(bad, copyRow); err == nil || got != nil {
			t.Errorf("accepted %s: %+v", bad, got)
		}
	}
	if got, err := read(report, strings.Replace(report, ":1", ":0", 1)); err == nil || got != nil {
		t.Errorf("accepted conflicting ranks: %+v", got)
	}
}

func TestSubtreePartition(t *testing.T) {
	fragments := map[string]int{"a.001*": 0, "a.01*": 0, "a.11*": 0, "a.10*": 1, "a.000*": 1}
	if err := checkPartition(10, fragments); err != nil {
		t.Fatal(err)
	}
	delete(fragments, "a.01*")
	if err := checkPartition(10, fragments); err == nil {
		t.Fatal("accepted missing prefix")
	}
	fragments["a.00*"] = 1
	if err := checkPartition(10, fragments); err == nil {
		t.Fatal("accepted overlap with equal total size")
	}
}

func TestSubtreeScope(t *testing.T) {
	original := FilesystemStatus{FilesystemID: 4, MaxMDS: 1, Active: []MDSDaemonStatus{{Rank: 0, GID: 41}}}
	chain := map[string]uint64{"/a": 10}
	if err := checkSubtreeScope(&original, &original, chain, chain); err != nil {
		t.Fatal("rejected stable scope")
	}
	next := original
	next.Active = []MDSDaemonStatus{{Rank: 0, GID: 42}}
	if err := checkSubtreeScope(&original, &next, chain, chain); !errors.Is(err, ceph.ErrSampleChanged) {
		t.Fatal("accepted replacement daemon")
	}
	if err := checkSubtreeScope(&original, &original, chain, map[string]uint64{"/a": 11}); !errors.Is(err, ceph.ErrSampleChanged) {
		t.Fatal("accepted recreated directory")
	}
}

func TestSubtreeRefusesUnqualifiedPath(t *testing.T) {
	fs, c := newMDSWatchFixture()
	for _, p := range []string{"", "a", "/a/../b", "/a/", "/a\x00b", "/a\xff"} {
		if got, err := fs.SubtreeAuthority(t.Context(), p); got != nil || !errors.Is(err, ceph.ErrInvalidRequest) || c.dumpCount() != 0 {
			t.Fatalf("path %q: %+v, %v", p, got, err)
		}
	}
}

func TestSubtreeRefusesAnUnownedRank(t *testing.T) {
	owned := MDSDaemonStatus{Name: "a", Rank: 0, GID: 41, State: "up:active", Owned: true}
	foreign := MDSDaemonStatus{Name: "b", Rank: 1, GID: 42, State: "up:active"}
	if daemons, err := subtreeRanks(&FilesystemStatus{MaxMDS: 1, Active: []MDSDaemonStatus{owned}}); err != nil || len(daemons) != 1 || daemons[0] != owned {
		t.Fatalf("owned rank: %+v %v", daemons, err)
	}
	for name, status := range map[string]FilesystemStatus{
		"unowned rank":       {MaxMDS: 2, Active: []MDSDaemonStatus{owned, foreign}},
		"incomplete members": {MaxMDS: 2, Active: []MDSDaemonStatus{owned}},
	} {
		if _, err := subtreeRanks(&status); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	fs, ctr, _, _ := readOnlyFixture(t)
	ctr.active[0].Name = "foreign"
	if got, err := fs.SubtreeAuthority(t.Context(), "/data"); got != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("unowned rank: %+v, %v", got, err)
	}
	for _, call := range ctr.Calls {
		if strings.Contains(strings.Join(call, " "), "subtrees") {
			t.Fatalf("read subtrees of an unowned rank: %q", call)
		}
	}
}
