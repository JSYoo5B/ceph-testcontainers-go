package expect

import (
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

var (
	mdsZero = cephfs.MDSDaemonStatus{Name: "a", Rank: 0, GID: 100, State: "up:active", Owned: true}
	mdsOne  = cephfs.MDSDaemonStatus{Name: "b", Rank: 1, GID: 101, State: "up:active", Owned: true}
)

// tenantAuthority is a direct observation of /tenant, split at unequal depths
// and entirely on rank 1.
func tenantAuthority() cephfs.SubtreeAuthority {
	o := cephfs.SubtreeAuthority{FilesystemID: 3, Path: "/tenant", Inode: 10, Boundary: "/tenant"}
	for _, fragment := range []string{"0xa.11*", "0xa.001*", "0xa.01*", "0xa.10*", "0xa.000*"} {
		o.Fragments = append(o.Fragments, cephfs.SubtreeFragment{Dirfrag: fragment, Daemon: mdsOne})
	}
	return o
}

var tenantOwner = SubtreeOwner{FilesystemID: 3, Path: "/tenant", Inode: 10, Rank: 1, GID: 101}

func TestSubtreeOwnerMatchesEveryFragment(t *testing.T) {
	whole := tenantAuthority()
	whole.Fragments = []cephfs.SubtreeFragment{{Dirfrag: "0xa", Daemon: mdsOne}}
	unpinned := tenantOwner
	unpinned.GID = 0
	root := cephfs.SubtreeAuthority{FilesystemID: 3, Path: "/", Inode: 1, Boundary: "/", Fragments: []cephfs.SubtreeFragment{{Dirfrag: "0x1", Daemon: mdsZero}}}
	for name, test := range map[string]struct {
		want     SubtreeOwner
		observed cephfs.SubtreeAuthority
	}{
		"split":      {tenantOwner, tenantAuthority()},
		"whole":      {tenantOwner, whole},
		"any daemon": {unpinned, tenantAuthority()},
		"root":       {SubtreeOwner{FilesystemID: 3, Path: "/", Inode: 1}, root},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := test.want.Evaluate(test.observed)
			if err != nil || !got.Matched || len(got.Mismatches) != 0 {
				t.Fatalf("%v %v", got, err)
			}
			first := test.observed.Fragments[0]
			got.Observed.Fragments[0].Dirfrag = "changed"
			if test.observed.Fragments[0] != first {
				t.Fatal("the result shares its fragments with the observation")
			}
		})
	}
}

func TestSubtreeOwnerReportsEachDifference(t *testing.T) {
	type mismatch = SubtreeOwnerMismatch
	restarted := mdsOne
	restarted.GID = 140
	for name, test := range map[string]struct {
		change func(*cephfs.SubtreeAuthority)
		want   []mismatch
	}{
		// The first fragment is on the expected rank.
		"mixed owners": {func(o *cephfs.SubtreeAuthority) { o.Fragments[1].Daemon, o.Fragments[3].Daemon = mdsZero, mdsZero }, []mismatch{
			{SubtreeOwnerMismatchRank, "0xa.001*", "1", "0"}, {SubtreeOwnerMismatchRank, "0xa.10*", "1", "0"},
		}},
		"other daemon on the rank": {func(o *cephfs.SubtreeAuthority) {
			o.Fragments = []cephfs.SubtreeFragment{{Dirfrag: "0xa", Daemon: restarted}}
		}, []mismatch{{SubtreeOwnerMismatchGID, "0xa", "101", "140"}}},
		"recreated directory": {func(o *cephfs.SubtreeAuthority) {
			o.Inode, o.Fragments = 11, []cephfs.SubtreeFragment{{Dirfrag: "0xb", Daemon: mdsOne}}
		}, []mismatch{{SubtreeOwnerMismatchInode, "", "0xa", "0xb"}}},
		// The ancestor is on the expected rank and daemon.
		"covering ancestor": {func(o *cephfs.SubtreeAuthority) {
			o.Boundary, o.Fragments = "/", []cephfs.SubtreeFragment{{Dirfrag: "0x1", Daemon: mdsOne}}
		}, []mismatch{{SubtreeOwnerMismatchBoundary, "", "/tenant", "/"}}},
		// Nothing says which fragment holds the directory.
		"split ancestor": {func(o *cephfs.SubtreeAuthority) {
			o.Boundary, o.Fragments = "/", []cephfs.SubtreeFragment{{Dirfrag: "0x1.0*", Daemon: mdsZero}, {Dirfrag: "0x1.1*", Daemon: mdsOne}}
		}, []mismatch{{SubtreeOwnerMismatchBoundary, "", "/tenant", "/"}}},
		"other scope": {func(o *cephfs.SubtreeAuthority) { o.FilesystemID, o.Path, o.Boundary = 4, "/other", "/other" }, []mismatch{
			{SubtreeOwnerMismatchFilesystem, "", "3", "4"}, {SubtreeOwnerMismatchPath, "", "/tenant", "/other"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			observed := tenantAuthority()
			test.change(&observed)
			got, err := tenantOwner.Evaluate(observed)
			if err != nil || got.Matched || !reflect.DeepEqual(got.Mismatches, test.want) {
				t.Fatalf("error %v\n got %+v\nwant %+v", err, got.Mismatches, test.want)
			}
		})
	}
}

func TestSubtreeOwnerRefusesAMalformedObservation(t *testing.T) {
	other := mdsOne
	other.GID = 140
	for name, change := range map[string]func(*cephfs.SubtreeAuthority){
		"zero":                    func(o *cephfs.SubtreeAuthority) { *o = cephfs.SubtreeAuthority{} },
		"no fragments":            func(o *cephfs.SubtreeAuthority) { o.Fragments = nil },
		"missing fragment":        func(o *cephfs.SubtreeAuthority) { o.Fragments = o.Fragments[1:] },
		"repeated fragment":       func(o *cephfs.SubtreeAuthority) { o.Fragments = append(o.Fragments, o.Fragments[0]) },
		"hole and overlap":        func(o *cephfs.SubtreeAuthority) { o.Fragments[2].Dirfrag = "0xa.00*" },
		"foreign fragment":        func(o *cephfs.SubtreeAuthority) { o.Fragments[2].Dirfrag = "0xb.01*" },
		"other inode":             func(o *cephfs.SubtreeAuthority) { o.Inode = 11 },
		"ancestor of itself":      func(o *cephfs.SubtreeAuthority) { o.Boundary = "/" },
		"unrelated boundary":      func(o *cephfs.SubtreeAuthority) { o.Boundary = "/ten" },
		"unclean path":            func(o *cephfs.SubtreeAuthority) { o.Path, o.Boundary = "/tenant/", "/tenant/" },
		"no daemon":               func(o *cephfs.SubtreeAuthority) { o.Fragments[0].Daemon = cephfs.MDSDaemonStatus{} },
		"inactive daemon":         func(o *cephfs.SubtreeAuthority) { o.Fragments[0].Daemon.State = "up:rejoin" },
		"two daemons on one rank": func(o *cephfs.SubtreeAuthority) { o.Fragments[0].Daemon = other },
	} {
		observed := tenantAuthority()
		change(&observed)
		if got, err := tenantOwner.Evaluate(observed); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestSubtreeOwnerRefusesAnInvalidExpectation(t *testing.T) {
	for name, change := range map[string]func(*SubtreeOwner){
		"zero":          func(e *SubtreeOwner) { *e = SubtreeOwner{} },
		"no filesystem": func(e *SubtreeOwner) { e.FilesystemID = 0 },
		"no path":       func(e *SubtreeOwner) { e.Path = "" },
		"relative path": func(e *SubtreeOwner) { e.Path = "tenant" },
		"unclean path":  func(e *SubtreeOwner) { e.Path = "/tenant/../tenant" },
		"no inode":      func(e *SubtreeOwner) { e.Inode = 0 },
		"negative rank": func(e *SubtreeOwner) { e.Rank = -1 },
	} {
		want := tenantOwner
		change(&want)
		if _, err := want.Evaluate(tenantAuthority()); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSubtreeOwnerSummary(t *testing.T) {
	observed := tenantAuthority()
	observed.Fragments[1].Daemon = mdsZero
	got, err := tenantOwner.Evaluate(observed)
	if want := "subtree /tenant want rank 1 gid 101 in 5 fragments of /tenant: fragment 0xa.001* rank: want 1, observed 0"; err != nil || got.String() != want {
		t.Fatalf("%v\n got %q\nwant %q", err, got, want)
	}
}
