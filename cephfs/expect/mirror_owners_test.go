package expect

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

var (
	ownerA = cephfsmirror.DaemonIdentity{DaemonName: "a", ContainerID: "ca"}
	ownerB = cephfsmirror.DaemonIdentity{DaemonName: "b", ContainerID: "cb"}
	ownerC = cephfsmirror.DaemonIdentity{DaemonName: "c", ContainerID: "cc"}
)

func mirrorSelection(directories ...string) cephfsmirror.DirectorySelection {
	s := cephfsmirror.DirectorySelection{
		SourceFilesystem: "source", DestinationFilesystem: "destination", SourceFilesystemID: 1, DestinationFilesystemID: 2,
		PeerID: "peer", PeerGeneration: 1,
	}
	for _, directory := range directories {
		s.Directories = append(s.Directories, cephfsmirror.DirectoryRegistration{Directory: directory, Generation: 1})
	}
	return s
}

// mirrorOwned is an observation in which each member serves the directories
// after its name. Members a, b and c exist in every one.
func mirrorOwned(owned map[cephfsmirror.DaemonIdentity][]string) cephfsmirror.DirectoryAssignments {
	o := cephfsmirror.DirectoryAssignments{}
	var directories []string
	for _, member := range []cephfsmirror.DaemonIdentity{ownerA, ownerB, ownerC} {
		instance := "instance-" + member.DaemonName
		o.Daemons = append(o.Daemons, cephfsmirror.DaemonObservation{DaemonIdentity: member, InstanceID: instance})
		for _, directory := range owned[member] {
			directories = append(directories, directory)
			o.Assignments = append(o.Assignments, cephfsmirror.DirectoryAssignment{Directory: directory, MappingState: "mapped", InstanceID: instance, Owner: member})
		}
	}
	slices.Sort(directories)
	slices.SortFunc(o.Assignments, func(a, b cephfsmirror.DirectoryAssignment) int { return strings.Compare(a.Directory, b.Directory) })
	o.Selection = mirrorSelection(directories...)
	return o
}

func TestMirrorOwnersMatchesTakeoverAndAnySplit(t *testing.T) {
	for name, test := range map[string]struct {
		owners   []cephfsmirror.DaemonIdentity
		observed cephfsmirror.DirectoryAssignments
	}{
		"takeover":    {[]cephfsmirror.DaemonIdentity{ownerB}, mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerB: {"/a", "/b", "/c"}})},
		"split":       {[]cephfsmirror.DaemonIdentity{ownerB, ownerA}, mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a"}, ownerB: {"/b", "/c"}})},
		"other split": {[]cephfsmirror.DaemonIdentity{ownerA, ownerB}, mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/b", "/c"}, ownerB: {"/a"}})},
		// /z is observed but not selected, so its owner does not matter.
		"more observed": {[]cephfsmirror.DaemonIdentity{ownerA}, mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a", "/b", "/c"}, ownerC: {"/z"}})},
	} {
		t.Run(name, func(t *testing.T) {
			// Neither order of the expectation nor of the observation matters.
			want := MirrorOwners{Selection: mirrorSelection("/c", "/a", "/b"), Owners: test.owners}
			slices.Reverse(test.observed.Assignments)
			got, err := want.Evaluate(test.observed)
			if err != nil || !got.Matched || len(got.Mismatches) != 0 {
				t.Fatalf("%v %v", got, err)
			}
			got.Observed.Assignments[0].Directory, got.Expectation.Owners[0].DaemonName = "changed", "changed"
			if test.observed.Assignments[0].Directory == "changed" || test.owners[0].DaemonName == "changed" {
				t.Fatal("the result shares a slice with its inputs")
			}
		})
	}
}

func TestMirrorOwnersReportsEachDifference(t *testing.T) {
	both := []cephfsmirror.DaemonIdentity{ownerA, ownerB}
	split := map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a"}, ownerB: {"/b"}}
	for name, test := range map[string]struct {
		owners []cephfsmirror.DaemonIdentity
		owned  map[cephfsmirror.DaemonIdentity][]string
		change func(*cephfsmirror.DirectoryAssignments)
		want   []MirrorOwnersMismatch
	}{
		// Both daemons serve something, but b serves only an unselected path.
		"owner of other paths only": {both, map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a", "/b"}, ownerB: {"/z"}}, nil, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchUnused, "daemon b", "at least one selected directory", "none"},
		}},
		"unexpected owner": {both, map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a"}, ownerC: {"/b"}}, nil, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchUnexpectedOwner, "/b", "daemon a or daemon b", "daemon c in container cc"},
			{MirrorOwnersMismatchUnused, "daemon b", "at least one selected directory", "none"},
		}},
		"foreign instance": {[]cephfsmirror.DaemonIdentity{ownerA}, split, func(o *cephfsmirror.DirectoryAssignments) {
			o.Assignments[1].Owner, o.Assignments[1].InstanceID = cephfsmirror.DaemonIdentity{}, "77"
		}, []MirrorOwnersMismatch{{MirrorOwnersMismatchUnexpectedOwner, "/b", "daemon a", "foreign instance 77"}}},
		"unmapped": {[]cephfsmirror.DaemonIdentity{ownerA}, split, func(o *cephfsmirror.DirectoryAssignments) {
			o.Assignments[1] = cephfsmirror.DirectoryAssignment{Directory: "/b", MappingState: "unassociated"}
		}, []MirrorOwnersMismatch{{MirrorOwnersMismatchUnmapped, "/b", "daemon a", "unassociated"}}},
		"unconfirmed": {[]cephfsmirror.DaemonIdentity{ownerA}, split, func(o *cephfsmirror.DirectoryAssignments) {
			o.Assignments[1] = cephfsmirror.DirectoryAssignment{Directory: "/b", MappingState: "mapped", InstanceID: "9", Problem: "changed"}
		}, []MirrorOwnersMismatch{{MirrorOwnersMismatchUnavailable, "/b", "daemon a", "changed"}}},
		"stopped owner": {both, split, func(o *cephfsmirror.DirectoryAssignments) {
			o.Assignments[1] = cephfsmirror.DirectoryAssignment{Directory: "/b", MappingState: "mapped", InstanceID: "9", Problem: "unknown"}
			o.Daemons[1] = cephfsmirror.DaemonObservation{DaemonIdentity: ownerB, Problem: "stopped"}
		}, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchUnavailable, "/b", "daemon a or daemon b", "unknown"},
			{MirrorOwnersMismatchUnavailable, "daemon b", "at least one selected directory", "stopped"},
		}},
		"not observed": {[]cephfsmirror.DaemonIdentity{ownerA}, map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a"}}, nil, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchUnavailable, "/b", "daemon a", "directory not in the observation"},
		}},
		// A process of the same name in another container is another owner.
		"replaced process": {[]cephfsmirror.DaemonIdentity{{DaemonName: "a", ContainerID: "old"}}, map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a", "/b"}}, nil, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchUnexpectedOwner, "/a", "daemon a", "daemon a in container ca"},
			{MirrorOwnersMismatchUnexpectedOwner, "/b", "daemon a", "daemon a in container ca"},
			{MirrorOwnersMismatchNotMember, "daemon a", "container old", "container ca"},
		}},
		"removed process": {[]cephfsmirror.DaemonIdentity{ownerA, {DaemonName: "d", ContainerID: "cd"}}, map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a", "/b"}}, nil, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchNotMember, "daemon d", "container cd", "no daemon of that name"},
		}},
		// The owners are right, but the observation is of something else, so
		// only the scope is reported.
		"another scope": {[]cephfsmirror.DaemonIdentity{ownerC}, split, func(o *cephfsmirror.DirectoryAssignments) {
			o.Selection.DestinationFilesystemID, o.Selection.PeerGeneration, o.Selection.Directories[1].Generation = 5, 2, 3
		}, []MirrorOwnersMismatch{
			{MirrorOwnersMismatchFilesystem, "", "source@1 to destination@2", "source@1 to destination@5"},
			{MirrorOwnersMismatchPeer, "", "peer generation 1", "peer generation 2"},
			{MirrorOwnersMismatchRegistration, "/b", "generation 1", "generation 3"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			observed := mirrorOwned(test.owned)
			if test.change != nil {
				test.change(&observed)
			}
			got, err := MirrorOwners{Selection: mirrorSelection("/a", "/b"), Owners: test.owners}.Evaluate(observed)
			if err != nil || got.Matched || !reflect.DeepEqual(got.Mismatches, test.want) {
				t.Fatalf("error %v\n got %+v\nwant %+v", err, got.Mismatches, test.want)
			}
		})
	}
}

// A member outside Owners that could not be observed does not fail a takeover,
// but stays in the diagnostic.
func TestMirrorOwnersKeepsAnUnavailableBystander(t *testing.T) {
	observed := mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerB: {"/a"}})
	observed.Daemons[0] = cephfsmirror.DaemonObservation{DaemonIdentity: ownerA, Problem: "stopped"}
	got, err := MirrorOwners{Selection: mirrorSelection("/a"), Owners: []cephfsmirror.DaemonIdentity{ownerB}}.Evaluate(observed)
	if err != nil || !got.Matched {
		t.Fatalf("%v %v", got, err)
	}
	if want := "mirror owners want 1 directories on [b], daemon a unavailable (stopped): match"; got.String() != want {
		t.Fatalf("summary:\n got %q\nwant %q", got, want)
	}
}

func TestMirrorOwnersRefusesAnInvalidExpectation(t *testing.T) {
	observed := mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a", "/b"}})
	noPeer := mirrorSelection("/a")
	noPeer.PeerID = ""
	for name, want := range map[string]MirrorOwners{
		"zero":               {},
		"no directory":       {Selection: mirrorSelection(), Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"repeated directory": {Selection: mirrorSelection("/a", "/a"), Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"two spellings":      {Selection: mirrorSelection("/a", "/./a"), Owners: []cephfsmirror.DaemonIdentity{ownerA, ownerB}},
		"trailing slash":     {Selection: mirrorSelection("/a/"), Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"relative directory": {Selection: mirrorSelection("a"), Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"no path":            {Selection: mirrorSelection(""), Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"NUL in a path":      {Selection: mirrorSelection("/a\x00"), Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"no peer":            {Selection: noPeer, Owners: []cephfsmirror.DaemonIdentity{ownerA}},
		"no owner":           {Selection: mirrorSelection("/a")},
		"incomplete owner":   {Selection: mirrorSelection("/a"), Owners: []cephfsmirror.DaemonIdentity{{DaemonName: "a"}}},
		"repeated owner":     {Selection: mirrorSelection("/a", "/b"), Owners: []cephfsmirror.DaemonIdentity{ownerA, ownerA}},
		"one name twice":     {Selection: mirrorSelection("/a", "/b"), Owners: []cephfsmirror.DaemonIdentity{ownerA, {DaemonName: "a", ContainerID: "old"}}},
		"more owners":        {Selection: mirrorSelection("/a"), Owners: []cephfsmirror.DaemonIdentity{ownerA, ownerB}},
	} {
		if _, err := want.Evaluate(observed); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestMirrorOwnersRefusesAMalformedObservation(t *testing.T) {
	for name, change := range map[string]func(*cephfsmirror.DirectoryAssignments){
		"zero":                  func(o *cephfsmirror.DirectoryAssignments) { *o = cephfsmirror.DirectoryAssignments{} },
		"repeated assignment":   func(o *cephfsmirror.DirectoryAssignments) { o.Assignments = append(o.Assignments, o.Assignments[0]) },
		"missing assignment":    func(o *cephfsmirror.DirectoryAssignments) { o.Assignments = o.Assignments[1:] },
		"unselected assignment": func(o *cephfsmirror.DirectoryAssignments) { o.Assignments[0].Directory = "/z" },
		"two spellings of a directory": func(o *cephfsmirror.DirectoryAssignments) {
			*o = mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a"}, ownerB: {"/./a"}})
		},
		"repeated daemon":                func(o *cephfsmirror.DirectoryAssignments) { o.Daemons = append(o.Daemons, o.Daemons[0]) },
		"shared instance":                func(o *cephfsmirror.DirectoryAssignments) { o.Daemons[2].InstanceID = o.Daemons[1].InstanceID },
		"daemon without a state":         func(o *cephfsmirror.DirectoryAssignments) { o.Daemons[2].InstanceID = "" },
		"unknown owner":                  func(o *cephfsmirror.DirectoryAssignments) { o.Assignments[0].Owner.ContainerID = "old" },
		"owner of another instance":      func(o *cephfsmirror.DirectoryAssignments) { o.Assignments[0].Owner = ownerB },
		"owner with a problem":           func(o *cephfsmirror.DirectoryAssignments) { o.Assignments[0].Problem = "changed" },
		"owner of an unmapped directory": func(o *cephfsmirror.DirectoryAssignments) { o.Assignments[0].MappingState = "mapping" },
		"omitted owner":                  func(o *cephfsmirror.DirectoryAssignments) { o.Assignments[0].Owner = cephfsmirror.DaemonIdentity{} },
		"no state": func(o *cephfsmirror.DirectoryAssignments) {
			o.Assignments[0] = cephfsmirror.DirectoryAssignment{Directory: "/a"}
		},
		"no instance": func(o *cephfsmirror.DirectoryAssignments) {
			o.Assignments[0] = cephfsmirror.DirectoryAssignment{Directory: "/a", MappingState: "mapped"}
		},
	} {
		observed := mirrorOwned(map[cephfsmirror.DaemonIdentity][]string{ownerA: {"/a", "/b"}})
		change(&observed)
		got, err := MirrorOwners{Selection: mirrorSelection("/a"), Owners: []cephfsmirror.DaemonIdentity{ownerA}}.Evaluate(observed)
		if err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Mismatches != nil {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestMirrorOwnersMismatchText(t *testing.T) {
	m := MirrorOwnersMismatch{Reason: MirrorOwnersMismatchPeer, Want: "p", Observed: ""}
	if got := m.String(); got != `peer: want p, observed ""` {
		t.Fatal(got)
	}
}
