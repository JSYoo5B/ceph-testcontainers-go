package mirror

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

const (
	mappedToA = `{"state":"mapped","instance_id":"4262"}`
	mappedToB = `{"state":"mapped","instance_id":"4266"}`
)

var (
	daemonA = DaemonIdentity{DaemonName: "a", ContainerID: "container-a"}
	daemonB = DaemonIdentity{DaemonName: "b", ContainerID: "container-b"}
)

// newAssignmentFixture is the draft mirror with three owned directories.
// mappings answers dirmap for each of them; change runs before the read number
// that dirmap has reached, starting at one.
func newAssignmentFixture(mappings map[string]string, change func(read int)) (*Container, *cephFSObserverDraftControl, *cephFSObserverDraftDaemon, *cephFSObserverDraftDaemon) {
	mirror, source, _, a, b := newCephFSObserverDraft()
	mirror.directories = cephFSDirectoryOwnership{}
	for _, directory := range []string{"/data/a", "/data/b", "/data/c"} {
		mirror.directories.register(directory)
	}
	reads := 0
	source.hook = func(c *cephFSObserverDraftControl, args []string) {
		if i := slices.Index(args, "dirmap"); i >= 0 {
			reads++
			if change != nil {
				change(reads)
			}
			c.mapping = mappings[args[i+2]]
		}
	}
	return mirror, source, a, b
}

func selectAll(t *testing.T, mirror *Container) DirectorySelection {
	t.Helper()
	selection, err := mirror.SelectDirectories(t.Context(), "/data/c", "/data/a", "/data/x/../b")
	if err != nil {
		t.Fatal(err)
	}
	return selection
}

func TestSelectDirectoriesRecordsRegistrations(t *testing.T) {
	mirror, source, _, _ := newAssignmentFixture(nil, nil)
	mirror.directories.register("/data/b")
	mirror.ops.peerGeneration = 3
	want := DirectorySelection{
		SourceFilesystem: "source", DestinationFilesystem: "destination", SourceFilesystemID: 1, DestinationFilesystemID: 2,
		PeerID: cephFSObserverDraftPeer, PeerGeneration: 3,
		Directories: []DirectoryRegistration{{"/data/a", 1}, {"/data/b", 2}, {"/data/c", 1}},
	}
	if got := selectAll(t, mirror); !reflect.DeepEqual(got, want) {
		t.Fatalf("selection %+v, want %+v", got, want)
	}
	if len(source.calls) != 0 {
		t.Fatalf("the selection ran %q", source.calls)
	}
	for name, directories := range map[string][]string{
		"empty": nil, "relative": {"data/a"}, "repeated": {"/data/a", "/data/./a"}, "unowned": {"/data/a", "/data"},
	} {
		if _, err := mirror.SelectDirectories(t.Context(), directories...); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s selection: %v", name, err)
		}
	}
	mirror.peer.id = ""
	if _, err := mirror.SelectDirectories(t.Context(), "/data/a"); !IsObservationGuard(err) {
		t.Fatalf("a selection without a peer: %v", err)
	}
}

func TestDirectoryAssignmentsNamesOwnersOfOnePolicyRead(t *testing.T) {
	mirror, source, a, b := newAssignmentFixture(map[string]string{"/data/a": mappedToB, "/data/b": mappedToA, "/data/c": `{"state":"mapping"}`}, nil)
	selection := selectAll(t, mirror)
	got, err := mirror.DirectoryAssignments(t.Context(), selection)
	if err != nil {
		t.Fatal(err)
	}
	want := DirectoryAssignments{
		Selection: selection,
		Assignments: []DirectoryAssignment{
			{Directory: "/data/a", MappingState: "mapped", InstanceID: "4266", Owner: daemonB},
			{Directory: "/data/b", MappingState: "mapped", InstanceID: "4262", Owner: daemonA},
			{Directory: "/data/c", MappingState: "mapping"},
		},
		Daemons: []DaemonObservation{{DaemonIdentity: daemonA, InstanceID: "4262"}, {DaemonIdentity: daemonB, InstanceID: "4266"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("observation %+v, want %+v", got, want)
	}
	got.Selection.Directories[0].Generation = 9
	if selection.Directories[0].Generation != 1 {
		t.Fatal("the observation shares its selection with the caller")
	}
	if len(source.mutations) != 0 || len(a.calls) != 2 || len(b.calls) != 2 {
		t.Fatalf("mutations %q, session reads %d and %d", source.mutations, len(a.calls), len(b.calls))
	}
}

// Only what both passes agree on has an owner. Reads 1 to 3 are the first
// pass and 4 to 6 the second.
func TestDirectoryAssignmentsKeepsWhatItCouldNotConfirm(t *testing.T) {
	type fixture struct {
		mappings map[string]string
		members  []*Daemon
		a, b     *cephFSObserverDraftDaemon
	}
	for name, test := range map[string]struct {
		change func(*fixture, int)
		// The problem of /data/a, of /data/b and of the two daemons. Without
		// a change /data/a and /data/c are on a, and /data/b is on b.
		a, b, daemonA, daemonB string
	}{
		"moved during the observation": {
			change: func(f *fixture, read int) {
				if read == 4 {
					f.mappings["/data/a"] = mappedToB
				}
			},
			a: "mapping changed during the observation from mapped on instance 4262 to mapped on instance 4266",
		},
		"stopped member": {
			change:  func(f *fixture, _ int) { f.b.running = false },
			b:       "mapped to an instance that may belong to an unavailable member",
			daemonB: "not running normally",
		},
		"stopped after the first pass": {
			change:  func(f *fixture, read int) { f.a.running = read < 4 },
			a:       "mapped to an instance that may belong to an unavailable member",
			daemonA: "not running normally",
		},
		"another session": {
			change: func(f *fixture, read int) {
				if read == 4 {
					f.a.session, f.b.session = f.b.session, f.a.session
				}
			},
			a: "may belong to an unavailable member", b: "may belong to an unavailable member",
			daemonA: "session changed", daemonB: "session changed",
		},
		// The session behind a swapped handle belongs to the other container, also
		// when both passes read the same one.
		"swapped handles": {
			change: func(f *fixture, _ int) { f.members[0].Container, f.members[1].Container = f.b, f.a },
			a:      "may belong to an unavailable member", b: "may belong to an unavailable member",
			daemonA: "no longer the registered container", daemonB: "no longer the registered container",
		},
		"handle of another container after the first pass": {
			change: func(f *fixture, read int) {
				if read == 4 {
					f.members[1].Container = &cephFSObserverDraftDaemon{id: "container-z", running: true, session: f.b.session}
				}
			},
			b:       "may belong to an unavailable member",
			daemonB: "no longer the registered container",
		},
		"gone instance": {
			change: func(f *fixture, _ int) { f.mappings["/data/a"] = `{"state":"mapped","instance_id":"4100"}` },
			a:      "without a live watcher",
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fixture{mappings: map[string]string{"/data/a": mappedToA, "/data/b": mappedToB, "/data/c": mappedToA}}
			mirror, _, a, b := newAssignmentFixture(f.mappings, func(read int) { test.change(f, read) })
			f.members, f.a, f.b = mirror.roster.daemons, a, b
			got, err := mirror.DirectoryAssignments(t.Context(), selectAll(t, mirror))
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range []struct {
				problem string
				owner   DaemonIdentity
			}{{test.a, daemonA}, {test.b, daemonB}} {
				assignment := got.Assignments[i]
				if want.problem == "" && (assignment.Problem != "" || assignment.Owner != want.owner) ||
					want.problem != "" && (!strings.Contains(assignment.Problem, want.problem) || assignment.Owner != DaemonIdentity{}) {
					t.Errorf("assignment %+v, want problem %q", assignment, want.problem)
				}
			}
			for i, want := range []string{test.daemonA, test.daemonB} {
				daemon := got.Daemons[i]
				if (want == "") != (daemon.Problem == "") || !strings.Contains(daemon.Problem, want) || (daemon.InstanceID == "") != (want != "") {
					t.Errorf("daemon %+v, want problem %q", daemon, want)
				}
			}
		})
	}
}

// With every member observed, a live instance of nobody is a foreign daemon.
func TestDirectoryAssignmentsSeparatesAForeignInstance(t *testing.T) {
	mirror, _, _, _ := newAssignmentFixture(map[string]string{"/data/a": mappedToB}, nil)
	mirror.roster.daemons = mirror.roster.daemons[:1]
	selection, err := mirror.SelectDirectories(t.Context(), "/data/a")
	if err != nil {
		t.Fatal(err)
	}
	got, err := mirror.DirectoryAssignments(t.Context(), selection)
	want := DirectoryAssignment{Directory: "/data/a", MappingState: "mapped", InstanceID: "4266"}
	if err != nil || got.Assignments[0] != want {
		t.Fatalf("foreign instance: %+v %v", got, err)
	}
}

func TestDirectoryAssignmentsRefusesAnotherScope(t *testing.T) {
	foreignPeer := func(s string) string {
		return strings.Replace(s, cephFSObserverDraftPeer, "12117353-8cd1-44db-976b-eb20609aa160", 1)
	}
	for name, test := range map[string]struct {
		before func(*Container, *DirectorySelection)
		during func(*Container, *cephFSObserverDraftControl, *cephFSObserverDraftDaemon)
	}{
		"registered again":     {before: func(m *Container, _ *DirectorySelection) { m.directories.register("/data/b") }},
		"no longer owned":      {before: func(m *Container, _ *DirectorySelection) { m.directories.forget("/data/b") }},
		"peer replaced":        {before: func(m *Container, _ *DirectorySelection) { m.ops.peerGeneration++ }},
		"another mirror":       {before: func(_ *Container, s *DirectorySelection) { s.DestinationFilesystemID++ }},
		"filesystem recreated": {during: func(_ *Container, c *cephFSObserverDraftControl, _ *cephFSObserverDraftDaemon) { c.filesystemID++ }},
		"native peer replaced": {during: func(_ *Container, c *cephFSObserverDraftControl, _ *cephFSObserverDraftDaemon) {
			c.peer = foreignPeer(c.peer)
		}},
		"daemon of another destination": {during: func(_ *Container, _ *cephFSObserverDraftControl, a *cephFSObserverDraftDaemon) {
			a.session = strings.Replace(a.session, `"destination-site"`, `"foreign-site"`, 1)
		}},
		"malformed session": {during: func(_ *Container, _ *cephFSObserverDraftControl, a *cephFSObserverDraftDaemon) {
			a.session = `{"state":null}`
		}},
	} {
		t.Run(name, func(t *testing.T) {
			mirror, source, a, _ := newAssignmentFixture(map[string]string{"/data/a": mappedToA, "/data/b": mappedToA, "/data/c": mappedToA}, nil)
			selection := selectAll(t, mirror)
			if test.before != nil {
				test.before(mirror, &selection)
			}
			inner := source.hook
			source.hook = func(c *cephFSObserverDraftControl, args []string) {
				inner(c, args)
				if test.during != nil && slices.Contains(args, "dirmap") {
					test.during(mirror, source, a)
					test.during = nil
				}
			}
			got, err := mirror.DirectoryAssignments(t.Context(), selection)
			if !IsObservationGuard(err) || got.Assignments != nil {
				t.Fatalf("observation %+v %v", got, err)
			}
			if test.before != nil && len(source.calls) != 0 {
				t.Fatalf("a stale selection ran %q", source.calls)
			}
		})
	}
}

func TestDirectoryAssignmentsSeparatesQueriesFromTheContext(t *testing.T) {
	mirror, source, _, _ := newAssignmentFixture(map[string]string{"/data/a": mappedToA, "/data/b": mappedToA, "/data/c": mappedToA}, nil)
	selection := selectAll(t, mirror)
	private := errors.New("private native output")
	source.peerQueryError = private
	if _, err := mirror.DirectoryAssignments(t.Context(), selection); !errors.Is(err, private) || IsObservationGuard(err) || strings.Contains(err.Error(), private.Error()) {
		t.Fatalf("failed query: %v", err)
	}
	source.peerQueryError = nil
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	inner := source.hook
	source.hook = func(c *cephFSObserverDraftControl, args []string) {
		inner(c, args)
		if slices.Contains(args, "dirmap") {
			cancel()
		}
	}
	if got, err := mirror.DirectoryAssignments(ctx, selection); !errors.Is(err, context.Canceled) || got.Daemons != nil {
		t.Fatalf("a canceled observation reported %+v %v", got, err)
	}
}

// A selection is a plain value, so its paths are checked again. A repeated path
// would otherwise return an observation that no expectation accepts.
func TestDirectoryAssignmentsRefusesAnInvalidSelection(t *testing.T) {
	mirror, source, _, _ := newAssignmentFixture(map[string]string{"/data/a": mappedToA}, nil)
	for name, directories := range map[string][]string{
		"empty": nil, "relative": {"data/a"}, "repeated": {"/data/a", "/data/a"}, "two spellings": {"/data/a", "/data/./a"},
	} {
		selection := mirror.currentSelection(directories)
		if got, err := mirror.DirectoryAssignments(t.Context(), selection); !errors.Is(err, ceph.ErrInvalidRequest) || got.Assignments != nil {
			t.Errorf("%s selection: %+v %v", name, got, err)
		}
	}
	if len(source.calls) != 0 {
		t.Fatalf("an invalid selection ran %q", source.calls)
	}
}

func TestDaemonIdentityKeepsTheRegisteredProcess(t *testing.T) {
	if (*Daemon)(nil).Identity() != (DaemonIdentity{}) {
		t.Fatal("a nil daemon has an identity")
	}
	daemon := &Daemon{DaemonName: "renamed by the caller", registeredName: "a", registeredID: "container-a"}
	if daemon.Identity() != daemonA {
		t.Fatalf("identity %+v", daemon.Identity())
	}
}

// untrackedSource answers dirmap of one directory with ENOENT.
type untrackedSource struct {
	*cephFSObserverDraftControl
	directory string
}

func (c *untrackedSource) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	if slices.Contains(args, "dirmap") && args[len(args)-1] == c.directory {
		return 2, directoryRemovalStderr("Error ENOENT: " + c.directory + " is not tracked\n"), nil
	}
	return c.cephFSObserverDraftControl.Exec(ctx, args, opts...)
}

// A path that the manager does not track is a report about that directory. The
// other assignments stay confirmed.
func TestDirectoryAssignmentsReportsAnUntrackedDirectory(t *testing.T) {
	mirror, source, _, _ := newAssignmentFixture(map[string]string{"/data/a": mappedToA, "/data/c": mappedToA}, nil)
	mirror.pair.source = &ceph.Container{Container: &untrackedSource{source, "/data/b"}}
	got, err := mirror.DirectoryAssignments(t.Context(), selectAll(t, mirror))
	if err != nil {
		t.Fatal(err)
	}
	if untracked := got.Assignments[1]; !strings.Contains(untracked.Problem, "does not track") || untracked.MappingState != "" {
		t.Fatalf("untracked directory: %+v", untracked)
	}
	if got.Assignments[0].Owner != daemonA || got.Assignments[2].Owner != daemonA {
		t.Fatalf("the other directories lost their owner: %+v", got.Assignments)
	}
}
