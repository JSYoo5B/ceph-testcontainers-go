package mirror

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"reflect"
	"slices"
	"time"
)

// DaemonIdentity identifies one owned mirror process. A replacement that
// reuses DaemonName has another ContainerID. A restart keeps both.
type DaemonIdentity struct{ DaemonName, ContainerID string }

// Identity returns the identity of this process, also after its removal.
//
//purpose:observation
func (daemon *Daemon) Identity() DaemonIdentity {
	if daemon == nil {
		return DaemonIdentity{}
	}
	return DaemonIdentity{DaemonName: daemon.registeredName, ContainerID: daemon.registeredID}
}

// DirectoryRegistration is one registration of an owned directory.
// Registering the same path again, as RebalanceDirectories does, increases
// Generation.
type DirectoryRegistration struct {
	Directory  string
	Generation uint64
}

// DirectorySelection is a set of owned directories with the filesystems, the
// peer and the registrations that they had when Container.SelectDirectories
// returned. It has no reference to the fixture.
type DirectorySelection struct {
	SourceFilesystem, DestinationFilesystem     string
	SourceFilesystemID, DestinationFilesystemID int
	PeerID                                      string
	PeerGeneration                              uint64
	// Directories is sorted by path.
	Directories []DirectoryRegistration
}

// DirectoryAssignment is the assignment of one selected directory.
//
// Problem is empty when both passes of the observation agree. MappingState is
// then the manager's state, and a "mapped" directory has either its owned
// Owner or, for an instance of a daemon outside this fixture, a zero Owner.
// Otherwise Problem says why the owner is unknown: the mapping could not be
// read, it changed during the observation, or its daemon could not be
// observed. Owner is then zero.
type DirectoryAssignment struct {
	Directory, MappingState, InstanceID string
	Owner                               DaemonIdentity
	Problem                             string
}

// DaemonObservation is one member of the fixture during the observation.
// InstanceID is its filesystem session, which mappings refer to. Problem says
// why the member could not be observed, and InstanceID is then empty.
type DaemonObservation struct {
	DaemonIdentity
	InstanceID, Problem string
}

// DirectoryAssignments is one observation of a DirectorySelection.
// Assignments is sorted by path and has one entry for each selected directory.
// Daemons lists every member of the fixture, sorted by name.
type DirectoryAssignments struct {
	Selection   DirectorySelection
	Assignments []DirectoryAssignment
	Daemons     []DaemonObservation
}

// SelectDirectories records the current registrations of the given owned
// directories. It runs no native command. An invalid, repeated or unowned path
// and an empty set are ceph.ErrInvalidRequest.
//
// Select again after RebalanceDirectories, after re-adding a directory and
// after replacing the peer. DirectoryAssignments refuses the earlier selection.
//
//purpose:observation
func (mirror *Container) SelectDirectories(ctx context.Context, directories ...string) (DirectorySelection, error) {
	paths, err := normalizeSelectedDirectories(directories)
	if err != nil {
		return DirectorySelection{}, err
	}
	slices.Sort(paths)
	if err := mirror.lock(ctx); err != nil {
		return DirectorySelection{}, err
	}
	defer mirror.mu.Unlock()
	if err := mirror.requireObservedIdentities(); err != nil {
		return DirectorySelection{}, err
	}
	for _, path := range paths {
		if !mirror.directories.owns(path) {
			return DirectorySelection{}, cephFSRefusal(fmt.Sprintf("CephFS mirror does not own directory %q", path))
		}
	}
	return mirror.currentSelection(paths), nil
}

// normalizeSelectedDirectories refuses an empty set, an invalid path and two
// spellings of one path.
func normalizeSelectedDirectories(directories []string) ([]string, error) {
	if len(directories) == 0 {
		return nil, cephFSRefusal("CephFS directory selection is empty")
	}
	paths := make([]string, len(directories))
	for i, directory := range directories {
		normalized, err := normalizeMirrorDirectory(directory)
		if err != nil {
			return nil, err
		}
		if slices.Contains(paths[:i], normalized) {
			return nil, cephFSRefusal(fmt.Sprintf("CephFS directory selection repeats %q", normalized))
		}
		paths[i] = normalized
	}
	return paths, nil
}

// currentSelection describes paths as they are registered now. Container.mu is
// held.
func (mirror *Container) currentSelection(paths []string) DirectorySelection {
	selection := DirectorySelection{
		SourceFilesystem: mirror.pair.sourceFilesystem, DestinationFilesystem: mirror.pair.destinationFilesystem,
		SourceFilesystemID: mirror.pair.sourceFilesystemID, DestinationFilesystemID: mirror.pair.destinationFilesystemID,
		PeerID: mirror.peer.id, PeerGeneration: mirror.ops.peerGeneration,
	}
	for _, path := range paths {
		selection.Directories = append(selection.Directories, DirectoryRegistration{Directory: path, Generation: mirror.directories.generation(path)})
	}
	return selection
}

// selectedDirectories lists the paths of a selection.
func selectedDirectories(selection DirectorySelection) []string {
	paths := make([]string, len(selection.Directories))
	for i, registration := range selection.Directories {
		paths[i] = registration.Directory
	}
	return paths
}

// admitSelection refuses a selection whose filesystems, peer or registrations
// are no longer current. Container.mu is held.
func (mirror *Container) admitSelection(selection DirectorySelection) error {
	paths := selectedDirectories(selection)
	for _, path := range paths {
		if !mirror.directories.owns(path) {
			return cephFSObserveGuard(fmt.Sprintf("CephFS mirror no longer owns selected directory %q", path))
		}
	}
	current := mirror.currentSelection(paths)
	if !slices.Equal(current.Directories, selection.Directories) {
		return cephFSObserveGuard("CephFS selected directory was registered again; select it again")
	}
	if !reflect.DeepEqual(current, selection) {
		return cephFSObserveGuard("CephFS selected filesystem or peer was replaced; select the directories again")
	}
	return nil
}

// DirectoryAssignments observes which owned daemon serves each selected
// directory. It reads the mapping of every directory and the filesystem
// session of every member, then reads all of them again. Only what both passes
// agree on has an Owner. The passes are not an atomic snapshot, and an
// assignment does not prove that a snapshot was replicated.
//
// A directory or member that could not be observed keeps its Problem in the
// result, so a stopped member does not hide the confirmed owners. A Daemon
// whose Container is no longer the one that the fixture registered is such a
// member. A selection that is empty, or that has an invalid or repeated path,
// is ceph.ErrInvalidRequest. Any other error
// means that there is no observation: a selection that is no longer current,
// a changed filesystem or peer and a malformed report match
// IsObservationGuard, while other query failures can be retried. One call
// takes at most two minutes. It changes no policy and never rebalances.
//
// Package cephfs/expect evaluates the result against the owners a test
// expects.
//
//purpose:observation
func (mirror *Container) DirectoryAssignments(ctx context.Context, selection DirectorySelection) (DirectoryAssignments, error) {
	if _, err := normalizeSelectedDirectories(selectedDirectories(selection)); err != nil {
		return DirectoryAssignments{}, err
	}
	selection.Directories = slices.Clone(selection.Directories)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := mirror.lock(ctx); err != nil {
		return DirectoryAssignments{}, err
	}
	defer mirror.mu.Unlock()
	if err := mirror.requireObservedIdentities(); err != nil {
		return DirectoryAssignments{}, err
	}
	if err := mirror.admitSelection(selection); err != nil {
		return DirectoryAssignments{}, err
	}
	before, err := mirror.readAssignmentPass(ctx, selection)
	if err != nil {
		return DirectoryAssignments{}, err
	}
	after, err := mirror.readAssignmentPass(ctx, selection)
	if err != nil {
		return DirectoryAssignments{}, err
	}
	return combineAssignmentPasses(selection, before, after)
}

// assignmentPass is one read of every selected mapping and member session.
type assignmentPass struct {
	mappings []observedDirectoryMapping
	members  []observedMember
	watched  map[string]bool // live filesystem watcher instances
}

type observedDirectoryMapping struct {
	cephFSObservedMapping
	problem string
}

type observedMember struct {
	identity          DaemonIdentity
	address, instance string
	problem           string
}

// readAssignmentPass reads the filesystem and peer identities first, so each
// pass confirms the scope of the one before it. Container.mu is held.
func (mirror *Container) readAssignmentPass(ctx context.Context, selection DirectorySelection) (assignmentPass, error) {
	pass := assignmentPass{watched: make(map[string]bool)}
	if err := mirror.checkCephFSObservedIdentities(ctx); err != nil {
		return pass, err
	}
	for _, registration := range selection.Directories {
		mapping, err := readDirectoryMapping(ctx, mirror.pair, registration.Directory)
		if errors.Is(err, errCephFSObservationGuard) {
			return pass, err
		}
		observed := observedDirectoryMapping{cephFSObservedMapping: mapping}
		if errors.Is(err, fs.ErrNotExist) {
			observed.problem = "the native mirroring policy does not track the directory"
		} else if err != nil {
			observed.problem = "mapping could not be read"
		}
		pass.mappings = append(pass.mappings, observed)
	}
	watchers, err := readWatchers(ctx, mirror.pair, "read CephFS filesystem watchers")
	if err != nil {
		return pass, err
	}
	for _, instance := range watchers {
		pass.watched[instance] = true
	}
	for _, daemon := range mirror.roster.sorted() {
		member := observedMember{identity: daemon.Identity()}
		address, peer, unavailable, err := mirror.observeDaemonSession(ctx, daemon)
		switch {
		case err != nil:
			return pass, err
		case unavailable != nil:
			member.problem = unavailable.Error()
		case peer != mirror.pair.peerIdentity():
			return pass, cephFSObserveGuard("CephFS daemon peer destination differs")
		case watchers[address] == "":
			member.problem = "filesystem session has no live watcher"
		default:
			member.address, member.instance = address, watchers[address]
		}
		pass.members = append(pass.members, member)
	}
	// A context that ended leaves only failed reads behind, which would look
	// like unavailable members.
	return pass, ctx.Err()
}

// combineAssignmentPasses keeps what both passes agree on. Both list the same
// directories and members in the same order, because Container.mu was held.
func combineAssignmentPasses(selection DirectorySelection, before, after assignmentPass) (DirectoryAssignments, error) {
	result := DirectoryAssignments{Selection: selection}
	owners := make(map[string]DaemonIdentity)
	unobserved := false
	for i, first := range before.members {
		second := after.members[i]
		member := DaemonObservation{DaemonIdentity: first.identity}
		switch {
		case first.problem != "" || second.problem != "":
			member.Problem = cmp.Or(first.problem, second.problem)
		case first != second:
			member.Problem = "filesystem session changed during the observation"
		default:
			if _, taken := owners[first.instance]; taken {
				return DirectoryAssignments{}, cephFSObserveGuard("two CephFS mirror daemons report one filesystem session")
			}
			member.InstanceID = first.instance
			owners[first.instance] = first.identity
		}
		unobserved = unobserved || member.Problem != ""
		result.Daemons = append(result.Daemons, member)
	}
	for i, registration := range selection.Directories {
		first, second := before.mappings[i], after.mappings[i]
		assignment := DirectoryAssignment{Directory: registration.Directory}
		switch {
		case first.problem != "" || second.problem != "":
			assignment.Problem = cmp.Or(first.problem, second.problem)
		case first != second:
			assignment.Problem = fmt.Sprintf("mapping changed during the observation from %s to %s", first, second)
		default:
			assignment.MappingState, assignment.InstanceID = second.State, second.InstanceID
		}
		if assignment.MappingState == "mapped" {
			owner, owned := owners[assignment.InstanceID]
			switch {
			case owned:
				assignment.Owner = owner
			case !before.watched[assignment.InstanceID] || !after.watched[assignment.InstanceID]:
				assignment.Problem = "mapped to an instance without a live watcher"
			case unobserved:
				assignment.Problem = "mapped to an instance that may belong to an unavailable member"
			}
		}
		result.Assignments = append(result.Assignments, assignment)
	}
	return result, nil
}

// String names the state and instance of a mapping in a diagnostic.
func (m observedDirectoryMapping) String() string {
	if m.InstanceID == "" {
		return m.State
	}
	return m.State + " on instance " + m.InstanceID
}
