package expect

import (
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// MirrorOwners states which mirror daemons must serve a set of directories in
// one mirror.DirectoryAssignments observation. Every directory of Selection
// must be assigned to one of Owners, and every owner must have at least one of
// them. One owner states a takeover. With several owners any split passes.
//
// Take Selection from mirror.Container.SelectDirectories and Owners from
// mirror.Daemon.Identity. After RebalanceDirectories, select the directories
// again. The new selection rejects an observation made before the rebalance.
// Two values from before the rebalance still match each other, because the
// evaluation knows nothing newer.
//
// A match proves neither that a snapshot was replicated nor that the
// destination data is correct.
type MirrorOwners struct {
	Selection cephfsmirror.DirectorySelection
	Owners    []cephfsmirror.DaemonIdentity
}

// MirrorOwnersMismatchReason names why an observation does not satisfy a
// MirrorOwners expectation.
type MirrorOwnersMismatchReason string

// The reasons a MirrorOwnersEvaluation reports.
const (
	// MirrorOwnersMismatchFilesystem: the observation is of another
	// filesystem pair.
	MirrorOwnersMismatchFilesystem MirrorOwnersMismatchReason = "filesystem"
	// MirrorOwnersMismatchPeer: the observation is of another peer.
	MirrorOwnersMismatchPeer MirrorOwnersMismatchReason = "peer"
	// MirrorOwnersMismatchRegistration: the observation is of another
	// registration of the directory, such as one from before a rebalance.
	MirrorOwnersMismatchRegistration MirrorOwnersMismatchReason = "registration"
	// MirrorOwnersMismatchUnmapped: the directory is assigned to no daemon.
	MirrorOwnersMismatchUnmapped MirrorOwnersMismatchReason = "unmapped"
	// MirrorOwnersMismatchUnexpectedOwner: the directory is assigned to a
	// daemon that is not in Owners.
	MirrorOwnersMismatchUnexpectedOwner MirrorOwnersMismatchReason = "unexpected-owner"
	// MirrorOwnersMismatchUnavailable: the observation does not tell who
	// serves the directory, or does not cover the directory or the owner.
	MirrorOwnersMismatchUnavailable MirrorOwnersMismatchReason = "unavailable"
	// MirrorOwnersMismatchNotMember: the owner is not a member of the
	// fixture, for example because a daemon of the same name replaced it.
	MirrorOwnersMismatchNotMember MirrorOwnersMismatchReason = "not-member"
	// MirrorOwnersMismatchUnused: the owner serves none of the directories.
	MirrorOwnersMismatchUnused MirrorOwnersMismatchReason = "unused"
)

// MirrorOwnersMismatch is one difference. Target is the directory, "daemon
// <name>", or empty for the filesystem pair and the peer. Want and Observed
// are the compared values as text.
type MirrorOwnersMismatch struct {
	Reason                 MirrorOwnersMismatchReason
	Target, Want, Observed string
}

// String names the target, the reason and the compared values.
func (m MirrorOwnersMismatch) String() string {
	return strings.TrimSpace(fmt.Sprintf("%s %s: want %s, observed %s", m.Target, m.Reason, expectfmt.QuoteEmpty(m.Want), expectfmt.QuoteEmpty(m.Observed)))
}

// MirrorOwnersEvaluation is the result of evaluating one observation.
// Expectation and Observed are copies of what was evaluated. Mismatches are
// ordered filesystem, peer, directories by path and owners by name. Matched
// means there are none.
type MirrorOwnersEvaluation struct {
	Expectation MirrorOwners
	Observed    cephfsmirror.DirectoryAssignments
	Mismatches  []MirrorOwnersMismatch
	Matched     bool
}

// String summarizes the expectation, every member that could not be observed
// and at most eight mismatches.
func (e MirrorOwnersEvaluation) String() string {
	var b strings.Builder
	names := make([]string, len(e.Expectation.Owners))
	for i, owner := range e.Expectation.Owners {
		names[i] = owner.DaemonName
	}
	fmt.Fprintf(&b, "mirror owners want %d directories on [%s]", len(e.Expectation.Selection.Directories), strings.Join(names, " "))
	for _, daemon := range e.Observed.Daemons {
		if daemon.Problem != "" {
			fmt.Fprintf(&b, ", daemon %s unavailable (%s)", daemon.DaemonName, daemon.Problem)
		}
	}
	b.WriteString(": ")
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one observation against the expectation. It reads only its
// arguments and performs no query, wait or retry. A mismatch is a result. An
// error means that there is no verdict.
//
// Only the directories of Selection count. Other directories in the
// observation are ignored, so an owner that serves only those is unused. A
// member with a Problem that is not in Owners causes no mismatch and stays in
// the result. When the filesystem pair, the peer or a registration differs,
// the ownership is not compared.
//
// A Selection without filesystems, peer or directories, a directory that is
// repeated or not a clean absolute path, an incomplete or repeated owner, no
// owners, and more owners than directories are ceph.ErrInvalidRequest. An
// observation with such a directory, or that repeats or omits a directory of
// its own selection, repeats a member, or names an owner that contradicts its
// members is a malformed observation, never a mismatch.
//
//purpose:observation
func (e MirrorOwners) Evaluate(observed cephfsmirror.DirectoryAssignments) (MirrorOwnersEvaluation, error) {
	if err := e.validate(); err != nil {
		return MirrorOwnersEvaluation{}, err
	}
	if err := validateMirrorAssignments(observed); err != nil {
		return MirrorOwnersEvaluation{}, fmt.Errorf("malformed CephFS mirror assignment observation: %w", err)
	}
	result := MirrorOwnersEvaluation{Expectation: e.clone(), Observed: cloneMirrorAssignments(observed)}
	result.Mismatches = result.Expectation.scopeMismatches(observed.Selection)
	if len(result.Mismatches) == 0 {
		result.Mismatches = result.Expectation.ownerMismatches(observed)
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func (e MirrorOwners) scopeMismatches(got cephfsmirror.DirectorySelection) []MirrorOwnersMismatch {
	var out []MirrorOwnersMismatch
	compare := func(reason MirrorOwnersMismatchReason, target, want, observed string) {
		if want != observed {
			out = append(out, MirrorOwnersMismatch{Reason: reason, Target: target, Want: want, Observed: observed})
		}
	}
	filesystems := func(s cephfsmirror.DirectorySelection) string {
		return fmt.Sprintf("%s@%d to %s@%d", s.SourceFilesystem, s.SourceFilesystemID, s.DestinationFilesystem, s.DestinationFilesystemID)
	}
	peer := func(s cephfsmirror.DirectorySelection) string {
		return fmt.Sprintf("%s generation %d", s.PeerID, s.PeerGeneration)
	}
	compare(MirrorOwnersMismatchFilesystem, "", filesystems(e.Selection), filesystems(got))
	compare(MirrorOwnersMismatchPeer, "", peer(e.Selection), peer(got))
	for _, want := range e.Selection.Directories {
		for _, registration := range got.Directories {
			if registration.Directory == want.Directory {
				compare(MirrorOwnersMismatchRegistration, want.Directory, fmt.Sprintf("generation %d", want.Generation), fmt.Sprintf("generation %d", registration.Generation))
			}
		}
	}
	return out
}

// ownerMismatches counts an owner as used only for a selected directory whose
// assignment the observation confirmed.
func (e MirrorOwners) ownerMismatches(observed cephfsmirror.DirectoryAssignments) []MirrorOwnersMismatch {
	var out []MirrorOwnersMismatch
	add := func(reason MirrorOwnersMismatchReason, target, want, got string) {
		out = append(out, MirrorOwnersMismatch{Reason: reason, Target: target, Want: want, Observed: got})
	}
	names := make([]string, len(e.Owners))
	for i, owner := range e.Owners {
		names[i] = "daemon " + owner.DaemonName
	}
	wantOwner := strings.Join(names, " or ")
	used := make(map[cephfsmirror.DaemonIdentity]bool)
	for _, want := range e.Selection.Directories {
		i := slices.IndexFunc(observed.Assignments, func(a cephfsmirror.DirectoryAssignment) bool { return a.Directory == want.Directory })
		if i < 0 {
			add(MirrorOwnersMismatchUnavailable, want.Directory, wantOwner, "directory not in the observation")
			continue
		}
		got := observed.Assignments[i]
		switch {
		case got.Problem != "":
			add(MirrorOwnersMismatchUnavailable, want.Directory, wantOwner, got.Problem)
		case got.MappingState != "mapped":
			add(MirrorOwnersMismatchUnmapped, want.Directory, wantOwner, got.MappingState)
		case got.Owner == (cephfsmirror.DaemonIdentity{}):
			add(MirrorOwnersMismatchUnexpectedOwner, want.Directory, wantOwner, "foreign instance "+got.InstanceID)
		case !slices.Contains(e.Owners, got.Owner):
			add(MirrorOwnersMismatchUnexpectedOwner, want.Directory, wantOwner, mirrorDaemonText(got.Owner))
		default:
			used[got.Owner] = true
		}
	}
	for _, owner := range e.Owners {
		target := "daemon " + owner.DaemonName
		i := slices.IndexFunc(observed.Daemons, func(d cephfsmirror.DaemonObservation) bool { return d.DaemonName == owner.DaemonName })
		switch {
		case i < 0:
			add(MirrorOwnersMismatchNotMember, target, "container "+owner.ContainerID, "no daemon of that name")
		case observed.Daemons[i].DaemonIdentity != owner:
			add(MirrorOwnersMismatchNotMember, target, "container "+owner.ContainerID, "container "+observed.Daemons[i].ContainerID)
		case observed.Daemons[i].Problem != "":
			add(MirrorOwnersMismatchUnavailable, target, "at least one selected directory", observed.Daemons[i].Problem)
		case !used[owner]:
			add(MirrorOwnersMismatchUnused, target, "at least one selected directory", "none")
		}
	}
	return out
}

func mirrorDaemonText(d cephfsmirror.DaemonIdentity) string {
	return fmt.Sprintf("daemon %s in container %s", d.DaemonName, d.ContainerID)
}

func (e MirrorOwners) validate() error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: CephFS mirror owners expectation "+format, append([]any{ceph.ErrInvalidRequest}, args...)...)
	}
	if err := validateMirrorSelection(e.Selection); err != nil {
		return invalid("%v", err)
	}
	if len(e.Owners) == 0 {
		return invalid("names no owner")
	}
	for i, owner := range e.Owners {
		if owner.DaemonName == "" || owner.ContainerID == "" {
			return invalid("has an owner without a name or container ID")
		}
		if slices.ContainsFunc(e.Owners[:i], func(o cephfsmirror.DaemonIdentity) bool {
			return o.DaemonName == owner.DaemonName || o.ContainerID == owner.ContainerID
		}) {
			return invalid("names daemon %q twice", owner.DaemonName)
		}
	}
	if len(e.Owners) > len(e.Selection.Directories) {
		return invalid("names %d owners for %d directories", len(e.Owners), len(e.Selection.Directories))
	}
	return nil
}

// validateMirrorSelection requires the paths as SelectDirectories returns them,
// so that two spellings of one directory do not count as two.
func validateMirrorSelection(s cephfsmirror.DirectorySelection) error {
	if s.SourceFilesystem == "" || s.DestinationFilesystem == "" || s.SourceFilesystemID <= 0 || s.DestinationFilesystemID <= 0 || s.PeerID == "" {
		return fmt.Errorf("has a selection without filesystems or a peer")
	}
	if len(s.Directories) == 0 {
		return fmt.Errorf("selects no directory")
	}
	seen := make(map[string]bool)
	for _, registration := range s.Directories {
		directory := registration.Directory
		if !path.IsAbs(directory) || path.Clean(directory) != directory || strings.ContainsRune(directory, 0) {
			return fmt.Errorf("selects directory %q, which is not a clean absolute path", directory)
		}
		if seen[directory] {
			return fmt.Errorf("selects directory %q twice", directory)
		}
		seen[directory] = true
	}
	return nil
}

// validateMirrorAssignments refuses an observation that DirectoryAssignments
// cannot return.
func validateMirrorAssignments(o cephfsmirror.DirectoryAssignments) error {
	if err := validateMirrorSelection(o.Selection); err != nil {
		return err
	}
	members := make(map[cephfsmirror.DaemonIdentity]cephfsmirror.DaemonObservation)
	names, containers, instances := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, d := range o.Daemons {
		switch {
		case d.DaemonName == "" || d.ContainerID == "":
			return fmt.Errorf("a daemon has no name or container ID")
		case names[d.DaemonName] || containers[d.ContainerID] || d.InstanceID != "" && instances[d.InstanceID]:
			return fmt.Errorf("daemon %q repeats a name, container or instance", d.DaemonName)
		case (d.InstanceID == "") == (d.Problem == ""):
			return fmt.Errorf("daemon %q needs either an instance or a problem", d.DaemonName)
		}
		names[d.DaemonName], containers[d.ContainerID], instances[d.InstanceID] = true, true, true
		members[d.DaemonIdentity] = d
	}
	selected := make(map[string]bool)
	for _, registration := range o.Selection.Directories {
		selected[registration.Directory] = true
	}
	for _, a := range o.Assignments {
		if !selected[a.Directory] {
			return fmt.Errorf("directory %q is repeated or was not selected", a.Directory)
		}
		delete(selected, a.Directory)
		switch owner, owned := members[a.Owner], a.Owner != (cephfsmirror.DaemonIdentity{}); {
		case a.Problem == "" && a.MappingState == "":
			return fmt.Errorf("directory %q has neither a mapping state nor a problem", a.Directory)
		case a.Problem == "" && a.MappingState == "mapped" && a.InstanceID == "":
			return fmt.Errorf("mapped directory %q has no instance", a.Directory)
		case owned && (a.Problem != "" || a.MappingState != "mapped"):
			return fmt.Errorf("directory %q has an owner without a confirmed mapping", a.Directory)
		case owned && (owner.InstanceID == "" || owner.InstanceID != a.InstanceID):
			return fmt.Errorf("the owner of directory %q contradicts the observed daemons", a.Directory)
		case !owned && a.Problem == "" && a.MappingState == "mapped" && instances[a.InstanceID]:
			return fmt.Errorf("directory %q omits the daemon of its instance", a.Directory)
		}
	}
	if len(selected) != 0 {
		return fmt.Errorf("%d selected directories have no assignment", len(selected))
	}
	return nil
}

// clone returns e with its own slices, directories by path and owners by name.
func (e MirrorOwners) clone() MirrorOwners {
	e.Selection.Directories = slices.Clone(e.Selection.Directories)
	slices.SortFunc(e.Selection.Directories, func(a, b cephfsmirror.DirectoryRegistration) int {
		return strings.Compare(a.Directory, b.Directory)
	})
	e.Owners = slices.Clone(e.Owners)
	slices.SortFunc(e.Owners, func(a, b cephfsmirror.DaemonIdentity) int { return strings.Compare(a.DaemonName, b.DaemonName) })
	return e
}

func cloneMirrorAssignments(o cephfsmirror.DirectoryAssignments) cephfsmirror.DirectoryAssignments {
	o.Selection.Directories = slices.Clone(o.Selection.Directories)
	o.Assignments = slices.Clone(o.Assignments)
	o.Daemons = slices.Clone(o.Daemons)
	return o
}
