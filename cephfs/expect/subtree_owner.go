package expect

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/dirfrag"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// SubtreeOwner states that one MDS rank must be authoritative for a whole
// directory in one cephfs.SubtreeAuthority observation. The directory must be a
// subtree boundary of its own, and every fragment of it must be on Rank.
//
// FilesystemID, Path and Inode identify the directory. For a subvolume's pin,
// take Path and Inode from PinPolicy, whose directory is the parent of the
// subvolume's data directory. Inode tells a directory that was removed and
// created again from the original. GID, when set, also pins the daemon, because
// a rank keeps its number when another daemon takes it.
//
// A match proves what one sample reported. It does not prove which daemon
// serves a request, that the authority stays, or that a random or distributed
// pin policy has converged.
type SubtreeOwner struct {
	FilesystemID int64
	Path         string
	Inode        uint64
	Rank         int
	GID          uint64
}

// SubtreeOwnerMismatchReason names why an observation does not satisfy a
// SubtreeOwner expectation.
type SubtreeOwnerMismatchReason string

// The reasons a SubtreeOwnerEvaluation reports. After a mismatch of the
// filesystem, the path, the inode or the boundary, the fragments are not
// compared, because they do not belong to the expected directory.
const (
	// SubtreeOwnerMismatchFilesystem: the observation is of another filesystem.
	SubtreeOwnerMismatchFilesystem SubtreeOwnerMismatchReason = "filesystem"
	// SubtreeOwnerMismatchPath: the observation is of another path.
	SubtreeOwnerMismatchPath SubtreeOwnerMismatchReason = "path"
	// SubtreeOwnerMismatchInode: the path is now another directory.
	SubtreeOwnerMismatchInode SubtreeOwnerMismatchReason = "inode"
	// SubtreeOwnerMismatchBoundary: only an ancestor is a subtree boundary, so
	// the directory has no authority of its own. This is a mismatch even when
	// the ancestor is on Rank.
	SubtreeOwnerMismatchBoundary SubtreeOwnerMismatchReason = "boundary"
	// SubtreeOwnerMismatchRank: another rank is authoritative for the fragment.
	SubtreeOwnerMismatchRank SubtreeOwnerMismatchReason = "rank"
	// SubtreeOwnerMismatchGID: the fragment is on Rank, but another daemon
	// holds it.
	SubtreeOwnerMismatchGID SubtreeOwnerMismatchReason = "gid"
)

// SubtreeOwnerMismatch is one difference. Dirfrag is the native fragment for
// SubtreeOwnerMismatchRank and SubtreeOwnerMismatchGID and empty otherwise.
// Want and Observed are the compared values as text.
type SubtreeOwnerMismatch struct {
	Reason                  SubtreeOwnerMismatchReason
	Dirfrag, Want, Observed string
}

// String names the fragment, the reason and the compared values.
func (m SubtreeOwnerMismatch) String() string {
	subject := string(m.Reason)
	if m.Dirfrag != "" {
		subject = "fragment " + m.Dirfrag + " " + subject
	}
	return fmt.Sprintf("%s: want %s, observed %s", subject, m.Want, m.Observed)
}

// SubtreeOwnerEvaluation is the result of evaluating one observation.
// Expectation and Observed are copies of what was evaluated. Mismatches are
// ordered filesystem, path, inode, boundary and then fragments by name. Matched
// means there are none.
type SubtreeOwnerEvaluation struct {
	Expectation SubtreeOwner
	Observed    cephfs.SubtreeAuthority
	Mismatches  []SubtreeOwnerMismatch
	Matched     bool
}

// String summarizes the expectation, the observation and at most eight
// mismatches.
func (e SubtreeOwnerEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "subtree %s want rank %d", e.Expectation.Path, e.Expectation.Rank)
	if e.Expectation.GID != 0 {
		fmt.Fprintf(&b, " gid %d", e.Expectation.GID)
	}
	fmt.Fprintf(&b, " in %d fragments of %s: ", len(e.Observed.Fragments), e.Observed.Boundary)
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one observation against the expectation. It reads only its
// arguments and performs no query, wait or retry. A mismatch is a result. An
// error means that there is no verdict.
//
// A FilesystemID below 1, a path that is not clean and absolute, a zero inode
// and a negative rank are ceph.ErrInvalidRequest. An observation without those
// identities, whose boundary is neither its path nor an ancestor, whose
// fragments repeat, overlap or leave a hole, belong to different directories or
// to another one than Inode at a direct boundary, or name an incomplete or
// contradictory daemon is a malformed observation, never a mismatch.
//
//purpose:observation
func (e SubtreeOwner) Evaluate(observed cephfs.SubtreeAuthority) (SubtreeOwnerEvaluation, error) {
	if e.FilesystemID < 1 || !cleanDirectory(e.Path) || e.Inode == 0 || e.Rank < 0 {
		return SubtreeOwnerEvaluation{}, fmt.Errorf("%w: CephFS subtree owner expectation needs a filesystem ID, a clean absolute path, an inode and a rank: %+v", ceph.ErrInvalidRequest, e)
	}
	if err := validateSubtreeAuthority(observed); err != nil {
		return SubtreeOwnerEvaluation{}, fmt.Errorf("malformed CephFS subtree authority observation: %w", err)
	}
	observed.Fragments = slices.Clone(observed.Fragments)
	slices.SortFunc(observed.Fragments, func(a, b cephfs.SubtreeFragment) int { return strings.Compare(a.Dirfrag, b.Dirfrag) })
	result := SubtreeOwnerEvaluation{Expectation: e, Observed: observed}
	compare := func(reason SubtreeOwnerMismatchReason, fragment, want, got string) bool {
		if want != got {
			result.Mismatches = append(result.Mismatches, SubtreeOwnerMismatch{Reason: reason, Dirfrag: fragment, Want: want, Observed: got})
		}
		return want == got
	}
	sameFilesystem := compare(SubtreeOwnerMismatchFilesystem, "", strconv.FormatInt(e.FilesystemID, 10), strconv.FormatInt(observed.FilesystemID, 10))
	samePath := compare(SubtreeOwnerMismatchPath, "", e.Path, observed.Path)
	if sameFilesystem && samePath &&
		compare(SubtreeOwnerMismatchInode, "", fmt.Sprintf("%#x", e.Inode), fmt.Sprintf("%#x", observed.Inode)) &&
		compare(SubtreeOwnerMismatchBoundary, "", e.Path, observed.Boundary) {
		for _, fragment := range observed.Fragments {
			if compare(SubtreeOwnerMismatchRank, fragment.Dirfrag, strconv.Itoa(e.Rank), strconv.Itoa(fragment.Daemon.Rank)) && e.GID != 0 {
				compare(SubtreeOwnerMismatchGID, fragment.Dirfrag, strconv.FormatUint(e.GID, 10), strconv.FormatUint(fragment.Daemon.GID, 10))
			}
		}
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

// validateSubtreeAuthority refuses an observation that SubtreeAuthority cannot
// return. The inode of a covering ancestor is not in the observation, so its
// fragments are checked only against each other.
func validateSubtreeAuthority(o cephfs.SubtreeAuthority) error {
	if o.FilesystemID < 1 || !cleanDirectory(o.Path) || o.Inode == 0 {
		return fmt.Errorf("filesystem ID %d, path %q or inode %d is not valid", o.FilesystemID, o.Path, o.Inode)
	}
	if !cleanDirectory(o.Boundary) || o.Boundary != o.Path && !strings.HasPrefix(o.Path, strings.TrimSuffix(o.Boundary, "/")+"/") {
		return fmt.Errorf("boundary %q does not cover %q", o.Boundary, o.Path)
	}
	names := make([]string, len(o.Fragments))
	for i, fragment := range o.Fragments {
		names[i] = fragment.Dirfrag
		d := fragment.Daemon
		if d.Name == "" || d.GID == 0 || d.Rank < 0 || d.State != "up:active" || !d.Owned {
			return fmt.Errorf("fragment %q has no owned active daemon: %+v", fragment.Dirfrag, d)
		}
		for _, other := range o.Fragments[:i] {
			if (other.Daemon.GID == d.GID || other.Daemon.Rank == d.Rank || other.Daemon.Name == d.Name) && other.Daemon != d {
				return fmt.Errorf("fragments %q and %q contradict each other: %+v and %+v", other.Dirfrag, fragment.Dirfrag, other.Daemon, d)
			}
		}
	}
	inode, err := dirfrag.Partition(names)
	if err != nil {
		return err
	}
	if direct := o.Boundary == o.Path; direct != (inode == o.Inode) {
		if direct {
			return fmt.Errorf("the fragments belong to inode %#x, not to %#x", inode, o.Inode)
		}
		return errors.New("the fragments of the ancestor belong to the directory itself")
	}
	return nil
}

func cleanDirectory(p string) bool {
	return path.IsAbs(p) && path.Clean(p) == p && !strings.ContainsRune(p, 0) && utf8.ValidString(p)
}
