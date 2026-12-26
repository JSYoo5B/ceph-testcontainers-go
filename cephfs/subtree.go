package cephfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// SubtreeAuthority identifies the nearest reported subtree boundary of Path.
// Boundary equals Path for a direct observation. Inode belongs to Path.
// For a covering boundary the sample describes that ancestor, not the
// specific fragment containing a child.
type SubtreeAuthority struct {
	FilesystemID int64
	Path         string
	Inode        uint64
	Boundary     string
	Fragments    []SubtreeFragment
}

// SubtreeFragment preserves the MDS dirfrag (hex inode and optional binary
// prefix) and the active daemon reporting itself authoritative for it.
type SubtreeFragment struct {
	Dirfrag string
	Daemon  MDSDaemonStatus
}

// SubtreeAuthority samples get subtrees on every active rank for an absolute,
// clean directory path. Use the base path from PinPolicy for a subvolume pin.
// An incomplete active MDS membership and a rank without an owned active MDS
// are refused with ceph.ErrInvalidRequest before any subtree or directory
// read. It checks each directory component with libcephfs in the client
// container, rejecting symlinks. Missing reports, ambiguous authority, incomplete fragment
// coverage and changed identities return errors. The reads are not atomic.
// A migration or replacement that reverses between reads can escape detection.
// Neither policy convergence nor the daemon serving a specific request follows
// from this observation.
//
//purpose:observation
func (fs *Filesystem) SubtreeAuthority(ctx context.Context, directory string) (*SubtreeAuthority, error) {
	if !path.IsAbs(directory) || path.Clean(directory) != directory || strings.ContainsRune(directory, 0) || !utf8.ValidString(directory) {
		return nil, invalidMDSObservation("expected a clean absolute CephFS directory path")
	}
	before, err := fs.MDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	daemons, err := subtreeRanks(before)
	if err != nil {
		return nil, err
	}
	chain, err := fs.directoryChain(ctx, before.FilesystemName, directory)
	if err != nil {
		return nil, err
	}
	reports := make(map[string][]subtreeClaim)
	for rank, d := range daemons {
		data, err := fs.base().Cluster().Ceph(ctx, "tell", "mds."+strconv.FormatUint(d.GID, 10), "get", "subtrees", "--format", "json")
		if err != nil {
			return nil, fmt.Errorf("read subtrees for rank %d: %w", rank, err)
		}
		if err := collectSubtrees(reports, data, d, chain); err != nil {
			return nil, fmt.Errorf("rank %d: %w", rank, err)
		}
	}
	again, err := fs.directoryChain(ctx, before.FilesystemName, directory)
	if err != nil {
		return nil, err
	}
	after, err := fs.MDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkSubtreeScope(before, after, chain, again); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return selectSubtree(directory, before.FilesystemID, chain, reports)
}

// subtreeRanks returns the owned active MDS of every rank, in rank order. An
// incomplete active membership and a rank without an owned active MDS are
// refused with ceph.ErrInvalidRequest.
func subtreeRanks(status *FilesystemStatus) ([]MDSDaemonStatus, error) {
	if status.MaxMDS < 1 || len(status.Active) != status.MaxMDS {
		return nil, invalidMDSObservation("incomplete active MDS membership")
	}
	daemons := make([]MDSDaemonStatus, 0, status.MaxMDS)
	for rank := range status.MaxMDS {
		d, ok := activeMDSAtRank(status, rank)
		if !ok || !d.Owned {
			return nil, invalidMDSObservation("missing owned active MDS for rank %d", rank)
		}
		daemons = append(daemons, d)
	}
	return daemons, nil
}

func checkSubtreeScope(before, after *FilesystemStatus, chain, again map[string]uint64) error {
	if !maps.Equal(chain, again) || before.FilesystemID != after.FilesystemID || before.FilesystemName != after.FilesystemName || before.MaxMDS != after.MaxMDS || !slices.Equal(before.Active, after.Active) {
		return fmt.Errorf("directory or active MDS membership changed during subtree observation: %w", ceph.ErrSampleChanged)
	}
	return nil
}

var directoryScript = fsbase.LibCephFSScript(`import json, stat
current = args[0]
chain = {}
while True:
    s = fs.statx(current, cephfs.CEPH_STATX_INO | cephfs.CEPH_STATX_MODE, cephfs.AT_SYMLINK_NOFOLLOW)
    if not stat.S_ISDIR(s['mode']): raise ValueError('expected directory')
    chain[current] = s['ino']
    if current == '/': break
    current = os.path.dirname(current)
print(json.dumps(chain))
`)

func (fs *Filesystem) directoryChain(ctx context.Context, name, directory string) (map[string]uint64, error) {
	client, err := fs.base().Cluster().ClientContainer(ctx)
	if err != nil {
		return nil, err
	}
	data, err := servicehook.Command(ctx, client, "python3", "-c", directoryScript, name, directory)
	if err != nil {
		return nil, fmt.Errorf("stat directory %q: %w", directory, err)
	}
	var chain map[string]uint64
	if err := json.Unmarshal(data, &chain); err != nil {
		return nil, err
	}
	for p := directory; ; p = path.Dir(p) {
		if chain[p] == 0 {
			return nil, fmt.Errorf("missing directory inode for %q", p)
		}
		if p == "/" {
			return chain, nil
		}
	}
}

type subtreeClaim struct {
	daemon    MDSDaemonStatus
	auth      bool
	authority int
	fragment  string
}

func collectSubtrees(reports map[string][]subtreeClaim, data []byte, d MDSDaemonStatus, chain map[string]uint64) error {
	type row struct {
		Auth   *bool `json:"is_auth"`
		First  *int  `json:"auth_first"`
		Second *int  `json:"auth_second"`
		Dir    struct {
			Path     *string `json:"path"`
			Fragment string  `json:"dirfrag"`
		} `json:"dir"`
	}
	var rows []row
	if err := json.Unmarshal(data, &rows); err != nil {
		var wrapped struct {
			Subtrees []row `json:"subtrees"`
		}
		if err := json.Unmarshal(data, &wrapped); err != nil {
			return err
		}
		rows = wrapped.Subtrees
	}
	if len(rows) == 0 {
		return errors.New("empty subtree report")
	}
	for _, r := range rows {
		if r.Dir.Path == nil || r.Dir.Fragment == "" || r.Auth == nil || r.First == nil || r.Second == nil {
			return errors.New("incomplete subtree row")
		}
		p := *r.Dir.Path
		if p == "" {
			p = "/"
		}
		if chain[p] == 0 {
			continue
		}
		if *r.Second != -2 || *r.First < 0 || *r.Auth != (*r.First == d.Rank) {
			return fmt.Errorf("migrating or inconsistent authority for %q", p)
		}
		reports[p] = append(reports[p], subtreeClaim{d, *r.Auth, *r.First, r.Dir.Fragment})
	}
	return nil
}

func selectSubtree(directory string, id int64, chain map[string]uint64, reports map[string][]subtreeClaim) (*SubtreeAuthority, error) {
	boundary := directory
	for len(reports[boundary]) == 0 {
		if boundary == "/" {
			return nil, errors.New("no covering subtree")
		}
		boundary = path.Dir(boundary)
	}
	sample := &SubtreeAuthority{FilesystemID: id, Path: directory, Inode: chain[directory], Boundary: boundary}
	owners := make(map[string]int)
	for _, c := range reports[boundary] {
		if !c.auth {
			continue
		}
		if _, dup := owners[c.fragment]; dup {
			return nil, fmt.Errorf("duplicate authority for %s", c.fragment)
		}
		owners[c.fragment] = c.authority
		sample.Fragments = append(sample.Fragments, SubtreeFragment{c.fragment, c.daemon})
	}
	for _, c := range reports[boundary] {
		if rank, ok := owners[c.fragment]; !ok || rank != c.authority {
			return nil, fmt.Errorf("missing or conflicting authority for %s", c.fragment)
		}
	}
	if err := checkPartition(chain[boundary], owners); err != nil {
		return nil, err
	}
	return sample, nil
}

// Ceph fragments use at most 24 hash bits. Disjoint prefixes must cover
// the full hash space, even when the prefix lengths differ.
func checkPartition(inode uint64, owners map[string]int) error {
	var prefixes []string
	var total uint64
	for frag := range owners {
		number, bits, split := strings.Cut(frag, ".")
		got, err := strconv.ParseUint(strings.TrimPrefix(number, "0x"), 16, 64)
		if err != nil || got != inode {
			return fmt.Errorf("dirfrag %q does not match inode %x", frag, inode)
		}
		if split {
			var ok bool
			bits, ok = strings.CutSuffix(bits, "*")
			if !ok || len(bits) == 0 || len(bits) > 24 || strings.Trim(bits, "01") != "" {
				return fmt.Errorf("invalid fragment %q", frag)
			}
		}
		prefixes = append(prefixes, bits)
		total += 1 << (24 - len(bits))
	}
	slices.Sort(prefixes)
	for i := 1; i < len(prefixes); i++ {
		if strings.HasPrefix(prefixes[i], prefixes[i-1]) {
			return errors.New("overlapping subtree fragments")
		}
	}
	if total != 1<<24 {
		return errors.New("incomplete subtree fragment partition")
	}
	return nil
}
