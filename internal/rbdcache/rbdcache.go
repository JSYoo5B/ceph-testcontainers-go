// Package rbdcache holds what rbd.StartImmutableObjectCache and
// ceph/preflight share about the immutable object cache: the default
// paths, the reservation directories, the operations script and the
// classification of its RENAME_NOREPLACE probe.
package rbdcache

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// The defaults of rbd.ImmutableObjectCache.
const (
	DefaultPath   = "/var/cache/ceph/immutable-object-cache"
	DefaultSocket = "/var/run/ceph/immutable-object-cache.sock"
)

// PIDFile is the PID file of the lease token whose daemon listens on socket.
func PIDFile(socket, token string) string {
	return path.Join(path.Dir(socket), "immutable-object-cache-"+token+".pid")
}

// StageDirectory is the staging directory of the lease with pidFile on
// cachePath. It is a sibling of cachePath when the lease creates the cache
// path, and inside it otherwise.
func StageDirectory(cachePath, pidFile string, created bool) string {
	parent := cachePath
	if created {
		parent = path.Dir(parent)
	}
	return path.Join(parent, "."+path.Base(pidFile)+".stage")
}

// Reservations are the directories that Script's "reserve" operation
// creates for a lease, in order: one on the socket's filesystem and the
// staging directory on the cache path's.
func Reservations(pidFile, stage string) []string {
	return []string{pidFile + ".lease", stage}
}

// RenameProbeError classifies a "reserve" of directory that exited 4, 5 or
// 6. The client reports Linux errno values even when the Go caller runs
// elsewhere; zero denotes a completed syscall that violated the no-replace
// postconditions. Exit 4, a filesystem without an atomic no-replace rename,
// is ceph.ErrEnvironmentUnavailable with capability RENAME_NOREPLACE; exit 5,
// another errno, and exit 6, a helper that reported no syscall result, are
// errors of neither kind.
func RenameProbeError(directory string, report supervised.Report) error {
	value, err := strconv.ParseUint(strings.TrimSpace(string(report.Stdout)), 10, 8)
	if err != nil {
		return fmt.Errorf("probe RENAME_NOREPLACE at %s: invalid probe report", path.Dir(directory))
	}
	if report.ExitCode == 6 {
		return fmt.Errorf("probe RENAME_NOREPLACE at %s: helper returned no valid syscall result (exit status %d)", path.Dir(directory), value)
	}
	cause := fmt.Errorf("probe RENAME_NOREPLACE at %s: Linux errno %d", path.Dir(directory), value)
	if value == 0 {
		cause = fmt.Errorf("probe RENAME_NOREPLACE at %s: no-replace semantics violated", path.Dir(directory))
	}
	if report.ExitCode == 4 {
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Capability: "RENAME_NOREPLACE", Err: cause}
	}
	return cause
}
