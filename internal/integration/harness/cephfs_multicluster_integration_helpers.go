package harness

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Read the expected checkpoint from the source native client. Destination snap
// IDs and mirror-reported last_synced_snap cannot supply this independent value.
// Only CephFSOriginalProcessProbeScript takes the accepted directories.
func CephFSReadSourceSnapshot(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, script, directory, name string, accepted ...string) cephfsmirror.Snapshot {
	t.Helper()
	raw := MultiClusterExecOutput(t, ctx, client, append([]string{"python3", script, filesystem, "snapshot-checkpoint", directory, name}, accepted...)...)
	var checkpoint cephfsmirror.Snapshot
	if err := json.Unmarshal(raw, &checkpoint); err != nil || checkpoint.ID == 0 || checkpoint.ID > ^uint64(0)-2 || checkpoint.Name != name {
		t.Fatalf("invalid independent CephFS source snapshot %s/.snap/%s: data=%s error=%v", directory, name, raw, err)
	}
	return checkpoint
}

func CephFSObservedFilesystemIdentity(t *testing.T, ctx context.Context, source, destination *cephfs.Filesystem) cephfsmirror.DirectoryStatus {
	t.Helper()
	sourceStatus, err := source.MDSStatus(ctx)
	if err != nil || sourceStatus == nil || sourceStatus.FilesystemID <= 0 {
		t.Fatalf("read independent source filesystem identity: status=%+v error=%v", sourceStatus, err)
	}
	destinationStatus, err := destination.MDSStatus(ctx)
	if err != nil || destinationStatus == nil || destinationStatus.FilesystemID <= 0 {
		t.Fatalf("read independent destination filesystem identity: status=%+v error=%v", destinationStatus, err)
	}
	return cephfsmirror.DirectoryStatus{
		SourceFilesystem: source.FilesystemName, DestinationFilesystem: destination.FilesystemName,
		SourceFilesystemID: int(sourceStatus.FilesystemID), DestinationFilesystemID: int(destinationStatus.FilesystemID),
	}
}

func CephFSAssertObservedIdentity(t *testing.T, status, expected cephfsmirror.DirectoryStatus, directory string) {
	t.Helper()
	if status.SourceFilesystem != expected.SourceFilesystem || status.DestinationFilesystem != expected.DestinationFilesystem ||
		status.SourceFilesystemID != expected.SourceFilesystemID || status.DestinationFilesystemID != expected.DestinationFilesystemID ||
		status.Directory != directory || status.PeerID != expected.PeerID {
		t.Fatalf("CephFS directory observation changed independent filesystem/peer identity: status=%+v expected=%+v directory=%s", status, expected, directory)
	}
	if status.Ready {
		watcherID, err := strconv.ParseUint(status.InstanceID, 10, 64)
		if err != nil || watcherID == 0 || status.MappingState != "mapped" || status.DaemonName == "" {
			t.Fatalf("ready CephFS directory lacks a mapped native owner: status=%+v", status)
		}
	}
}

// CephFSWaitObservedSnapshot waits until the mirror reports checkpoint. It
// passes accepted to CephFSReadSourceSnapshot.
func CephFSWaitObservedSnapshot(t *testing.T, ctx context.Context, mirror *cephfsmirror.Container, sourceClient testcontainers.Container, script string, expected cephfsmirror.DirectoryStatus, directory string, checkpoint cephfsmirror.Snapshot, accepted ...string) cephfsmirror.DirectoryStatus {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	ready, err := mirror.WaitDirectoryReady(waitCtx, directory)
	if err != nil || !ready.Ready {
		t.Fatalf("wait ready CephFS directory %s: status=%+v error=%v", directory, ready, err)
	}
	CephFSAssertObservedIdentity(t, ready, expected, directory)
	status, err := mirror.WaitSnapshotSynced(waitCtx, directory, checkpoint)
	if err != nil || !status.Ready || status.LastSyncedSnapshot == nil || *status.LastSyncedSnapshot != checkpoint {
		t.Fatalf("wait exact source CephFS snapshot %s/.snap/%s id=%d: status=%+v error=%v", directory, checkpoint.Name, checkpoint.ID, status, err)
	}
	CephFSAssertObservedIdentity(t, status, expected, directory)
	current := CephFSReadSourceSnapshot(t, waitCtx, sourceClient, expected.SourceFilesystem, script, directory, checkpoint.Name, accepted...)
	if current != checkpoint {
		t.Fatalf("source CephFS snapshot was recreated during observation: before=%+v after=%+v", checkpoint, current)
	}
	t.Logf("public CephFS directory checkpoint: directory=%s peer=%s owner=%s watcher=%s source_snap=%d/%s problems=%v", directory, status.PeerID, status.DaemonName, status.InstanceID, checkpoint.ID, checkpoint.Name, status.DaemonProblems)
	return status
}

func CephFSWaitForDaemonPolicy(t *testing.T, ctx context.Context, source *ceph.Container, mirror *cephfsmirror.Container, directoryCount int, removedPeer string) {
	t.Helper()
	data, err := source.Ceph(ctx, "fs", "get", mirror.SourceFilesystem, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var filesystem struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(data, &filesystem); err != nil || filesystem.ID <= 0 {
		t.Fatalf("decode CephFS filesystem ID: output=%s error=%v", data, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	var last string
	for {
		code, r, err := mirror.Exec(waitCtx, []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "status", fmt.Sprintf("%s@%d", mirror.SourceFilesystem, filesystem.ID)}, tcexec.Multiplexed())
		if err != nil {
			last = err.Error()
		} else {
			output, err := io.ReadAll(r)
			last = string(output)
			var state struct {
				Peers    map[string]json.RawMessage `json:"peers"`
				SnapDirs *struct {
					Count int `json:"dir_count"`
				} `json:"snap_dirs"`
			}
			if err == nil && code == 0 && json.Unmarshal(output, &state) == nil {
				_, peerPresent := state.Peers[removedPeer]
				if state.SnapDirs != nil && state.Peers != nil && state.SnapDirs.Count == directoryCount && (removedPeer == "" || !peerPresent) {
					return
				}
			}
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("CephFS daemon did not consume membership change: directories=%d removedPeer=%s last=%s", directoryCount, removedPeer, last)
		case <-time.After(time.Second):
		}
	}
}

// CephFSVerifyMirror returns the CephFSInterClusterScript arguments that compare
// the mirrored /federation snapshot name with the archive of its source. A
// release without CapabilityCephFSMirrorRootMode leaves the destination
// directory at the mode cephfs-mirror creates it with, so there the root must
// have exactly that mode. Every other field and entry must equal the source.
func CephFSVerifyMirror(t *testing.T, ctx context.Context, source *ceph.Container, name, archive string) []string {
	t.Helper()
	args := []string{"verify-mirror", "/federation/.snap/" + name, archive}
	if !CapabilitySupported(t, ctx, source, CapabilityCephFSMirrorRootMode) {
		args = append(args, "0755")
	}
	return args
}

//go:embed scripts/cephfs_intercluster.py
var CephFSInterClusterScript string
