//go:build all || (integration && multicluster)

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Read the expected checkpoint from the source native client. Destination snap
// IDs and mirror-reported last_synced_snap cannot supply this independent value.
func CephFSReadSourceSnapshot(t *testing.T, ctx context.Context, client testcontainers.Container, filesystem, script, directory, name string) cephfsmirror.Snapshot {
	t.Helper()
	raw := MultiClusterExecOutput(t, ctx, client, "python3", script, filesystem, "snapshot-checkpoint", directory, name)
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

func CephFSWaitObservedSnapshot(t *testing.T, ctx context.Context, mirror *cephfsmirror.Container, sourceClient testcontainers.Container, script string, expected cephfsmirror.DirectoryStatus, directory string, checkpoint cephfsmirror.Snapshot) cephfsmirror.DirectoryStatus {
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
	current := CephFSReadSourceSnapshot(t, waitCtx, sourceClient, expected.SourceFilesystem, script, directory, checkpoint.Name)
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

const CephFSInterClusterScript = `import base64
import cephfs
import hashlib
import json
import os
import stat
import sys

filesystem, phase, *args = sys.argv[1:]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())

def write(path, data, mode=0o640):
    fd = fs.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, mode)
    try:
        # libcephfs rejects a zero-length write with EINVAL. O_CREAT/O_TRUNC
        # still creates the actual empty file; fsync covers it below.
        if data:
            assert fs.write(fd, data, 0) == len(data), 'short write: ' + path
        fs.fsync(fd, False)
    finally:
        fs.close(fd)

def read(path, size):
    fd = fs.open(path, os.O_RDONLY)
    try:
        data = fs.read(fd, 0, size + 1)
        assert len(data) == size, 'short read: ' + path
        return data
    finally:
        fs.close(fd)

def children(path):
    names = []
    with fs.opendir(path) as directory:
        while True:
            entry = fs.readdir(directory)
            if entry is None:
                break
            if entry.d_name not in (b'.', b'..', b'.snap'):
                names.append(entry.d_name.decode('utf-8'))
    return sorted(names)

def capture(root):
    entries = []
    def visit(relative):
        path = root + ('/' + relative if relative else '')
        st = fs.stat(path, follow_symlink=False)
        item = {'path': relative, 'mode': stat.S_IMODE(st.st_mode), 'uid': st.st_uid, 'gid': st.st_gid}
        if stat.S_ISDIR(st.st_mode):
            item['kind'] = 'directory'
        elif stat.S_ISREG(st.st_mode):
            item['kind'] = 'file'
            data = read(path, st.st_size)
            item['data'] = base64.b64encode(data).decode('ascii')
            item['sha256'] = hashlib.sha256(data).hexdigest()
        elif stat.S_ISLNK(st.st_mode):
            item['kind'] = 'symlink'
            item['target'] = fs.readlink(path, 4096).decode('utf-8')
        else:
            raise AssertionError('unsupported fixture type: ' + path)
        # Preserve user attributes only. Ceph virtual layout/quota attributes
        # belong to a filesystem's configuration and are outside this fixture.
        item['xattrs'] = {}
        if item['kind'] != 'symlink':
            _, keys = fs.listxattr(path)
            for key in keys.split(b'\x00'):
                if key.startswith(b'user.'):
                    item['xattrs'][key.decode()] = base64.b64encode(fs.getxattr(path, key, 65536)).decode('ascii')
        entries.append(item)
        if item['kind'] == 'directory':
            for child in children(path):
                visit(relative + '/' + child if relative else child)
    visit('')
    return entries

def load_archive(path):
    with open(path) as reader:
        archive = json.load(reader)
    assert archive['format'] == 'testcontainers-cephfs-fixture-v1'
    for item in archive['entries']:
        relative = item['path']
        assert not relative.startswith('/') and '..' not in relative.split('/'), 'invalid archive path'
        if item['kind'] == 'file':
            data = base64.b64decode(item['data'], validate=True)
            assert hashlib.sha256(data).hexdigest() == item['sha256'], 'archive digest mismatch'
    return archive['entries']

try:
    if phase == 'seed':
        fs.mkdir('/federation', 0o750)
        fs.mkdir('/federation/nested', 0o700)
        fs.mkdir('/federation/nested/deeper', 0o750)
        # Escaped: Python 3.6 rejects non-ASCII -c text in the C locale.
        write('/federation/nested/deeper/\uc790\ub8cc.bin', bytes(range(256)) * 512, 0o600)
        write('/federation/empty', b'', 0o600)
        write('/federation/space name.txt', b'CephFS intercluster snapshot backup\n')
        write('/federation/remove-me', b'present only in the first snapshot')
        write('/federation/rename-me', b'content survives rename')
        fs.symlink('nested/deeper/\uc790\ub8cc.bin', '/federation/binary-link')
        fs.setxattr('/federation', 'user.testcontainers', b'root-metadata', 0)
        fs.setxattr('/federation/nested/deeper/\uc790\ub8cc.bin', 'user.testcontainers', b'binary-metadata-v1\x00\xff', 0)
        fs.chown('/federation/space name.txt', 1234, 2345)
        fs.chmod('/federation/space name.txt', 0o640)
        fs.sync_fs()
        fs.mkdir('/federation/.snap/backup-1', 0o755)
    elif phase == 'mutate':
        write('/federation/nested/deeper/\uc790\ub8cc.bin', b'updated snapshot payload\n' * 3000, 0o600)
        fs.setxattr('/federation/nested/deeper/\uc790\ub8cc.bin', 'user.testcontainers', b'binary-metadata-v2', 0)
        fs.unlink('/federation/remove-me')
        fs.rename('/federation/rename-me', '/federation/renamed')
        write('/federation/new-after-outage', b'written while mirror was stopped', 0o600)
        fs.sync_fs()
        fs.mkdir('/federation/.snap/backup-2', 0o755)
    elif phase == 'membership-checkpoint':
        label, snapshot = args
        write('/federation/membership-' + label, ('new bytes while ' + label + '\n').encode() * 2048, 0o600)
        fs.sync_fs()
        fs.mkdir('/federation/.snap/' + snapshot, 0o755)
    elif phase == 'archive':
        root, archive_path = args
        entries = capture(root)
        with open(archive_path, 'w') as writer:
            json.dump({'format': 'testcontainers-cephfs-fixture-v1', 'entries': entries}, writer, sort_keys=True)
        print(json.dumps({'entries': len(entries), 'files': sum(e['kind'] == 'file' for e in entries), 'action': 'archived'}))
    elif phase == 'restore':
        root, archive_path = args
        entries = load_archive(archive_path)
        for item in entries:
            path = root + ('/' + item['path'] if item['path'] else '')
            if item['kind'] == 'directory':
                fs.mkdir(path, 0o700)
            elif item['kind'] == 'file':
                write(path, base64.b64decode(item['data']), 0o600)
            elif item['kind'] == 'symlink':
                fs.symlink(item['target'], path)
            fs.chown(path, item['uid'], item['gid'], follow_symlink=False)
            if item['kind'] != 'symlink':
                fs.chmod(path, item['mode'])
                for key, value in item['xattrs'].items():
                    fs.setxattr(path, key, base64.b64decode(value), 0)
        fs.sync_fs()
    elif phase in ('verify', 'verify-mirror'):
        root, archive_path, *root_mode = args
        expected = load_archive(archive_path)
        actual = capture(root)
        xattr_differences = []
        if root_mode:
            assert phase == 'verify-mirror' and len(root_mode) == 1 and expected[0]['path'] == '', 'invalid root mode expectation'
            expected[0]['mode'] = int(root_mode[0], 8)
        if phase == 'verify-mirror':
            # Native snapshot mirroring and this application backup are
            # different mechanisms. Report native user-xattr preservation
            # independently instead of silently claiming archive semantics.
            assert [e['path'] for e in actual] == [e['path'] for e in expected], 'mirrored paths differ'
            for observed, wanted in zip(actual, expected):
                if observed['xattrs'] != wanted['xattrs']:
                    xattr_differences.append(wanted['path'] or '.')
                del observed['xattrs']
                del wanted['xattrs']
        if actual != expected:
            assert [e['path'] for e in actual] == [e['path'] for e in expected], 'snapshot/restore paths differ at ' + root
            # Report every differing entry and field, and the values of the
            # short metadata fields, without dumping the binary fixture's
            # base64 payload into integration logs.
            differences = []
            for observed, wanted in zip(actual, expected):
                for key in sorted(set(observed) | set(wanted)):
                    if observed.get(key) == wanted.get(key):
                        continue
                    difference = root + '/' + wanted['path'] + ': ' + key
                    if key == 'mode':
                        difference += ' %04o, want %04o' % (observed[key], wanted[key])
                    elif key in ('uid', 'gid', 'kind'):
                        difference += ' %s, want %s' % (observed[key], wanted[key])
                    differences.append(difference)
            raise AssertionError('snapshot/restore mismatch at ' + '; '.join(differences))
        print(json.dumps({'entries': len(actual), 'files': sum(e['kind'] == 'file' for e in actual), 'action': 'verified', 'root_mode': '%04o' % actual[0]['mode'], 'user_xattr_difference_paths': xattr_differences}))
    elif phase == 'snapshot-state':
        name, expectation = args
        try:
            fs.stat('/federation/.snap/' + name)
            present = True
        except cephfs.ObjectNotFound:
            present = False
        assert present == (expectation == 'present'), 'snapshot state still pending'
    elif phase == 'snapshot-checkpoint':
        root, name = args
        assert root.startswith('/') and '\x00' not in root, 'invalid snapshot root'
        assert name and name not in ('.', '..') and '/' not in name and '\x00' not in name, 'invalid snapshot name'
        snapshot_path = root.rstrip('/') + '/.snap/' + name
        info = fs.snap_info(snapshot_path)
        snapshot_id = info['id']
        assert type(snapshot_id) is int and 1 <= snapshot_id <= 18446744073709551613, 'invalid source snapshot ID'
        print(json.dumps({'id': snapshot_id, 'name': name}, sort_keys=True))
    elif phase == 'remove-snapshot':
        fs.rmdir('/federation/.snap/' + args[0])
    else:
        raise AssertionError('unknown phase: ' + phase)
finally:
    fs.shutdown()
`
