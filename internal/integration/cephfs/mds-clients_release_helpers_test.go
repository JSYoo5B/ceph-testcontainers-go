package cephfs_test

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfssession "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/testcontainers/testcontainers-go"
)

// cephFSReleaseClientActor keeps one libcephfs mount and one O_RDWR fd with an
// exclusive flock (owner 1). It writes and fsyncs the base bytes, takes the lock
// and publishes receipt 1. Each later receipt answers one gate, and a gate with
// a path reads it from the file "<gate>.path":
//
//	2 "io"        reads the base, appends the tail and fsyncs, through the fd
//	3 "peer"      reads the file at the path
//	4 "unlock"    releases the lock
//	5 "snapshot"  reads the file at the path
//	6 "quota"     writes 8 MiB to a new file at the path
//	7 "finish"    closes the fd and unmounts
//
// A libcephfs error becomes the receipt's errno. Arguments after the common
// ones: the file, and the hex of the base and the tail.
var cephFSReleaseClientActor = harness.CephFSActorHelpers + cephFSReleaseClientActorBody

//go:embed scripts/release_client_actor.py
var cephFSReleaseClientActorBody harness.CephFSActorScript

// cephFSPeerIO replaces a file by the given bytes, or prints the hex of one,
// through a mount of its own.
const cephFSPeerIO = `
import cephfs, json, os, sys
name, path, data = sys.argv[1].encode(), sys.argv[2].encode(), bytes.fromhex(sys.argv[3])
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.conf_set("client_mount_timeout", "30")
fs.mount(filesystem_name=name)
try:
    if data:
        fd = fs.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o644)
        assert fs.write(fd, data, 0) == len(data)
        fs.fsync(fd, 0)
    else:
        fd = fs.open(path, os.O_RDONLY, 0)
        data = fs.read(fd, 0, fs.fstat(fd).st_size + 1)
    fs.close(fd)
    print(json.dumps({"data": data.hex()}))
finally:
    fs.unmount()
    fs.shutdown()
`

// peerWrite replaces the file at path through a new mount in client.
func (m *mixedMDSCluster) peerWrite(t *testing.T, ctx context.Context, client testcontainers.Container, path string, data []byte) {
	t.Helper()
	harness.ExecCommand(t, ctx, client, "python3", "-c", cephFSPeerIO, m.fs.FilesystemName, path, hex.EncodeToString(data))
}

// peerReads requires that a new mount in client reads exactly want at path.
func (m *mixedMDSCluster) peerReads(t *testing.T, ctx context.Context, client testcontainers.Container, path string, want []byte) {
	t.Helper()
	out := harness.ExecOutput(t, ctx, client, "python3", "-c", cephFSPeerIO, m.fs.FilesystemName, path, "")
	var got struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal([]byte(harness.LastJSONLine(out)), &got); err != nil || got.Data != hex.EncodeToString(want) {
		t.Fatalf("%s reads %.256s: %v, want %x", path, out, err, want)
	}
}

// clientOf starts a client container of release r for m's cluster.
func (m *mixedMDSCluster) clientOf(t *testing.T, ctx context.Context, r harness.PairRelease) testcontainers.Container {
	t.Helper()
	client, err := testcontainers.Run(ctx, r.Images.Client, m.cluster.WithClient(), ceph.WithIdleEntrypoint())
	if client != nil {
		testcontainers.CleanupContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := harness.NativeBinaryRelease(t, ctx, client, "ceph"); got != r.Release {
		t.Fatalf("the client container runs %s, want %s", got, r.Release)
	}
	return client
}

// requireManager checks the release that the active MGR reports.
func (m *mixedMDSCluster) requireManager(t *testing.T, ctx context.Context, want string) {
	t.Helper()
	if got, err := mgrcommand.ActiveRelease(ctx, m.cluster); err != nil || got != want {
		t.Fatalf("the active MGR runs %q, want %s: %v", got, want, err)
	}
}

// releaseClient is a running cephFSReleaseClientActor and its session.
type releaseClient struct {
	*cephFSActorRun
	m          *mixedMDSCluster
	release    string
	path       string
	base, tail []byte
	client     uint64
	inode      uint64
	session    cephfssession.Session
}

func (m *mixedMDSCluster) startReleaseClient(t *testing.T, ctx context.Context, in testcontainers.Container, release string) *releaseClient {
	t.Helper()
	c := &releaseClient{m: m, release: release, path: "/kept/file", base: []byte("written before\x00\xff\n"), tail: []byte("appended later\x00\xfe\n")}
	c.cephFSActorRun = startCephFSActor(t, ctx, m.cluster, in, cephFSReleaseClientActor, m.fs.FilesystemName, "/tmp/release-client",
		c.path, hex.EncodeToString(c.base), hex.EncodeToString(c.tail))
	opened := c.Receipt(t, ctx, 1)
	if opened.Client == 0 || opened.Inode == 0 || opened.Size != int64(len(c.base)) {
		t.Fatalf("receipt 1 = %+v", opened)
	}
	c.client, c.inode = opened.Client, opened.Inode
	c.session = cephFSRetainedSession(t, ctx, m.fs, c.client, 0)
	c.requireRelease(t, ctx)
	return c
}

// requireRelease checks the release that libcephfs gave the MDS of rank 0 for
// this session.
func (c *releaseClient) requireRelease(t *testing.T, ctx context.Context) {
	t.Helper()
	active, ok := activeRank(cephFSTopologyStatus(t, ctx, c.m.fs), 0)
	if !ok {
		t.Fatal("rank 0 has no active MDS")
	}
	var metadata struct {
		Version string `json:"ceph_version"`
	}
	raw := cephFSRawSession(t, ctx, c.m.cluster, active.Name, c.client)["client_metadata"]
	if err := json.Unmarshal(raw, &metadata); err != nil || !slices.Contains(strings.Fields(metadata.Version), c.release) {
		t.Fatalf("session of client.%d has metadata %.512s, want release %s: %v", c.client, raw, c.release, err)
	}
}

// requireSessionKept checks that rank 0 serves the session of startReleaseClient
// and that the client's address is not blocklisted. The MDS's own address may be.
func (c *releaseClient) requireSessionKept(t *testing.T, ctx context.Context) {
	t.Helper()
	after := cephFSRetainedSession(t, ctx, c.m.fs, c.client, 0)
	if after.Address != c.session.Address || after.PID != c.session.PID {
		t.Fatalf("session of client.%d is %+v, before %+v", c.client, after, c.session)
	}
	c.requireRelease(t, ctx)
	entries, err := harness.ObserveCluster(c.m.cluster).BlocklistEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(entries, func(entry ceph.BlocklistEntry) bool { return entry.Address == c.session.Address }) {
		t.Fatalf("client.%d %s was blocklisted: %+v", c.client, c.session.Address, entries)
	}
}

// at gives a gate its path and opens it, and returns the receipt.
func (c *releaseClient) at(t *testing.T, ctx context.Context, gate, path string, phase int) cephFSActorReceipt {
	t.Helper()
	harness.ExecOutput(t, ctx, c.cephFSActorRun.client, "sh", "-c", `printf %s "$1" > "$2"`, "sh", path, c.workdir+"/"+gate+".path")
	c.Open(t, ctx, gate)
	return c.Receipt(t, ctx, phase)
}

// work uses the kept fd, lock and mount beside clients in peer, a container of
// the other release, and then closes them.
func (c *releaseClient) work(t *testing.T, ctx context.Context, peer testcontainers.Container) {
	t.Helper()
	m := c.m
	whole := slices.Concat(c.base, c.tail)
	c.Open(t, ctx, "io")
	if got := c.Receipt(t, ctx, 2); got.Errno != 0 || got.Read != hex.EncodeToString(c.base) || got.Full != hex.EncodeToString(whole) || got.Inode != c.inode || got.Size != int64(len(whole)) {
		t.Fatalf("I/O through the kept fd: %+v", got)
	}
	m.peerReads(t, ctx, peer, c.path, whole)
	const fromPeer = "/written-by-peer"
	answer := []byte("from the other release\x00\xfd\n")
	m.peerWrite(t, ctx, peer, fromPeer, answer)
	c.requireBytes(t, c.at(t, ctx, "peer", fromPeer, 3), fromPeer, answer)
	c.handOverLock(t, ctx, peer)

	volume, err := subvolume.Create(ctx, m.fs, subvolume.Config{Name: "limited", SizeBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	live, kept := []byte("changed after the snapshot"), []byte("in the snapshot")
	m.peerWrite(t, ctx, peer, volume.Path+"/data", kept)
	snapshot, err := volume.CreateSnapshot(ctx, "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	m.peerWrite(t, ctx, peer, volume.Path+"/data", live)
	c.requireBytes(t, c.at(t, ctx, "snapshot", snapshot.Path+"/data", 5), snapshot.Path, kept)
	const edquot = 122
	if got := c.at(t, ctx, "quota", volume.Path+"/too-large", 6); got.Errno != edquot {
		t.Fatalf("8 MiB in a subvolume of 4 MiB: %+v, want EDQUOT (%d)", got, edquot)
	}
	c.requireSessionKept(t, ctx)
	c.Open(t, ctx, "finish")
	if closed := c.Receipt(t, ctx, 7); !closed.Closed || closed.Errno != 0 {
		t.Fatalf("closing receipt = %+v", closed)
	}
	c.Wait(t, ctx)
}

func (c *releaseClient) requireBytes(t *testing.T, got cephFSActorReceipt, path string, want []byte) {
	t.Helper()
	if got.Errno != 0 || got.Full != hex.EncodeToString(want) {
		t.Fatalf("client.%d of %s reads %s as %+v, want %x", c.client, c.release, path, got, want)
	}
}

// handOverLock shows that the kept client still holds its lock: a client in
// peer is refused it, waits for it, and gets it only after the release.
func (c *releaseClient) handOverLock(t *testing.T, ctx context.Context, peer testcontainers.Container) {
	t.Helper()
	active, _ := activeRank(cephFSTopologyStatus(t, ctx, c.m.fs), 0)
	single := &cephFSSingleMDS{Cluster: c.m.cluster, Client: peer, FS: c.m.fs, MDS: active}
	contender := startFlockActor(t, ctx, single, peer, "/tmp/release-contender", c.path, "ex-nb", "ex", "un")
	if contender.inode != c.inode || contender.client == c.client {
		t.Fatalf("the contender client.%d opened inode %d, want %d", contender.client, contender.inode, c.inode)
	}
	const ewouldblock = 11
	if got := contender.run(t, ctx, 0); got.Errno != ewouldblock {
		t.Fatalf("non-blocking lock beside the kept one: %+v, want EWOULDBLOCK (%d)", got, ewouldblock)
	}
	contender.start(t, ctx, 1)
	mdsWaitingFlock(t, ctx, single, flockWait{client: contender.client, rule: 2, inode: c.inode})
	if contender.Published(t, ctx, 3) {
		t.Fatal("the contender's blocking lock returned while the kept client held the lock")
	}
	c.Open(t, ctx, "unlock")
	if got := c.Receipt(t, ctx, 4); got.Errno != 0 {
		t.Fatalf("unlock: %+v", got)
	}
	if got := contender.Receipt(t, ctx, 3); got.Errno != 0 {
		t.Fatalf("blocking lock after the unlock: %+v", got)
	}
	if got := contender.run(t, ctx, 2); got.Errno != 0 {
		t.Fatalf("the contender's unlock: %+v", got)
	}
	contender.close(t, ctx)
}

func testCephFSOlderClientKeepsSessionOverMDSUpgrade(t *testing.T, older, newer harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		m := startMixedMDSCluster(t, ctx, older, newer)
		m.requireManager(t, ctx, newer.Release)
		m.cloneWithOlderMDS(t, ctx)

		kept := m.startReleaseClient(t, ctx, m.clientOf(t, ctx, older), older.Release)
		replacement := m.replaceOld(t, ctx)
		kept.requireSessionKept(t, ctx)
		kept.work(t, ctx, m.clientOf(t, ctx, newer))
		if err := m.old.RemoveStopped(ctx); err != nil {
			t.Fatal(err)
		}
		t.Logf("client.%d of %s kept its session, fd and flock while rank 0 moved from mds.%s of %s to mds.%s of %s", kept.client, older.Release,
			m.old.DaemonName, older.Release, replacement.DaemonName, newer.Release)
	})
}

// cloneWithOlderMDS makes a subvolume snapshot through the newer MGR on the
// older MDS, clones it and checks the bytes of the clone.
func (m *mixedMDSCluster) cloneWithOlderMDS(t *testing.T, ctx context.Context) {
	t.Helper()
	m.checkMDS(t, ctx, m.old, m.older)
	source, err := subvolume.Create(ctx, m.fs, subvolume.Config{Name: "source"})
	if err != nil {
		t.Fatal(err)
	}
	cloned, changed := bytes.Repeat([]byte("cloned\n"), 1<<10), []byte("changed after the snapshot")
	m.peerWrite(t, ctx, m.client, source.Path+"/data", cloned)
	snapshot, err := source.CreateSnapshot(ctx, "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	m.peerWrite(t, ctx, m.client, source.Path+"/data", changed)
	clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "restored"})
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	restored, err := clone.Wait(waitCtx)
	if err != nil {
		t.Fatal(err)
	}
	m.peerReads(t, ctx, m.client, restored.Path+"/data", cloned)
	m.peerReads(t, ctx, m.client, source.Path+"/data", changed)
}

func testCephFSNewerClientOnOlderCluster(t *testing.T, older, newer harness.PairRelease) {
	onMDSBridge(t, func(t *testing.T, ctx context.Context) {
		m := startMDSClusterOf(t, ctx, older, older)
		m.requireManager(t, ctx, older.Release)
		client := m.startReleaseClient(t, ctx, m.clientOf(t, ctx, newer), newer.Release)
		client.work(t, ctx, m.clientOf(t, ctx, older))
	})
}
