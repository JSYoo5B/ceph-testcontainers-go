package cephfs_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestCephFSMirrorSessionBoundaryReadsBothExecEncodings(t *testing.T) {
	const session = `{"rados_inst":"session-address","peers":{"peer":{"remote":{"client_name":"client.peer","cluster_name":"site","fs_name":"destination"}}}}`
	var framed bytes.Buffer
	header := [8]byte{byte(stdcopy.Stdout)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(session)))
	framed.Write(header[:])
	framed.WriteString(session)
	envelope, _ := json.Marshal(map[string]any{"schema_version": 1, "stdout": []byte(session), "stderr": []byte{}, "exit_code": 0})
	replay := []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "peer", "status", "filesystem@1", "peer"}
	supervisedReplay := append([]string{"python3", "-c", supervised.Script, "16777216", "-1", "inf"}, replay...)
	for _, reply := range []struct {
		raw  []byte
		args []string
	}{{[]byte(session), replay}, {framed.Bytes(), replay}, {envelope, supervisedReplay}} {
		raw := reply.raw
		before := bytes.Clone(raw)
		boundary := &cephFSMirrorSessionBoundary{Container: cephFSBoundaryReply{raw: raw}, fired: true}
		code, reader, readErr := boundary.Exec(t.Context(), reply.args)
		if readErr != nil || code != 0 || !boundary.replayObserved {
			t.Fatalf("replay capture failed: code=%d error=%v", code, readErr)
		}
		returned, readErr := io.ReadAll(reader)
		if readErr != nil || !bytes.Equal(returned, before) || !bytes.Equal(boundary.replayRaw, before) {
			t.Fatalf("replay framing changed: returned=%q retained=%q error=%v", returned, boundary.replayRaw, readErr)
		}
		identity, err := cephFSBoundarySession(raw, "peer")
		if err != nil || identity.Address != "session-address" || identity.Peer.Client != "client.peer" || identity.Peer.Site != "site" || identity.Peer.Filesystem != "destination" || !bytes.Equal(raw, before) {
			t.Fatalf("original session bytes changed or identity lost: %+v %v", identity, err)
		}
	}
	for _, raw := range []string{
		`{}`, `{"rados_inst":"new","peers":{}}`,
		strings.Replace(session, `"session-address"`, `""`, 1),
		strings.Replace(session, `"client.peer"`, `""`, 1),
		`{"state":"failed",` + session[1:],
	} {
		if _, err := cephFSBoundarySession([]byte(raw), "peer"); err == nil {
			t.Fatalf("incomplete or unavailable replacement session accepted: %s", raw)
		}
	}
}

// cephFSBoundaryReply supplies raw Exec bytes to verify that evidence capture
// preserves the original reader's framing for its consumer.
type cephFSBoundaryReply struct {
	testcontainers.Container
	raw []byte
}

func (r cephFSBoundaryReply) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	return 0, bytes.NewReader(r.raw), nil
}

// The wait for the restarted daemon's new session runs on the test's own
// bound, not on the fixture call's: it completes after that call's bound has
// already run out, and it still fails when no new session ever appears.
func TestCephFSMirrorSessionBoundaryWaitsOnItsOwnBound(t *testing.T) {
	const old = `{"rados_inst":"old-address","peers":{"peer":{"remote":{"client_name":"client.peer","cluster_name":"site","fs_name":"destination"}}}}`
	const renewed = `{"rados_inst":"new-address","peers":{"peer":{"remote":{"client_name":"client.peer","cluster_name":"site","fs_name":"destination"}}}}`
	status := []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "status", "filesystem@1"}
	for _, c := range []struct {
		name      string
		invalid   int // replies of an unregistered command before the new session; -1 never ends
		wait      time.Duration
		completed bool
	}{
		{"new session after the fixture bound", 3, time.Minute, true},
		{"no new session", -1, 300 * time.Millisecond, false},
	} {
		daemon := &cephFSRestartingDaemon{old: old, renewed: renewed, invalid: c.invalid}
		boundary := &cephFSMirrorSessionBoundary{Container: daemon, testCtx: t.Context(), sessionWait: c.wait, peerID: "peer",
			mapping: func(context.Context) ([]byte, error) { return []byte(`{"state":"mapped","instance_id":"1"}`), nil }}
		// The fixture call's bound has run out by the time its exec fires.
		fixtureCtx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, err := boundary.Exec(fixtureCtx, status)
		if (err == nil) != c.completed {
			t.Fatalf("%s: exec error %v", c.name, err)
		}
		if !boundary.fired || boundary.completed != c.completed || !daemon.restarted {
			t.Fatalf("%s: fired=%t completed=%t restarted=%t failure=%v", c.name, boundary.fired, boundary.completed, daemon.restarted, boundary.failure)
		}
		// The fixture call's bound had run out, so the attempt shows nothing
		// about replay and the scenario must not count it.
		if c.completed && (boundary.failure != nil || !boundary.budgetSpent || boundary.oldAddress != "old-address" || boundary.newAddress != "new-address") {
			t.Fatalf("%s: old=%q new=%q failure=%v", c.name, boundary.oldAddress, boundary.newAddress, boundary.failure)
		}
		if !c.completed && (boundary.failure == nil || !strings.Contains(boundary.failure.Error(), "new native mirror session not observed")) {
			t.Fatalf("%s: failure=%v", c.name, boundary.failure)
		}
	}
}

// A final invalid command cannot tell us whether earlier queries succeeded.
// Drive the real restart hook through a stale session and two substituted peers.
func TestCephFSMirrorSessionBoundaryRetainsEarlierReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const old = `{"rados_inst":"old","peers":{"peer":{"remote":{"client_name":"client.peer","cluster_name":"site","fs_name":"destination"}}}}`
		other := strings.Replace(old, `"old"`, `"other"`, 1)
		daemon := &cephFSRestartingDaemon{old: old, invalid: -1, samples: []string{
			old, strings.Replace(other, `"peer":`, `"different":`, 1), strings.Replace(other, `"site"`, `"elsewhere"`, 1),
		}}
		b := &cephFSMirrorSessionBoundary{Container: daemon, testCtx: t.Context(), sessionWait: cephFSBoundarySessionWait, peerID: "peer",
			mapping: func(context.Context) ([]byte, error) { return []byte(`{}`), nil }}
		b.daemonIdentity = func(context.Context) string {
			if daemon.restarted {
				return "second"
			}
			return "first"
		}
		_, _, err := b.Exec(t.Context(), []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "status", "filesystem@1"})
		if b.completed || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("accepted stale or substituted session: completed=%t error=%v", b.completed, err)
		}
		if len(b.trace) > cephFSBoundarySampleLimit+1 {
			t.Fatalf("unbounded probe history: %d lines", len(b.trace))
		}
		trace := strings.Join(b.trace, "\n")
		for _, want := range []string{"socket=/var/run/ceph/cephfs-mirror.asok filesystem=filesystem@1 peer=peer", "daemon=first", "daemon=second", `address="old"`, `address="other"`, "elsewhere", "status=true peer_status=true", "status=false peer_status=false"} {
			if !strings.Contains(trace, want) {
				t.Errorf("missing %q in %s", want, trace)
			}
		}
		for _, want := range []string{"unchanged=1", "missing_peer=1", "different_peer=1", "exit=22", "query_errors="} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("missing %q in %v", want, err)
			}
		}
	})
}

func TestCephFSBoundaryCatalog(t *testing.T) {
	const base = `{"help":"help","get_command_descriptions":"list",`
	for data, want := range map[string]string{
		base + `"fs mirror status filesystem@10":"status","fs mirror peer status filesystem@1 peer2":"replay"}`: "status=false peer_status=false",
		base + `"fs mirror status filesystem@1":"status"}`:                                                      "status=true peer_status=false",
		base + `"fs mirror status filesystem@1":null}`:                                                          "unknown: invalid command description",
		`{}`: "unknown: invalid catalog",
	} {
		if got := cephFSBoundaryCatalog([]byte(data), "filesystem@1", "peer"); got != want {
			t.Errorf("%s: got %s, want %s", data, got, want)
		}
	}
}

func TestCephFSMirrorSessionBoundaryServiceIDs(t *testing.T) {
	data := []byte(`{"services":{"cephfs-mirror":{"daemons":{"summary":"","23":{"metadata":{"id":"owned"}},"17":{"metadata":{"id":"owned"}},"11":{"metadata":{"id":"other"}}}}}}`)
	if got := cephFSBoundaryServiceIDs(data, "client.owned"); got != "[17 23]" {
		t.Errorf("service GIDs = %s", got)
	}
}

// cephFSRestartingDaemon answers fs mirror status with old until it is
// restarted, then with samples and invalid-command replies (forever
// for -1) and then with renewed. Its Exec ignores a cancelled context, as an
// exec that has already been dispatched does.
type cephFSRestartingDaemon struct {
	testcontainers.Container
	old, renewed string
	invalid      int
	samples      []string
	restarted    bool
}

func (d *cephFSRestartingDaemon) Stop(context.Context, *time.Duration) error { return nil }

func (d *cephFSRestartingDaemon) Start(ctx context.Context) error {
	d.restarted = true
	return ctx.Err()
}

func (d *cephFSRestartingDaemon) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	switch {
	case args[len(args)-1] == "help":
		if d.restarted && d.invalid != 0 {
			return 0, strings.NewReader(`{"help":"help","get_command_descriptions":"list"}`), nil
		}
		return 0, strings.NewReader(`{"help":"help","get_command_descriptions":"list","fs mirror status filesystem@1":"status","fs mirror peer status filesystem@1 peer":"replay"}`), nil
	case !d.restarted:
		return 0, strings.NewReader(d.old), nil
	case len(d.samples) > 0:
		reply := d.samples[0]
		d.samples = d.samples[1:]
		return 0, strings.NewReader(reply), nil
	case d.invalid != 0:
		if d.invalid > 0 {
			d.invalid--
		}
		return 22, strings.NewReader("no valid command found\nadmin_socket: invalid command"), nil
	}
	return 0, strings.NewReader(d.renewed), nil
}

// An attempt counts only when the fixture call has enough of its bound left
// after the restart to read replay and confirm the session.
func TestCephFSMirrorSessionBoundaryBudget(t *testing.T) {
	live, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	short, cancelShort := context.WithTimeout(t.Context(), cephFSBoundaryMinBudget/2)
	defer cancelShort()
	done, cancelDone := context.WithCancel(t.Context())
	cancelDone()
	for name, c := range map[string]struct {
		ctx   context.Context
		spent bool
	}{"live": {live, false}, "unbounded": {t.Context(), false}, "short": {short, true}, "done": {done, true}} {
		if got := cephFSBoundaryBudgetSpent(c.ctx); got != c.spent {
			t.Errorf("%s: spent %t, want %t", name, got, c.spent)
		}
	}
}

// Only a confirmation guard of DirectoryStatus counts as the rejection of
// replay across sessions; a deadline or another failure does not.
func TestCephFSMixedReplayRejected(t *testing.T) {
	for _, rejection := range cephFSMixedReplayRejections {
		if !cephFSMixedReplayRejected(errors.New(rejection + " failed")) {
			t.Errorf("rejection not recognized: %s", rejection)
		}
	}
	for _, err := range []error{
		nil,
		context.DeadlineExceeded,
		fmt.Errorf("read CephFS mirror peer status: %w", context.DeadlineExceeded),
		fmt.Errorf("%s failed: %w", cephFSMixedReplayRejections[0], context.Canceled),
		errors.New("some owned CephFS mirror members are unavailable"),
	} {
		if cephFSMixedReplayRejected(err) {
			t.Errorf("accepted as a mixed replay rejection: %v", err)
		}
	}
}

// Readiness or replay published across the restart fails the attempt, also
// when its restart spent the fixture call's bound; only a clean spent attempt
// is repeated.
func TestCephFSBoundaryAttemptVerdict(t *testing.T) {
	synced := cephfsmirror.Snapshot{ID: 2, Name: "backup-1"}
	for name, c := range map[string]struct {
		boundary cephFSMirrorSessionBoundary
		status   cephfsmirror.DirectoryStatus
		retry    bool
		fail     bool
	}{
		"counted":                {boundary: cephFSMirrorSessionBoundary{fired: true, completed: true}},
		"spent, clean":           {boundary: cephFSMirrorSessionBoundary{fired: true, completed: true, budgetSpent: true}, retry: true},
		"spent, ready":           {boundary: cephFSMirrorSessionBoundary{fired: true, completed: true, budgetSpent: true}, status: cephfsmirror.DirectoryStatus{Ready: true}, fail: true},
		"spent, replay":          {boundary: cephFSMirrorSessionBoundary{fired: true, completed: true, budgetSpent: true}, status: cephfsmirror.DirectoryStatus{SnapshotsSynced: 1}, fail: true},
		"spent, synced snapshot": {boundary: cephFSMirrorSessionBoundary{fired: true, completed: true, budgetSpent: true}, status: cephfsmirror.DirectoryStatus{LastSyncedSnapshot: &synced}, fail: true},
		"counted, ready":         {boundary: cephFSMirrorSessionBoundary{fired: true, completed: true}, status: cephfsmirror.DirectoryStatus{Ready: true}, fail: true},
		"not completed":          {boundary: cephFSMirrorSessionBoundary{fired: true}, fail: true},
	} {
		retry, err := cephFSBoundaryAttemptVerdict(&c.boundary, c.status, nil)
		if (err != nil) != c.fail || (err == nil && retry != c.retry) {
			t.Errorf("%s: retry=%t err=%v", name, retry, err)
		}
	}
}
