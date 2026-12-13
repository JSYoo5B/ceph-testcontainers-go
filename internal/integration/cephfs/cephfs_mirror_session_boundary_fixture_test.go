//go:build all || (integration && multicluster && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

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

// cephFSRestartingDaemon answers fs mirror status with old until it is
// restarted, then with an unregistered-command reply invalid times (forever
// for -1) and then with renewed. Its Exec ignores a cancelled context, as an
// exec that has already been dispatched does.
type cephFSRestartingDaemon struct {
	testcontainers.Container
	old, renewed string
	invalid      int
	restarted    bool
}

func (d *cephFSRestartingDaemon) Stop(context.Context, *time.Duration) error { return nil }

func (d *cephFSRestartingDaemon) Start(ctx context.Context) error {
	d.restarted = true
	return ctx.Err()
}

func (d *cephFSRestartingDaemon) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	switch {
	case !d.restarted:
		return 0, strings.NewReader(d.old), nil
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
