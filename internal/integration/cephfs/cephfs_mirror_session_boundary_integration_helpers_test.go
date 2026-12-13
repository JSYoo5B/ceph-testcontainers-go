//go:build all || (integration && multicluster)

package cephfs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// cephFSMirrorSessionBoundary retains one actual session reply while restarting
// its container. Exec returns the exact original bytes and reader framing. The
// subsequent replay and confirmation commands run against the restarted daemon.
// No fixture lifecycle method is called while DirectoryStatus holds its lock.
type cephFSMirrorSessionBoundary struct {
	testcontainers.Container
	// mapping reads the native directory mapping of the source filesystem.
	mapping func(context.Context) ([]byte, error)
	// testCtx and sessionWait bound the restart and the wait for the
	// restarted daemon's new session. They are the test's own, not the
	// bound of the fixture call whose exec fires the boundary: a restarted
	// cephfs-mirror can take longer to register its commands than that
	// call has left.
	testCtx                       context.Context
	sessionWait                   time.Duration
	filesystem, directory, peerID string
	fired, completed              bool
	oldAddress, newAddress        string
	beforeMapping, afterMapping   []byte
	failure                       error
	replayObserved                bool
	replayCode                    int
	replayRaw                     []byte
	replayErr                     error
	// budgetSpent records that the restart completed with less than
	// cephFSBoundaryMinBudget left of the bound of the fixture call that
	// fired it, so the call could not go on to its replay read and
	// confirmation: such an attempt shows nothing about mixed replay.
	budgetSpent bool
}

// cephFSBoundaryMinBudget is what the fixture call must have left after the
// restart to read replay and confirm the session.
const cephFSBoundaryMinBudget = 10 * time.Second

// cephFSBoundaryBudgetSpent reports whether ctx, the bound of the fixture
// call that fired the boundary, has less than cephFSBoundaryMinBudget left.
func cephFSBoundaryBudgetSpent(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && time.Until(deadline) < cephFSBoundaryMinBudget
}

func (b *cephFSMirrorSessionBoundary) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	code, reader, err := b.Container.Exec(ctx, args, opts...)
	command := cephFSBoundaryCommand(args)
	if b.fired && len(command) == 9 && slices.Equal(command[:7], []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "peer", "status"}) {
		b.replayObserved, b.replayCode, b.replayErr = true, code, err
		if err != nil {
			return code, reader, err
		}
		b.replayRaw, b.replayErr = io.ReadAll(reader)
		return code, bytes.NewReader(bytes.Clone(b.replayRaw)), b.replayErr
	}
	if b.fired || err != nil || code != 0 || len(command) != 7 || !slices.Equal(command[:6], []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "status"}) {
		return code, reader, err
	}
	b.fired = true
	raw, err := io.ReadAll(reader)
	if err != nil {
		b.failure = err
		return code, nil, err
	}
	b.failure = b.restartBetweenReads(command, raw)
	if b.failure != nil {
		return code, nil, b.failure
	}
	b.budgetSpent = cephFSBoundaryBudgetSpent(ctx)
	return code, bytes.NewReader(bytes.Clone(raw)), nil
}

// restartBetweenReads runs on the boundary's own bound (testCtx and
// sessionWait), not on the bound of the exec that fired it.
func (b *cephFSMirrorSessionBoundary) restartBetweenReads(args []string, raw []byte) error {
	old, err := cephFSBoundarySession(raw, b.peerID)
	if err != nil {
		return err
	}
	b.oldAddress = old.Address
	ctx, cancel := context.WithTimeout(b.testCtx, b.sessionWait)
	defer cancel()
	b.beforeMapping, err = b.mapping(ctx)
	if err != nil {
		return err
	}
	grace := time.Second
	if err := b.Container.Stop(ctx, &grace); err != nil {
		return fmt.Errorf("stop native mirror at session-read boundary: %w", err)
	}
	if err := b.Container.Start(ctx); err != nil {
		return fmt.Errorf("start native mirror at session-read boundary: %w", err)
	}
	var lastErr error
	for {
		code, reader, err := b.Container.Exec(ctx, args, tcexec.Multiplexed())
		if err == nil {
			var out []byte
			out, err = io.ReadAll(reader)
			if err == nil && code == 0 {
				var current cephFSBoundarySessionIdentity
				current, err = cephFSBoundarySession(out, b.peerID)
				if err == nil && current.Address != old.Address && current.Peer == old.Peer {
					b.newAddress = current.Address
					b.afterMapping, err = b.mapping(ctx)
					b.completed = err == nil
					return err
				}
			}
			lastErr = fmt.Errorf("new session: exit=%d data=%s error=%v", code, out, err)
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("new native mirror session not observed: %w (last=%v)", ctx.Err(), lastErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type cephFSBoundarySessionIdentity struct {
	Address string
	Peer    struct {
		Client     string `json:"client_name"`
		Site       string `json:"cluster_name"`
		Filesystem string `json:"fs_name"`
	}
}

// cephFSBoundaryCommand returns the native command words of an exec: the
// words after the fixture's process supervisor and its three limits, or args.
func cephFSBoundaryCommand(args []string) []string {
	if len(args) > 6 && args[0] == "python3" && args[1] == "-c" && args[2] == supervised.Script {
		return args[6:]
	}
	return args
}

// cephFSBoundaryOutput decodes a copy for logging and identity checks without
// changing the exact plain, framed or supervisor envelope bytes returned to
// the original caller.
func cephFSBoundaryOutput(raw []byte) ([]byte, error) {
	var envelope struct {
		Schema *int   `json:"schema_version"`
		Stdout []byte `json:"stdout"`
	}
	if json.Unmarshal(raw, &envelope) == nil && envelope.Schema != nil {
		return envelope.Stdout, nil
	}
	if json.Valid(raw) {
		return bytes.Clone(raw), nil
	}
	var stdout, stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, bytes.NewReader(raw)); err != nil {
		return nil, err
	}
	return stdout.Bytes(), nil
}

func cephFSBoundarySession(raw []byte, peerID string) (cephFSBoundarySessionIdentity, error) {
	var result cephFSBoundarySessionIdentity
	data, err := cephFSBoundaryOutput(raw)
	if err != nil {
		return result, err
	}
	var native struct {
		Address string          `json:"rados_inst"`
		State   json.RawMessage `json:"state"`
		Peers   map[string]struct {
			Remote json.RawMessage `json:"remote"`
		} `json:"peers"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return result, err
	}
	if len(native.State) != 0 {
		return result, fmt.Errorf("native mirror session is unavailable: %s", native.State)
	}
	result.Address = native.Address
	if err := json.Unmarshal(native.Peers[peerID].Remote, &result.Peer); err != nil {
		return result, err
	}
	if result.Address == "" || result.Peer.Client == "" || result.Peer.Site == "" || result.Peer.Filesystem == "" {
		return result, fmt.Errorf("incomplete native mirror session identity: %s", data)
	}
	return result, nil
}

// cephFSBoundarySessionWait bounds the restart of the mirror daemon at the
// session boundary and the wait for its new session.
const cephFSBoundarySessionWait = 3 * time.Minute

// cephFSBoundaryAttempts bounds the observations the scenario fires the
// boundary in. Only an attempt whose restart spent the fixture call's bound
// is repeated: it shows nothing about replay across sessions.
const cephFSBoundaryAttempts = 3

// cephFSMixedReplayRejections are the confirmation guards of DirectoryStatus
// that reject replay read from a session other than the selected one.
var cephFSMixedReplayRejections = []string{
	"CephFS selected filesystem session changed during observation",
	"CephFS directory assignment changed during observation",
	"CephFS selected watcher association changed during observation",
}

func checkCephFSMirrorSessionBoundary(t *testing.T, ctx context.Context, mirror *cephfsmirror.Container, source *ceph.Container, expected cephfsmirror.DirectoryStatus) {
	t.Helper()
	daemons := mirror.Daemons()
	if len(daemons) != 1 {
		t.Fatalf("session boundary requires one owned mirror daemon, got %d", len(daemons))
	}
	daemon := daemons[0]
	original := daemon.Container
	// This scenario has not started its watch yet. Restore even on a failed
	// assertion so fixture cleanup always uses the original container handle.
	defer func() { daemon.Container = original }()
	var boundary *cephFSMirrorSessionBoundary
	var status cephfsmirror.DirectoryStatus
	var err error
	for attempt := 1; attempt <= cephFSBoundaryAttempts; attempt++ {
		boundary = &cephFSMirrorSessionBoundary{Container: original, testCtx: ctx, sessionWait: cephFSBoundarySessionWait, filesystem: expected.SourceFilesystem, directory: "/federation", peerID: expected.PeerID}
		boundary.mapping = func(ctx context.Context) ([]byte, error) {
			return source.Ceph(ctx, "fs", "snapshot", "mirror", "dirmap", boundary.filesystem, boundary.directory)
		}
		daemon.Container = boundary
		status, err = mirror.DirectoryStatus(ctx, "/federation")
		daemon.Container = original
		retry, verdict := cephFSBoundaryAttemptVerdict(boundary, status, err)
		if verdict != nil {
			t.Fatal(verdict)
		}
		if !retry {
			break
		}
		t.Logf("CEPHFS_SESSION_BOUNDARY_BUDGET_SPENT attempt=%d old_session=%s new_session=%s observation_error=%v", attempt, boundary.oldAddress, boundary.newAddress, err)
		if attempt == cephFSBoundaryAttempts {
			t.Fatalf("the mirror restart spent the observation bound in all %d attempts; replay across sessions was never exercised", attempt)
		}
		if _, err := mirror.WaitDirectoryReady(ctx, "/federation"); err != nil {
			t.Fatalf("observation did not recover before the next boundary attempt: %v", err)
		}
	}
	var before, after struct {
		State    string `json:"state"`
		Instance string `json:"instance_id"`
	}
	if json.Unmarshal(boundary.beforeMapping, &before) != nil || json.Unmarshal(boundary.afterMapping, &after) != nil {
		t.Fatalf("cannot decode actual boundary mappings: before=%s after=%s", boundary.beforeMapping, boundary.afterMapping)
	}
	staleMapping := before.State == "mapped" && before.Instance != "" && before == after
	t.Logf("CEPHFS_SESSION_READ_BOUNDARY old_session=%s new_session=%s old_mapping=%+v new_mapping=%+v unchanged_mapping_with_new_session=%t observed_ready=%t observation_error=%v", boundary.oldAddress, boundary.newAddress, before, after, staleMapping, status.Ready, err)
	replay, replayDecodeErr := cephFSBoundaryOutput(boundary.replayRaw)
	t.Logf("CEPHFS_SESSION_BOUNDARY_REPLAY queried=%t exit=%d read_error=%v framing_error=%v native_peer_status=%s", boundary.replayObserved, boundary.replayCode, boundary.replayErr, replayDecodeErr, replay)
	if !boundary.replayObserved || boundary.replayErr != nil || boundary.replayCode != 0 {
		t.Fatalf("the observation did not read replay from the restarted daemon: queried=%t exit=%d error=%v", boundary.replayObserved, boundary.replayCode, boundary.replayErr)
	}
	if !cephFSMixedReplayRejected(err) {
		t.Fatalf("the observation did not reject replay across sessions in its confirmation: %v", err)
	}
	if _, err := mirror.WaitDirectoryReady(ctx, "/federation"); err != nil {
		t.Fatalf("normal observation did not recover after native read-boundary restart: %v", err)
	}
}

// cephFSBoundaryAttemptVerdict judges one observation that fired the
// boundary: an error when the boundary did not complete or the observation
// published readiness or replay across the restart, which must fail whether
// or not the attempt spent its bound; otherwise whether to repeat it because
// its restart spent the fixture call's bound.
func cephFSBoundaryAttemptVerdict(boundary *cephFSMirrorSessionBoundary, status cephfsmirror.DirectoryStatus, observation error) (retry bool, err error) {
	if !boundary.fired || !boundary.completed || boundary.failure != nil {
		return false, fmt.Errorf("native session boundary was not completed: fired=%t completed=%t error=%v observation=%v", boundary.fired, boundary.completed, boundary.failure, observation)
	}
	if status.Ready || status.LastSyncedSnapshot != nil || status.CurrentSnapshot != nil || status.SnapshotsSynced != 0 {
		return false, fmt.Errorf("native mid-read restart published mixed replay evidence (budget spent: %t): %+v error=%v", boundary.budgetSpent, status, observation)
	}
	return boundary.budgetSpent, nil
}

// cephFSMixedReplayRejected reports whether err is a confirmation guard that
// rejects replay across sessions, not a deadline or another failure.
func cephFSMixedReplayRejected(err error) bool {
	if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	for _, rejection := range cephFSMixedReplayRejections {
		if strings.Contains(err.Error(), rejection) {
			return true
		}
	}
	return false
}
