package mirror

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

// checkpointSource answers the source snapshot read of a client container and
// delegates every other command to the draft control.
type checkpointSource struct {
	*cephFSObserverDraftControl
	reads  [][]string
	answer func(read int) (string, error)
}

func (c *checkpointSource) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	if args[0] != "python3" {
		return c.cephFSObserverDraftControl.Exec(ctx, args, opts...)
	}
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	c.reads = append(c.reads, slices.Clone(args[3:]))
	data, err := c.answer(len(c.reads))
	if err != nil {
		return 0, nil, err
	}
	return 0, cephFSObserverDraftStream(data), nil
}

func sourceAnswer(id uint64) string {
	return fmt.Sprintf(`{"filesystem_id": 1, "snapshot_id": %d}`, id)
}

// newCheckpointFixture is the draft mirror whose daemons report snapshot 120
// "checkpoint" of /owned as last synced, with a source that has it too.
func newCheckpointFixture() (*Container, *checkpointSource, *cephFSObserverDraftDaemon, *cephFSObserverDraftDaemon) {
	mirror, control, _, a, b := newCephFSObserverDraft()
	source := &checkpointSource{cephFSObserverDraftControl: control, answer: func(int) (string, error) { return sourceAnswer(120), nil }}
	mirror.pair.source = &ceph.Container{Container: source}
	return mirror, source, a, b
}

func capture(t *testing.T, mirror *Container) *SourceCheckpoint {
	t.Helper()
	checkpoint, err := mirror.CaptureSourceSnapshot(t.Context(), "/x/../owned", "checkpoint")
	if err != nil || checkpoint.Snapshot() != (Snapshot{ID: 120, Name: "checkpoint"}) {
		t.Fatalf("captured %+v %v", checkpoint.Snapshot(), err)
	}
	return checkpoint
}

func TestCaptureSourceSnapshotNeedsNoReceiver(t *testing.T) {
	mirror, source, a, b := newCheckpointFixture()
	a.running, b.running = false, false
	capture(t, mirror)
	if want := [][]string{{"source", "/owned", "checkpoint"}}; !slices.EqualFunc(source.reads, want, slices.Equal[[]string]) {
		t.Fatalf("source reads %q", source.reads)
	}
	if len(a.calls)+len(b.calls) != 0 || len(source.mutations) != 0 {
		t.Fatal("the capture asked a receiver or changed native state")
	}
}

func TestCaptureSourceSnapshotRefusals(t *testing.T) {
	private := errors.New("private native output")
	for name, test := range map[string]struct {
		directory, snapshot, answer string
		answerErr                   error
		change                      func(*Container, *checkpointSource)
		want                        error
		guard                       bool
	}{
		"absent":          {answer: `{"filesystem_id": 1, "snapshot_id": null}`, want: fs.ErrNotExist},
		"no binding":      {answer: `{"unsupported": true}`, want: ceph.ErrImageCapability},
		"query":           {answerErr: private, want: private},
		"filesystem":      {answer: `{"filesystem_id": 4, "snapshot_id": 120}`, guard: true},
		"no filesystem":   {answer: `{"snapshot_id": 120}`, guard: true},
		"no ID":           {answer: `{"filesystem_id": 1}`, guard: true},
		"zero ID":         {answer: sourceAnswer(0), guard: true},
		"ID out of range": {answer: sourceAnswer(cephFSObservationMaxSnapshotID + 1), guard: true},
		"text ID":         {answer: `{"filesystem_id": 1, "snapshot_id": "120"}`, guard: true},
		"cut report":      {answer: `{"filesystem_id": 1, "snap`, guard: true},
		"unowned":         {directory: "/foreign", answer: sourceAnswer(120), want: ceph.ErrInvalidRequest},
		"relative":        {directory: "owned", answer: sourceAnswer(120), want: ceph.ErrInvalidRequest},
		"snapshot path":   {snapshot: "a/b", answer: sourceAnswer(120), want: ceph.ErrInvalidRequest},
		"replaced peer": {answer: sourceAnswer(120), guard: true, change: func(_ *Container, source *checkpointSource) {
			source.peer = strings.Replace(source.peer, cephFSObserverDraftPeer, "12117353-8cd1-44db-976b-eb20609aa160", 1)
		}},
		"replaced source":     {answer: sourceAnswer(120), guard: true, change: func(_ *Container, source *checkpointSource) { source.filesystemID++ }},
		"peer import pending": {answer: sourceAnswer(120), guard: true, change: func(mirror *Container, _ *checkpointSource) { mirror.peer.id = "" }},
	} {
		t.Run(name, func(t *testing.T) {
			mirror, source, _, _ := newCheckpointFixture()
			source.answer = func(int) (string, error) { return test.answer, test.answerErr }
			if test.change != nil {
				test.change(mirror, source)
			}
			directory, snapshot := test.directory, test.snapshot
			if directory == "" {
				directory = "/owned"
			}
			if snapshot == "" {
				snapshot = "checkpoint"
			}
			checkpoint, err := mirror.CaptureSourceSnapshot(t.Context(), directory, snapshot)
			if checkpoint != nil || err == nil || test.want != nil && !errors.Is(err, test.want) || test.guard && !IsObservationGuard(err) {
				t.Fatalf("captured %+v, error %v", checkpoint, err)
			}
			if strings.Contains(err.Error(), private.Error()) {
				t.Fatalf("the error leaked native output: %v", err)
			}
		})
	}
	if _, err := (*Container)(nil).CaptureSourceSnapshot(t.Context(), "/owned", "checkpoint"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil mirror: %v", err)
	}
	for _, checkpoint := range []*SourceCheckpoint{nil, {}} {
		if _, err := checkpoint.WaitSynced(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || checkpoint.Snapshot() != (Snapshot{}) {
			t.Fatalf("a checkpoint without a capture was accepted: %v", err)
		}
	}
}

func TestSourceCheckpointWaitsForItsOwnSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mirror, source, a, b := newCheckpointFixture()
		checkpoint := capture(t, mirror)
		synced := a.replay
		b.running = false // a member that serves another directory
		polls := 0
		source.hook = func(_ *cephFSObserverDraftControl, args []string) {
			if !slices.Contains(args, "dirmap") {
				return
			}
			polls++
			// The destination's ID, a newer snapshot, the unfinished one and
			// the same report for another directory never match.
			a.running, a.replay = true, synced
			switch polls {
			case 1:
				a.running = false
			case 2:
				a.replay = strings.Replace(synced, `"id":120`, `"id":7`, 1)
			case 3:
				a.replay = strings.Replace(synced, `{"id":120,"name":"checkpoint"}`, `{"id":121,"name":"later"}`, 1)
			case 4:
				a.replay = `{"/owned":{"state":"syncing","current_syncing_snap":{"id":120,"name":"checkpoint"},"snaps_synced":1,"snaps_deleted":0,"snaps_renamed":0}}`
			case 5:
				a.replay = `{"/owned":{"state":"idle","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0},"/other":{"state":"idle","last_synced_snap":{"id":120,"name":"checkpoint"},"snaps_synced":1,"snaps_deleted":0,"snaps_renamed":0}}`
			}
		}
		got, err := checkpoint.WaitSynced(t.Context())
		if err != nil || !got.Directory.Ready || *got.Directory.LastSyncedSnapshot != checkpoint.Snapshot() || got.Source != SourceNameCurrent || *got.SourceSnapshot != checkpoint.Snapshot() {
			t.Fatalf("wait ended with %+v %v", got, err)
		}
		if polls < 6 || got.Directory.DaemonProblems["b"] == "" {
			t.Fatalf("matched at poll %d with problems %q", polls, got.Directory.DaemonProblems)
		}
		if len(source.mutations) != 0 {
			t.Fatal("the wait changed native state")
		}
	})
}

// The daemon reports the captured ID in every case, so only the source read
// that follows the report can end the wait.
func TestSourceCheckpointReadsTheSourceAfterAMatchingReport(t *testing.T) {
	private := errors.New("private native output")
	for name, test := range map[string]struct {
		answer string
		err    error
		want   SourceNameState
		found  *Snapshot
	}{
		"recreated":   {answer: sourceAnswer(131), want: SourceNameReplaced, found: &Snapshot{ID: 131, Name: "checkpoint"}},
		"removed":     {answer: `{"filesystem_id": 1, "snapshot_id": null}`, want: SourceNameAbsent},
		"unavailable": {err: private, want: SourceNameUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mirror, source, _, _ := newCheckpointFixture()
				checkpoint := capture(t, mirror)
				source.answer = func(int) (string, error) { return test.answer, test.err }
				start := time.Now()
				got, err := checkpoint.WaitSynced(t.Context())
				if err == nil || got.Directory.Ready || got.Source != test.want {
					t.Fatalf("wait ended with %+v %v", got, err)
				}
				if (got.SourceSnapshot == nil) != (test.found == nil) || test.found != nil && *got.SourceSnapshot != *test.found {
					t.Fatalf("source snapshot %+v, want %+v", got.SourceSnapshot, test.found)
				}
				if last := got.Directory.LastSyncedSnapshot; last == nil || *last != checkpoint.Snapshot() {
					t.Fatalf("the last report was lost: %+v", got.Directory)
				}
				if test.err == nil {
					if !IsObservationGuard(err) || time.Since(start) != 0 {
						t.Fatalf("a changed name was retried for %v: %v", time.Since(start), err)
					}
					return
				}
				if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, private) || IsObservationGuard(err) || strings.Contains(err.Error(), private.Error()) || time.Since(start) != 4*time.Minute {
					t.Fatalf("an unavailable source ended the wait after %v: %v", time.Since(start), err)
				}
			})
		})
	}
	t.Run("recovers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mirror, source, _, _ := newCheckpointFixture()
			checkpoint := capture(t, mirror)
			source.answer = func(read int) (string, error) {
				if read < 4 {
					return "", private
				}
				return sourceAnswer(120), nil
			}
			if got, err := checkpoint.WaitSynced(t.Context()); err != nil || got.Source != SourceNameCurrent || len(source.reads) != 4 {
				t.Fatalf("wait ended with %+v %v after %d reads", got, err, len(source.reads))
			}
		})
	})
}

// A registration, peer or filesystem replaced between the capture and the wait
// is refused, even though the daemon reports the captured snapshot.
func TestSourceCheckpointKeepsTheScopeOfItsCapture(t *testing.T) {
	for name, change := range map[string]func(*Container, *checkpointSource){
		"registered again": func(mirror *Container, _ *checkpointSource) { mirror.directories.register("/owned") },
		"peer replaced":    func(mirror *Container, _ *checkpointSource) { mirror.ops.peerGeneration++ },
		"directory removed": func(mirror *Container, _ *checkpointSource) {
			delete(mirror.directories.owned, "/owned")
		},
		"filesystem recreated": func(_ *Container, source *checkpointSource) { source.filesystemID++ },
		"malformed source": func(_ *Container, source *checkpointSource) {
			source.answer = func(int) (string, error) { return `{}`, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mirror, source, _, _ := newCheckpointFixture()
				checkpoint := capture(t, mirror)
				change(mirror, source)
				start := time.Now()
				got, err := checkpoint.WaitSynced(t.Context())
				if !IsObservationGuard(err) || got.Directory.Ready || got.Source != SourceNameUnread || got.SourceSnapshot != nil || time.Since(start) != 0 {
					t.Fatalf("wait ended after %v with %+v %v", time.Since(start), got, err)
				}
			})
		})
	}
}

func TestSourceCheckpointWaitEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mirror, _, a, _ := newCheckpointFixture()
		checkpoint := capture(t, mirror)
		a.running = false
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(10*time.Second, cancel)
		got, err := checkpoint.WaitSynced(ctx)
		if !errors.Is(err, context.Canceled) || IsObservationGuard(err) || got.Directory.Ready || got.Directory.DaemonProblems["a"] == "" {
			t.Fatalf("canceled wait: %+v %v", got, err)
		}
		ctx, cancel = context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if _, err := checkpoint.WaitSynced(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired wait: %v", err)
		}
	})
}
