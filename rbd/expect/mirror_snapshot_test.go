package expect

import (
	"errors"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

func snapshotCheckpoint() mirror.SnapshotCheckpoint {
	return mirror.SnapshotCheckpoint{
		Pool: "volumes", Name: "volume", GlobalID: "global", SourceImageID: "1a2b", DestinationImageID: "3c4d",
		SourceMirrorUUID: "6c1b8f9e-0000-4000-8000-000000000001", SnapshotID: 7,
	}
}

func TestMirrorSnapshotReportsEachStateSeparately(t *testing.T) {
	yes, no := true, false
	checkpoint := snapshotCheckpoint()
	for name, test := range map[string]struct {
		want     MirrorSnapshot
		observed mirror.SnapshotCopy
		mismatch MirrorSnapshotMismatch
	}{
		"complete":          {want: MirrorSnapshot{Complete: true}, observed: mirror.SnapshotCopy{LocalID: 4, Complete: &yes}},
		"incomplete":        {observed: mirror.SnapshotCopy{LocalID: 4, Complete: &no}},
		"pinned, completed": {want: MirrorSnapshot{Complete: true, LocalID: 4}, observed: mirror.SnapshotCopy{LocalID: 4, Complete: &yes}},
		"found among unidentified snapshots": {
			want: MirrorSnapshot{Complete: true}, observed: mirror.SnapshotCopy{LocalID: 4, Complete: &yes, Unresolved: 1},
		},
		"still copying": {
			want: MirrorSnapshot{Complete: true, LocalID: 4}, observed: mirror.SnapshotCopy{LocalID: 4, Complete: &no},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchIncomplete, Want: "complete", Observed: "incomplete"},
		},
		"completed too early": {
			observed: mirror.SnapshotCopy{LocalID: 4, Complete: &yes},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchComplete, Want: "incomplete", Observed: "complete"},
		},
		"another copy": {
			want: MirrorSnapshot{Complete: true, LocalID: 4}, observed: mirror.SnapshotCopy{LocalID: 5, Complete: &yes},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchCopy, Want: "4", Observed: "5"},
		},
		"no copy": {
			want:     MirrorSnapshot{Complete: true, LocalID: 4},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchMissing, Want: "complete", Observed: "no copy"},
		},
		"no copy is not an incomplete copy": {
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchMissing, Want: "incomplete", Observed: "no copy"},
		},
		"no flag is not complete": {
			want: MirrorSnapshot{Complete: true}, observed: mirror.SnapshotCopy{LocalID: 4},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchEvidence, Want: "complete", Observed: "no completion flag"},
		},
		"no flag is not incomplete": {
			observed: mirror.SnapshotCopy{LocalID: 4},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchEvidence, Want: "incomplete", Observed: "no completion flag"},
		},
		"unidentified snapshots only": {
			want: MirrorSnapshot{Complete: true}, observed: mirror.SnapshotCopy{Unresolved: 2},
			mismatch: MirrorSnapshotMismatch{Reason: MirrorSnapshotMismatchEvidence, Want: "complete", Observed: "no copy and 2 unidentified mirror snapshots"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			test.want.Checkpoint, test.observed.Checkpoint = checkpoint, checkpoint
			got, err := test.want.Evaluate(test.observed)
			if err != nil {
				t.Fatal(err)
			}
			var want []MirrorSnapshotMismatch
			if test.mismatch.Reason != "" {
				test.mismatch.SnapshotID = 7
				want = append(want, test.mismatch)
			}
			if got.Matched != (want == nil) || !slices.Equal(got.Mismatches, want) {
				t.Fatalf("%+v", got)
			}
		})
	}
}

// A completed copy of another checkpoint or of a re-created image is never
// the selected one's.
func TestMirrorSnapshotRefusesAnotherCheckpoint(t *testing.T) {
	complete := true
	e := MirrorSnapshot{Checkpoint: snapshotCheckpoint(), Complete: true}
	for name, test := range map[string]struct {
		change         func(*mirror.SnapshotCheckpoint)
		want, observed string
	}{
		"newer sibling":   {func(c *mirror.SnapshotCheckpoint) { c.SnapshotID = 8 }, "snapshot=7", "snapshot=8"},
		"crossed peer":    {func(c *mirror.SnapshotCheckpoint) { c.SourceMirrorUUID = "other" }, "source-mirror-uuid=" + e.Checkpoint.SourceMirrorUUID, "source-mirror-uuid=other"},
		"replaced images": {func(c *mirror.SnapshotCheckpoint) { c.SourceImageID, c.DestinationImageID = "5e", "6f" }, "source-image=1a2b destination-image=3c4d", "source-image=5e destination-image=6f"},
		"other mapping":   {func(c *mirror.SnapshotCheckpoint) { c.DestinationNamespace = "blue" }, `destination-namespace=""`, "destination-namespace=blue"},
	} {
		t.Run(name, func(t *testing.T) {
			observed := mirror.SnapshotCopy{Checkpoint: snapshotCheckpoint(), LocalID: 4, Complete: &complete}
			test.change(&observed.Checkpoint)
			got, err := e.Evaluate(observed)
			want := []MirrorSnapshotMismatch{{Reason: MirrorSnapshotMismatchCheckpoint, SnapshotID: 7, Want: test.want, Observed: test.observed}}
			if err != nil || got.Matched || !slices.Equal(got.Mismatches, want) {
				t.Fatalf("%+v %v", got, err)
			}
		})
	}
}

func TestMirrorSnapshotSeparatesInvalidExpectationsFromMalformedObservations(t *testing.T) {
	complete := true
	for name, clear := range map[string]func(*mirror.SnapshotCheckpoint){
		"pool":              func(c *mirror.SnapshotCheckpoint) { c.Pool = "" },
		"name":              func(c *mirror.SnapshotCheckpoint) { c.Name = "" },
		"global ID":         func(c *mirror.SnapshotCheckpoint) { c.GlobalID = "" },
		"source image":      func(c *mirror.SnapshotCheckpoint) { c.SourceImageID = "" },
		"destination image": func(c *mirror.SnapshotCheckpoint) { c.DestinationImageID = "" },
		"mirror UUID":       func(c *mirror.SnapshotCheckpoint) { c.SourceMirrorUUID = "" },
		"snapshot":          func(c *mirror.SnapshotCheckpoint) { c.SnapshotID = 0 },
	} {
		partial := snapshotCheckpoint()
		clear(&partial)
		observed := mirror.SnapshotCopy{Checkpoint: snapshotCheckpoint(), LocalID: 4, Complete: &complete}
		if got, err := (MirrorSnapshot{Checkpoint: partial}).Evaluate(observed); !errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("expectation without %s: %+v %v", name, got, err)
		}
		observed.Checkpoint = partial
		if got, err := (MirrorSnapshot{Checkpoint: snapshotCheckpoint()}).Evaluate(observed); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("observation without %s: %+v %v", name, got, err)
		}
	}
	for name, observed := range map[string]mirror.SnapshotCopy{
		"completion without a copy": {Complete: &complete},
		"negative count":            {Unresolved: -1},
	} {
		observed.Checkpoint = snapshotCheckpoint()
		if got, err := (MirrorSnapshot{Checkpoint: snapshotCheckpoint()}).Evaluate(observed); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
}

func TestMirrorSnapshotEvaluationKeepsACopyOfTheFlag(t *testing.T) {
	complete := true
	got, err := MirrorSnapshot{Checkpoint: snapshotCheckpoint(), Complete: true}.Evaluate(mirror.SnapshotCopy{Checkpoint: snapshotCheckpoint(), LocalID: 4, Complete: &complete})
	complete = false
	if err != nil || !got.Matched || !*got.Observed.Complete {
		t.Fatalf("result follows caller mutation: %+v %v", got, err)
	}
}
