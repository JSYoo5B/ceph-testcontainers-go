package mirror

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

const crossedMirrorUUID = "99999999-9999-4999-8999-999999999999"

func primarySnapshotRow(id, state, complete string) string {
	return `{"id":` + id + `,"name":".mirror.primary","namespace":{"type":"mirror","state":"` + state + `","mirror_peer_uuids":["peer"]` + complete + `}}`
}

func copiedSnapshotRow(id, state, uuid, primary, complete string) string {
	return `{"id":` + id + `,"name":".mirror.non_primary","namespace":{"type":"mirror","state":"` + state + `","mirror_peer_uuids":[]` + complete + `,"primary_mirror_uuid":"` + uuid + `","primary_snap_id":` + primary + `,"last_copied_object_number":3}}`
}

const (
	flagTrue  = `,"complete":true`
	flagFalse = `,"complete":false`
)

func serveSnapshots(f *rbdImageStatusFixture, calls *[][]string, rows ...string) {
	f.execOutput = func(args []string) (string, bool) {
		if len(args) < 3 || !slices.Equal(args[:3], []string{"rbd", "snap", "ls"}) {
			return "", false
		}
		if calls != nil {
			*calls = append(*calls, slices.Clone(args))
		}
		return "[" + strings.Join(rows, ",") + "]", true
	}
}

func retainedCheckpoint(t *testing.T, link *Container, source *rbdImageStatusFixture) SnapshotCheckpoint {
	t.Helper()
	serveSnapshots(source, nil, primarySnapshotRow("6", "primary", flagTrue), primarySnapshotRow("7", "primary", flagTrue))
	checkpoint, err := link.SnapshotCheckpoint(t.Context(), "volume", 7)
	if err != nil {
		t.Fatal(err)
	}
	return checkpoint
}

func TestSnapshotCheckpointAndCopyUseTheOriginalPair(t *testing.T) {
	for _, namespaces := range [][2]string{{"", ""}, {"ns-a", "ns-b"}} {
		link, source, destination, daemon := newRBDImageStatusFixture(t, ModeSnapshot, namespaces[0], namespaces[1])
		daemon.running = false // the stored copy needs no receiver
		checkpoint := retainedCheckpoint(t, link, source)
		want := SnapshotCheckpoint{Pool: "images", SourceNamespace: namespaces[0], DestinationNamespace: namespaces[1], Name: "volume",
			GlobalID: "global-image", SourceImageID: "source-local", DestinationImageID: "destination-local",
			SourceMirrorUUID: link.pair.policyIdentities.source.base.MirrorUUID, SnapshotID: 7}
		if checkpoint != want || checkpoint.SourceMirrorUUID == "" {
			t.Fatalf("checkpoint: %+v, want %+v", checkpoint, want)
		}
		var calls [][]string
		serveSnapshots(destination, &calls, copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "7", flagFalse))
		mutations := len(source.mutations) + len(destination.mutations)
		copied, err := link.SnapshotCopy(t.Context(), checkpoint)
		if err != nil || copied.Checkpoint != checkpoint || copied.LocalID != 4 || copied.Complete == nil || *copied.Complete || copied.Unresolved != 0 {
			t.Fatalf("copy: %+v %v", copied, err)
		}
		args := []string{"rbd", "snap", "ls", "--all", "--pool", "images", "--image-id", "destination-local", "--format", "json"}
		if namespaces[1] != "" {
			args = append(args, "--namespace", namespaces[1])
		}
		if len(calls) != 1 || !slices.Equal(calls[0], args) || len(source.mutations)+len(destination.mutations) != mutations {
			t.Fatalf("listing: %q", calls)
		}
	}
}

func TestSnapshotCopySelectsByOriginNotByOrder(t *testing.T) {
	link, source, destination, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	checkpoint := retainedCheckpoint(t, link, source)
	uuid := checkpoint.SourceMirrorUUID
	selected := copiedSnapshotRow("4", "non-primary", uuid, "7", flagFalse)
	for name, test := range map[string]struct {
		rows       []string
		local      uint64
		complete   string
		unresolved int
	}{
		"newer completed sibling": {rows: []string{selected, copiedSnapshotRow("9", "non-primary", uuid, "8", flagTrue)}, local: 4, complete: "false"},
		"reordered":               {rows: []string{copiedSnapshotRow("9", "non-primary", uuid, "8", flagTrue), selected}, local: 4, complete: "false"},
		"only the newer sibling":  {rows: []string{copiedSnapshotRow("9", "non-primary", uuid, "8", flagTrue)}},
		"crossed peer with the same number": {
			rows: []string{copiedSnapshotRow("5", "non-primary", crossedMirrorUUID, "7", flagTrue)},
		},
		"same local number":       {rows: []string{copiedSnapshotRow("7", "non-primary", uuid, "3", flagTrue)}},
		"completed":               {rows: []string{copiedSnapshotRow("4", "non-primary", uuid, "7", flagTrue)}, local: 4, complete: "true"},
		"another copy of it":      {rows: []string{copiedSnapshotRow("5", "non-primary", uuid, "7", flagTrue)}, local: 5, complete: "true"},
		"no completion flag":      {rows: []string{copiedSnapshotRow("4", "non-primary", uuid, "7", "")}, local: 4},
		"user and trash":          {rows: []string{`{"id":2,"namespace":{"type":"user"}}`, `{"id":3,"namespace":{"type":"trash"}}`}},
		"empty listing":           {},
		"type without details":    {rows: []string{`{"id":4,"namespace":{"type":"mirror"}}`}, unresolved: 1},
		"non-primary, no origin":  {rows: []string{`{"id":4,"namespace":{"type":"mirror","state":"non-primary","complete":true}}`}, unresolved: 1},
		"unknown state":           {rows: []string{primarySnapshotRow("4", "unknown", flagTrue)}, unresolved: 1},
		"demoted form of it":      {rows: []string{copiedSnapshotRow("4", "demoted", uuid, "7", flagTrue)}, unresolved: 1},
		"orphan of a promotion":   {rows: []string{copiedSnapshotRow("4", "non-primary", "", "18446744073709551614", flagTrue)}},
		"no origin UUID":          {rows: []string{`{"id":4,"namespace":{"type":"mirror","state":"non-primary","complete":true,"primary_snap_id":7}}`}, unresolved: 1},
		"no origin snapshot":      {rows: []string{`{"id":4,"namespace":{"type":"mirror","state":"non-primary","complete":true,"primary_mirror_uuid":"` + uuid + `"}}`}, unresolved: 1},
		"unnamed snapshot type":   {rows: []string{`{"id":4,"namespace":{"type":"unknown (9)"}}`}},
		"earlier roles":           {rows: []string{primarySnapshotRow("2", "primary", flagTrue), primarySnapshotRow("3", "demoted", flagTrue), copiedSnapshotRow("5", "demoted", uuid, "6", flagTrue)}},
		"copy and one unreadable": {rows: []string{selected, `{"id":5,"namespace":{"type":"mirror"}}`}, local: 4, complete: "false", unresolved: 1},
	} {
		t.Run(name, func(t *testing.T) {
			serveSnapshots(destination, nil, test.rows...)
			got, err := link.SnapshotCopy(t.Context(), checkpoint)
			complete := ""
			if got.Complete != nil {
				complete = strconv.FormatBool(*got.Complete)
			}
			if err != nil || got.LocalID != test.local || complete != test.complete || got.Unresolved != test.unresolved {
				t.Fatalf("%+v complete=%q %v", got, complete, err)
			}
		})
	}
}

func TestSnapshotCopyRefusesMalformedListingsAndFailedReads(t *testing.T) {
	link, source, destination, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	checkpoint := retainedCheckpoint(t, link, source)
	row := copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "7", flagTrue)
	for name, listing := range map[string]string{
		"two copies":          "[" + row + "," + strings.Replace(row, `"id":4`, `"id":5`, 1) + "]",
		"repeated local ID":   "[" + row + "," + copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "8", flagTrue) + "]",
		"truncated":           "[" + row,
		"empty output":        "",
		"no array":            row,
		"null flag":           "[" + strings.Replace(row, `"complete":true`, `"complete":null`, 1) + "]",
		"flag as text":        "[" + strings.Replace(row, `"complete":true`, `"complete":"true"`, 1) + "]",
		"repeated flag":       "[" + strings.Replace(row, `"complete":true`, `"complete":false,"complete":true`, 1) + "]",
		"no snapshot ID":      `[{"namespace":{"type":"mirror"}}]`,
		"no namespace":        `[{"id":4}]`,
		"namespace, no type":  `[{"id":4,"namespace":{}}]`,
		"empty type":          `[{"id":4,"namespace":{"type":""}}]`,
		"no UUID as origin":   "[" + copiedSnapshotRow("4", "non-primary", "not-a-uuid", "7", flagTrue) + "]",
		"nil UUID as origin":  "[" + copiedSnapshotRow("4", "non-primary", "00000000-0000-0000-0000-000000000000", "7", flagTrue) + "]",
		"origin snapshot 0":   "[" + copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "0", flagTrue) + "]",
		"UUID, no snapshot":   "[" + copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "18446744073709551614", flagTrue) + "]",
		"snapshot, no UUID":   "[" + copiedSnapshotRow("4", "non-primary", "", "7", flagTrue) + "]",
		"bad row beside it":   "[" + row + "," + copiedSnapshotRow("5", "non-primary", "not-a-uuid", "8", flagTrue) + "]",
		"null document":       "null",
		"trailing document":   "[" + row + "][]",
		"noncanonical fields": "[" + strings.Replace(row, `"complete"`, `"Complete"`, 1) + "]",
	} {
		destination.execOutput = func(args []string) (string, bool) { return listing, slices.Contains(args, "snap") }
		if got, err := link.SnapshotCopy(t.Context(), checkpoint); !IsObservationGuard(err) || got != (SnapshotCopy{}) {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
	destination.execOutput = nil
	failed := errors.New("list failed")
	destination.execError = func(args []string) error {
		if slices.Contains(args, "snap") {
			return failed
		}
		return nil
	}
	if got, err := link.SnapshotCopy(t.Context(), checkpoint); err == nil || IsObservationGuard(err) || got != (SnapshotCopy{}) {
		t.Errorf("failed listing: %+v %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := link.SnapshotCopy(ctx, checkpoint); !errors.Is(err, context.Canceled) || got != (SnapshotCopy{}) {
		t.Errorf("canceled: %+v %v", got, err)
	}
}

func TestSnapshotCopyRefusesAnotherImagePair(t *testing.T) {
	for name, change := range map[string]func(source, destination *rbdImageStatusFixture){
		"source replaced": func(s, _ *rbdImageStatusFixture) {
			s.imageInfo = rbdImageStatusInfo("new", "snapshot", "global-image", true)
		},
		"destination replaced": func(_, d *rbdImageStatusFixture) {
			d.imageInfo = rbdImageStatusInfo("new", "snapshot", "global-image", false)
		},
		"pair re-created": func(s, d *rbdImageStatusFixture) {
			s.imageInfo = rbdImageStatusInfo("new-a", "snapshot", "new", true)
			d.imageInfo = rbdImageStatusInfo("new-b", "snapshot", "new", false)
		},
		"destination replaced, not enrolled": func(_, d *rbdImageStatusFixture) { d.imageInfo = `{"name":"volume","id":"new"}` },
		"destination replaced, journal default": func(_, d *rbdImageStatusFixture) {
			d.imageInfo = `{"name":"volume","id":"new","mirroring":{"mode":"journal","state":"disabled"}}`
		},
		"destination disabled":          func(_, d *rbdImageStatusFixture) { d.imageInfo = `{"name":"volume","id":"destination-local"}` },
		"source replaced, not enrolled": func(s, _ *rbdImageStatusFixture) { s.imageInfo = `{"name":"volume","id":"new"}` },
		"source replaced, destination unreadable": func(s, d *rbdImageStatusFixture) {
			s.imageInfo = rbdImageStatusInfo("new", "snapshot", "global-image", true)
			d.execError = func(args []string) error {
				if slices.Contains(args, "info") && slices.Contains(args, "images/volume") {
					return errors.New("unreachable")
				}
				return nil
			}
		},
		"roles swapped": func(s, d *rbdImageStatusFixture) {
			s.imageInfo = rbdImageStatusInfo("source-local", "snapshot", "global-image", false)
			d.imageInfo = rbdImageStatusInfo("destination-local", "snapshot", "global-image", true)
		},
		"pool replaced": func(_, d *rbdImageStatusFixture) { d.poolID++ },
	} {
		t.Run(name, func(t *testing.T) {
			link, source, destination, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
			checkpoint := retainedCheckpoint(t, link, source)
			row := copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "7", flagTrue)
			serveSnapshots(destination, nil, row)
			if _, err := link.SnapshotCopy(t.Context(), checkpoint); err != nil {
				t.Fatal(err)
			}
			change(source, destination)
			if got, err := link.SnapshotCopy(t.Context(), checkpoint); !IsObservationGuard(err) || got != (SnapshotCopy{}) {
				t.Fatalf("before the listing: %+v %v", got, err)
			}
		})
		t.Run(name+" during the listing", func(t *testing.T) {
			link, source, destination, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
			checkpoint := retainedCheckpoint(t, link, source)
			destination.execOutput = func(args []string) (string, bool) {
				if !slices.Contains(args, "snap") {
					return "", false
				}
				change(source, destination)
				return "[" + copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "7", flagTrue) + "]", true
			}
			if got, err := link.SnapshotCopy(t.Context(), checkpoint); !IsObservationGuard(err) || got != (SnapshotCopy{}) {
				t.Fatalf("%+v %v", got, err)
			}
		})
	}
}

// Without a retained pair an unenrolled destination is only not ready yet, and
// with one an unreadable image proves nothing about a replacement.
func TestSnapshotObservationsKeepRetryableStates(t *testing.T) {
	link, source, destination, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	checkpoint := retainedCheckpoint(t, link, source)
	enrolled := destination.imageInfo
	destination.imageInfo = `{"name":"volume","id":"destination-local"}`
	if _, err := link.SnapshotCheckpoint(t.Context(), "volume", 7); !rbdImagePending(err) || IsObservationGuard(err) {
		t.Fatalf("first enrollment: %v", err)
	}
	destination.imageInfo = enrolled
	destination.execError = func(args []string) error {
		if slices.Contains(args, "images/volume") {
			return errors.New("unreachable")
		}
		return nil
	}
	if _, err := link.SnapshotCopy(t.Context(), checkpoint); err == nil || IsObservationGuard(err) {
		t.Fatalf("unreadable destination: %v", err)
	}
}

func TestSnapshotCopyAllowsAnEnrollmentTransition(t *testing.T) {
	link, source, destination, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	checkpoint := retainedCheckpoint(t, link, source)
	enabled := destination.imageInfo
	destination.imageInfo = strings.Replace(enabled, `"state":"enabled"`, `"state":"creating"`, 1)
	destination.execOutput = func(args []string) (string, bool) {
		if !slices.Contains(args, "snap") {
			return "", false
		}
		destination.imageInfo = enabled
		return "[" + copiedSnapshotRow("4", "non-primary", checkpoint.SourceMirrorUUID, "7", flagFalse) + "]", true
	}
	if got, err := link.SnapshotCopy(t.Context(), checkpoint); err != nil || got.LocalID != 4 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestSnapshotCheckpointConfirmsTheSourceSnapshot(t *testing.T) {
	link, source, _, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	for name, test := range map[string]struct {
		row   string
		guard bool
	}{
		"not listed":           {primarySnapshotRow("8", "primary", flagTrue), true},
		"user snapshot":        {`{"id":7,"namespace":{"type":"user"}}`, true},
		"demoted":              {primarySnapshotRow("7", "demoted", flagTrue), true},
		"non-primary":          {copiedSnapshotRow("7", "non-primary", crossedMirrorUUID, "3", flagTrue), true},
		"unfinished":           {primarySnapshotRow("7", "primary", flagFalse), false},
		"no flag":              {primarySnapshotRow("7", "primary", ""), false},
		"type without details": {`{"id":7,"namespace":{"type":"mirror"}}`, false},
	} {
		serveSnapshots(source, nil, test.row)
		if got, err := link.SnapshotCheckpoint(t.Context(), "volume", 7); err == nil || IsObservationGuard(err) != test.guard || got != (SnapshotCheckpoint{}) {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
}

func TestSnapshotObservationsRefuseInvalidRequestsBeforeImageReads(t *testing.T) {
	link, source, _, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	checkpoint := retainedCheckpoint(t, link, source)
	source.imageCalls = nil
	partial := checkpoint
	partial.DestinationImageID = ""
	unsafe := checkpoint
	unsafe.Name = "images/volume"
	for name, read := range map[string]func() error{
		"zero snapshot":      func() error { _, err := link.SnapshotCheckpoint(t.Context(), "volume", 0); return err },
		"unsafe name":        func() error { _, err := link.SnapshotCheckpoint(t.Context(), "volume@snap", 7); return err },
		"partial checkpoint": func() error { _, err := link.SnapshotCopy(t.Context(), partial); return err },
		"unsafe checkpoint":  func() error { _, err := link.SnapshotCopy(t.Context(), unsafe); return err },
		"nil link":           func() error { _, err := (*Container)(nil).SnapshotCopy(t.Context(), checkpoint); return err },
	} {
		if err := read(); !errors.Is(err, ceph.ErrInvalidRequest) || len(source.imageCalls) != 0 {
			t.Errorf("%s: %v after %d image reads", name, err, len(source.imageCalls))
		}
	}
	other := checkpoint
	other.SourceMirrorUUID = crossedMirrorUUID
	if _, err := link.SnapshotCopy(t.Context(), other); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("checkpoint of another link: %v", err)
	}
	journal, source, _, _ := newRBDImageStatusFixture(t, ModeJournal, "", "")
	if _, err := journal.SnapshotCheckpoint(t.Context(), "volume", 7); !errors.Is(err, ceph.ErrInvalidRequest) || len(source.imageCalls) != 0 {
		t.Errorf("journal link: %v", err)
	}
}
