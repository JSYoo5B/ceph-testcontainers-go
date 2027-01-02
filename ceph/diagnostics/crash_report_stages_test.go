package diagnostics

import (
	"fmt"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	dockercontainer "github.com/moby/moby/api/types/container"
)

// These tests run the crash collector over the crash directories that the
// stages of one crash report leave behind.
//
// Ceph Tentacle 20.2.4 writes a report in this order: the fatal-signal
// handler creates the crash directory, creates and then writes the meta file,
// and only then creates the done file, even when the meta file could not be
// opened. ceph-crash waits for the done file before it moves the directory to
// posted/. So a meta file without done is a dump in progress or an interrupted
// one, and a done file alone is not a crash.
//
// The archives are synthetic. Nothing here shows a native crash or the timing
// of a real signal handler.

const stageCrashID = "2026-10-12_a"

// stagesArchive builds the crash directory archive of the named parts.
func stagesArchive(t *testing.T, parts ...string) []byte {
	t.Helper()
	meta := func(id string) string {
		return fmt.Sprintf(`{"crash_id":%q,"entity_name":"mgr.a","process_name":"ceph-mgr","timestamp":"2026-10-12T10:06:08.307241Z"}`, id)
	}
	const partial = `{"crash_id": "2026-10`
	known := map[string]crashEntry{
		"meta":                {name: "crash/" + stageCrashID + "/meta", body: meta(stageCrashID)},
		"partial meta":        {name: "crash/" + stageCrashID + "/meta", body: partial},
		"empty meta":          {name: "crash/" + stageCrashID + "/meta"},
		"done":                {name: "crash/" + stageCrashID + "/done"},
		"posted meta":         {name: "crash/posted/" + stageCrashID + "/meta", body: meta(stageCrashID)},
		"partial posted meta": {name: "crash/posted/" + stageCrashID + "/meta", body: partial},
		"posted done":         {name: "crash/posted/" + stageCrashID + "/done"},
		"other meta":          {name: "crash/2026-10-12_b/meta", body: meta("2026-10-12_b")},
	}
	var entries []crashEntry
	for _, part := range parts {
		entry, ok := known[part]
		if !ok {
			t.Fatalf("unknown part %q", part)
		}
		entries = append(entries, entry)
	}
	return crashArchive(t, entries...)
}

// crashSighting is what one record says about a crash. A crash can have
// several: in the crash directory and under posted/, or in two containers.
type crashSighting struct {
	Identity, Path string
	Posted, Done   bool
}

func crashSightings(container evidence.CrashContainer) []crashSighting {
	var sightings []crashSighting
	for _, record := range container.Records {
		sightings = append(sightings, crashSighting{record.Identity, record.Path, record.Posted, record.Done})
	}
	return sightings
}

func TestCrashMetadataReportStages(t *testing.T) {
	sighting := func(done bool) crashSighting {
		return crashSighting{Identity: stageCrashID, Path: stageCrashID + "/meta", Done: done}
	}
	posted := func(done bool) crashSighting {
		return crashSighting{Identity: stageCrashID, Path: "posted/" + stageCrashID + "/meta", Posted: true, Done: done}
	}
	other := crashSighting{Identity: "2026-10-12_b", Path: "2026-10-12_b/meta"}
	exited, running := dockercontainer.State{Status: "exited", ExitCode: 139}, dockercontainer.State{Status: "running"}
	// One meta entry is a 512-byte header and one padded 512-byte block. The
	// done entry is a header alone.
	const afterMeta, afterDone = 1024, 1536
	for _, tc := range []struct {
		name  string
		parts []string
		// cut ends the archive after that many bytes.
		cut       int
		state     dockercontainer.State
		outcome   evidence.CrashOutcome
		sightings []crashSighting
		// omitted lists the metadata files that were not accepted.
		omitted []string
	}{
		{name: "no report", state: exited, outcome: evidence.CrashDirectoryEmpty},
		{name: "done alone is not a crash", parts: []string{"done"}, state: exited, outcome: evidence.CrashDirectoryEmpty},
		{name: "interrupted dump", parts: []string{"meta"}, state: exited, outcome: evidence.CrashRecordsFound, sightings: []crashSighting{sighting(false)}},
		{name: "writer may still run", parts: []string{"meta"}, state: running, outcome: evidence.CrashRecordsFound, sightings: []crashSighting{sighting(false)}},
		{name: "completed", parts: []string{"meta", "done"}, state: exited, outcome: evidence.CrashRecordsFound, sightings: []crashSighting{sighting(true)}},
		{name: "posted", parts: []string{"posted meta", "posted done"}, state: exited, outcome: evidence.CrashRecordsFound, sightings: []crashSighting{posted(true)}},
		{name: "posted without done", parts: []string{"posted meta"}, state: exited, outcome: evidence.CrashRecordsFound, sightings: []crashSighting{posted(false)}},
		{name: "done only under posted", parts: []string{"meta", "posted meta", "posted done"}, state: exited, outcome: evidence.CrashRecordsFound,
			sightings: []crashSighting{sighting(false), posted(true)}},
		{name: "done only in the crash directory", parts: []string{"meta", "done", "posted meta"}, state: exited, outcome: evidence.CrashRecordsFound,
			sightings: []crashSighting{sighting(true), posted(false)}},
		{name: "another crash stays apart", parts: []string{"meta", "done", "other meta"}, state: exited, outcome: evidence.CrashRecordsFound,
			sightings: []crashSighting{sighting(true), other}},
		{name: "partial meta", parts: []string{"partial meta"}, state: exited, outcome: evidence.CrashEntriesRejected, omitted: []string{stageCrashID + "/meta"}},
		{name: "empty meta", parts: []string{"empty meta"}, state: exited, outcome: evidence.CrashEntriesRejected, omitted: []string{stageCrashID + "/meta"}},
		{name: "partial meta beside another crash", parts: []string{"partial meta", "other meta"}, state: exited, outcome: evidence.CrashRecordsFound,
			sightings: []crashSighting{other}, omitted: []string{stageCrashID + "/meta"}},
		{name: "partial posted meta beside the same crash", parts: []string{"meta", "done", "partial posted meta"}, state: exited, outcome: evidence.CrashRecordsFound,
			sightings: []crashSighting{sighting(true)}, omitted: []string{"posted/" + stageCrashID + "/meta"}},
		{name: "archive cut before done", parts: []string{"meta", "done"}, cut: afterMeta, state: exited, outcome: evidence.CrashArchiveIncomplete,
			sightings: []crashSighting{sighting(false)}},
		{name: "archive cut after done", parts: []string{"meta", "done"}, cut: afterDone, state: exited, outcome: evidence.CrashArchiveIncomplete,
			sightings: []crashSighting{sighting(true)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			archive := stagesArchive(t, tc.parts...)
			if tc.cut > 0 {
				archive = archive[:tc.cut]
			}
			docker := &fakeCrashDocker{containers: map[string]*fakeCrashContainer{"mgr-a": {archive: archive, state: tc.state}}}
			report, err := collectRawCrashes(t, t.Context(), CrashMetadataConfig{}, docker, crashSnapshot(crashContainer("mgr", "a", "mgr-a")))
			incomplete := tc.outcome == evidence.CrashArchiveIncomplete
			if (err != nil) != incomplete || report.Complete != (!incomplete && len(tc.omitted) == 0) {
				t.Fatalf("complete %v, error %v", report.Complete, err)
			}
			result := report.Containers[0]
			if result.Outcome != tc.outcome || result.State != string(tc.state.Status) {
				t.Fatalf("outcome %s of a container that is %s, want %s and %s", result.Outcome, result.State, tc.outcome, tc.state.Status)
			}
			if got := crashSightings(result); !slices.Equal(got, tc.sightings) {
				t.Fatalf("sightings %+v, want %+v", got, tc.sightings)
			}
			var omitted []string
			for _, omission := range result.Omitted {
				omitted = append(omitted, omission.Path)
			}
			if !slices.Equal(omitted, tc.omitted) {
				t.Fatalf("omitted %v, want %v", omitted, tc.omitted)
			}
		})
	}
}

// The same crash in the crash directories of two container generations is
// reported once for each, with that generation's own done marker.
func TestCrashMetadataKeepsGenerationsApart(t *testing.T) {
	docker := &fakeCrashDocker{containers: map[string]*fakeCrashContainer{
		"mgr-a-old": {archive: stagesArchive(t, "meta", "done")},
		"mgr-a-new": {archive: stagesArchive(t, "meta")},
	}}
	report, err := collectRawCrashes(t, t.Context(), CrashMetadataConfig{}, docker, crashSnapshot(crashContainer("mgr", "a", "mgr-a-old"), crashContainer("mgr", "a", "mgr-a-new")))
	if err != nil || !report.Complete || len(report.Containers) != 2 {
		t.Fatalf("report %+v, error %v", report, err)
	}
	for i, want := range []struct {
		container string
		done      bool
	}{{"mgr-a-old", true}, {"mgr-a-new", false}} {
		got := report.Containers[i]
		if got.ContainerID != want.container || !slices.Equal(crashSightings(got), []crashSighting{{Identity: stageCrashID, Path: stageCrashID + "/meta", Done: want.done}}) {
			t.Errorf("container %d: %+v, want %s with done %v", i, got, want.container, want.done)
		}
	}
}

// A container that could not be read makes the report incomplete and names
// its outcome. It does not hide the crash that another container holds.
func TestCrashMetadataReadGapKeepsOtherRecords(t *testing.T) {
	archive := stagesArchive(t, "meta", "done")
	for name, tc := range map[string]struct {
		mon      *fakeCrashContainer
		outcome  evidence.CrashOutcome
		complete bool
	}{
		"absent directory":      {&fakeCrashContainer{noCrashDir: true}, evidence.CrashDirectoryAbsent, true},
		"removed":               {&fakeCrashContainer{removed: true}, evidence.CrashContainerUnavailable, false},
		"removed after inspect": {&fakeCrashContainer{removedAfterInspect: true, archive: archive}, evidence.CrashContainerUnavailable, false},
		"cut archive":           {&fakeCrashContainer{archive: archive[:40]}, evidence.CrashArchiveIncomplete, false},
	} {
		t.Run(name, func(t *testing.T) {
			docker := &fakeCrashDocker{containers: map[string]*fakeCrashContainer{"mgr-a": {archive: archive}, "mon-a": tc.mon}}
			report, _ := collectRawCrashes(t, t.Context(), CrashMetadataConfig{}, docker, crashSnapshot(crashContainer("mon", "a", "mon-a"), crashContainer("mgr", "a", "mgr-a")))
			if report.Complete != tc.complete || len(report.Containers) != 2 {
				t.Fatalf("report %+v", report)
			}
			if mon := report.Containers[0]; mon.Outcome != tc.outcome || len(mon.Records) != 0 {
				t.Errorf("unread container %+v, want %s", mon, tc.outcome)
			}
			if got := crashSightings(report.Containers[1]); !slices.Equal(got, []crashSighting{{Identity: stageCrashID, Path: stageCrashID + "/meta", Done: true}}) {
				t.Errorf("sightings of the read container %+v", got)
			}
		})
	}
}
