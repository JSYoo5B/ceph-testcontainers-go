package finalize

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

const ordinaryDaemonLine = "2026-10-23T01:01:00.123+0000 7f3a5c0a1640  1 osd.0 pg_epoch: 12 pg[1.0( v 11'5 (0'0,11'5] local-lis/les=9/10 n=1 ec=8/8) [0] r=0 lpr=9 crt=11'5 active+clean]"

// logReadOf reads texts as the lines of osd.0's standard error, one
// millisecond apart from the start of the window.
func logReadOf(redact func(string, bool) string, keep func(verificationLogLine), texts ...string) (events []verificationEvent, lines int, err error) {
	target := verificationTarget{Target: crashContainer("osd", "0", "osd0"), source: "osd.0", id: "osd0"}
	read := newVerificationLogRead(target, false, verifyStart, time.Time{}, redact, func(e verificationEvent) { events = append(events, e) }, keep)
	for i, text := range texts {
		read.line(evidence.LogLine{Stream: "stderr", Time: verifyStart.Add(time.Duration(i) * time.Millisecond), Text: text})
	}
	lines, err = read.finish(evidence.LogRead{}, nil, 1)
	return events, lines, err
}

// Without a receiver of lines, only an event is masked; the other lines of
// the window, an unclassified one included, are counted. With one, every
// line is masked.
func TestVerificationLogReadMasksOnlyWhatItKeeps(t *testing.T) {
	event := daemonLogLine("cluster", "ERR", "osd.0 failed")
	texts := []string{ordinaryDaemonLine, daemonLogLine("cluster", "INF", "osd.0 boot"), event, "bare [WRN] marker", ordinaryDaemonLine}
	var masked []string
	redact := func(text string, _ bool) string {
		masked = append(masked, text)
		return "masked " + text
	}
	for _, tc := range []struct {
		name string
		keep bool
		want []string
	}{
		{name: "events only", want: []string{event}},
		{name: "archived lines", keep: true, want: texts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			masked = nil
			var kept []string
			var keep func(verificationLogLine)
			if tc.keep {
				keep = func(line verificationLogLine) { kept = append(kept, strings.TrimPrefix(line.Text, "masked ")) }
			}
			events, lines, err := logReadOf(redact, keep, texts...)
			if !slices.Equal(masked, tc.want) {
				t.Errorf("masked %q, want %q", masked, tc.want)
			}
			if lines != len(texts) || len(events) != 1 || events[0].match != "masked "+event {
				t.Errorf("%d lines, events %+v", lines, events)
			}
			if err == nil || !strings.Contains(err.Error(), "1 log lines carry an [ERR], [SEC] or [WRN] marker") {
				t.Errorf("gaps %v", err)
			}
			if tc.keep && !slices.Equal(kept, texts) {
				t.Errorf("kept %q", kept)
			}
		})
	}
}

// An end without a beginning withholds an earlier event although the
// ordinary payload lines between them are not held.
func TestVerificationLogReadFollowsKeyBlocksOnUnkeptLines(t *testing.T) {
	plain := func(text string, _ bool) string { return text }
	events, lines, _ := logReadOf(plain, nil,
		daemonLogLine("cluster", "ERR", "payload on an event line"), "payload", "-----END PRIVATE KEY-----",
		"-----BEGIN PRIVATE KEY-----", daemonLogLine("cluster", "ERR", "payload inside"), "-----END PRIVATE KEY-----",
		daemonLogLine("cluster", "ERR", "after the key"))
	var got []string
	for _, e := range events {
		got = append(got, e.match)
	}
	want := []string{evidence.PrivateKeyMarker, evidence.PrivateKeyMarker, daemonLogLine("cluster", "ERR", "after the key")}
	if lines != 7 || !slices.Equal(got, want) {
		t.Fatalf("%d lines, events %q, want %q", lines, got, want)
	}
}

// A log file that cannot be written leaves its error in the manifest, next to
// the written report, and an incomplete archive.
func TestFinalizationRecordsAFailedLogLinesWrite(t *testing.T) {
	fx, vfx := verifyFinalization(t, Config{Archive: true})
	if _, err := fx.Verify(t.Context(), VerificationConfig{Name: "logs", ArchiveLogs: true}); err != nil {
		t.Fatal(err)
	}
	vfx.line("osd1", 2*time.Minute, daemonLogLine("cluster", "ERR", "osd.1 failed"))
	const logs = "verification-1-logs-logs.jsonl"
	write := fx.writeFile
	fx.writeFile = func(path string, data []byte) error {
		if filepath.Base(path) == "verification-1-logs.json" {
			// A directory in the way of the lines that follow the report.
			if err := os.Mkdir(filepath.Join(filepath.Dir(path), logs), 0o700); err != nil {
				return err
			}
		}
		return write(path, data)
	}
	fx.run()
	m := readManifest(t, fx.archives(t)[0])
	last := m.Files[len(m.Files)-1]
	if last.Name != logs || last.Error == "" || last.Bytes != 0 || m.Files[len(m.Files)-2].Error != "" || m.Archive.Complete {
		t.Fatalf("files %+v, archive %+v", m.Files, m.Archive)
	}
}

// failingWriter takes room bytes and then refuses the rest, as a full disk.
type failingWriter struct{ room int }

var errDiskFull = errors.New("no space left on device")

func (w *failingWriter) Write(data []byte) (int, error) {
	n := min(len(data), w.room)
	w.room -= n
	if n < len(data) {
		return n, errDiskFull
	}
	return n, nil
}

// A write that fails between two flushes, or only at the last one, is an
// error.
func TestEncodeLogLinesReportsALateWriteFailure(t *testing.T) {
	line := verificationLogLine{Source: "osd.0", Stream: "stderr", Text: strings.Repeat("y", 1000)}
	for _, count := range []int{1, 500} {
		lines := slices.Repeat([]verificationLogLine{line}, count)
		if _, err := encodeLogLines(&failingWriter{room: 100}, lines); !errors.Is(err, errDiskFull) {
			t.Errorf("%d lines: err = %v", count, err)
		}
	}
}

// BenchmarkVerificationLogRead interprets a window of ordinary lines without
// ArchiveLogs. Its allocations must not depend on the number of lines.
func BenchmarkVerificationLogRead(b *testing.B) {
	secrets := []string{"AQBverifysecret==", "AQBanothersecret=="}
	redact := evidence.LogLineRedactor(secrets, evidence.Redactor(secrets))
	for _, count := range []int{1_000, 10_000, 100_000} {
		texts := slices.Repeat([]string{ordinaryDaemonLine}, count)
		b.Run(fmt.Sprintf("lines=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, lines, err := logReadOf(redact, nil, texts...); lines != count || err != nil {
					b.Fatal(lines, err)
				}
			}
		})
	}
}
