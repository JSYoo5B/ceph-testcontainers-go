package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/testcontainers/testcontainers-go"
)

type monTraceContainer struct {
	testcontainers.Container
	open func(context.Context) (io.ReadCloser, error)
}

func (c monTraceContainer) Logs(ctx context.Context) (io.ReadCloser, error) { return c.open(ctx) }

func monTraceText(text string) monTraceContainer {
	return monTraceContainer{open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(text)), nil
	}}
}

func redactFakeMonTrace(_ context.Context, text []byte) (string, error) {
	return redactFakeMonText(text)
}

func TestMonReplacementTraceEvidence(t *testing.T) {
	const cause = "handle_auth_bad_method result=-13 available=cephx"
	for _, tc := range []struct {
		name, input                        string
		matched, clipped, dropped, invalid int
		aborted                            bool
		cause                              bool
	}{
		{name: "short", input: "monclient(hunting): " + cause + "\n", matched: 1, cause: true},
		{name: "auth tail beyond prefix", input: "monclient(hunting): " + strings.Repeat("x", 540) + cause + "\n", matched: 1, clipped: 1, cause: true},
		{name: "long unrelated line", input: strings.Repeat("x", 1<<20+1) + "\nmonclient: " + cause, matched: 1, cause: true},
		{name: "repaired invalid UTF8", input: "monclient: " + string([]byte{0xff, 0xc3}) + cause, matched: 1, invalid: 1, cause: true},
		{name: "unicode clipping", input: "monclient: " + strings.Repeat("界", 190) + cause, matched: 1, clipped: 1, cause: true},
		{name: "line rolling budget", input: strings.Repeat("monclient: normal observation\n", 302), matched: 302, dropped: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := monReplacementTrace{Daemon: "mds.synthetic"}
			err := readMonReplacementTrace(t.Context(), monTraceText(tc.input), time.Second, redactFakeMonTrace, &trace)
			if (err != nil) != tc.aborted || trace.StreamAborted != tc.aborted || trace.StreamComplete == tc.aborted || trace.Matched != tc.matched || trace.ClippedLines != tc.clipped || trace.DroppedLines != tc.dropped || trace.InvalidUTF8Lines != tc.invalid {
				t.Fatalf("trace=%+v err=%v", trace, err)
			}
			if trace.Truncated != (tc.aborted || tc.clipped > 0 || tc.dropped > 0 || tc.invalid > 0) {
				t.Fatalf("silent evidence loss: %+v", trace)
			}
			if len(trace.Lines) != min(tc.matched, monReplacementTraceLines) || len(trace.LineBytes) != len(trace.Lines) || trace.RetainedBytes > monReplacementTraceLines*monReplacementTraceLineSize {
				t.Fatalf("budgets: %+v", trace)
			}
			size := 0
			for i, line := range trace.Lines {
				size += len(line)
				if !utf8.ValidString(line) || len(line) > monReplacementTraceLineSize || trace.LineBytes[i].Captured != len(line) || trace.LineBytes[i].Redacted < len(line) {
					t.Fatalf("line %d %q metadata=%+v", i, line, trace.LineBytes[i])
				}
			}
			if size != trace.RetainedBytes || strings.Contains(strings.Join(trace.Lines, "\n"), cause) != tc.cause {
				t.Fatalf("captured bytes/cause: %+v", trace)
			}
			if tc.clipped > 0 && !strings.Contains(trace.Lines[0], "[...omitted...]") {
				t.Fatal("clipping marker absent")
			}
		})
	}
}

func TestMonReplacementTraceRedactsBeforeClipping(t *testing.T) {
	input := "monclient: password=synthetic-password " + strings.Repeat("x", 520) + " authorization=Bearer-synthetic\n" +
		"monclient: -----BEGIN PRIVATE KEY-----\nmonclient: synthetic-private-content\n-----END PRIVATE KEY-----\n" +
		"auth token=synthetic-token " + strings.Repeat("界", 180)
	var trace monReplacementTrace
	if err := readMonReplacementTrace(t.Context(), monTraceText(input), time.Second, redactFakeMonTrace, &trace); err != nil {
		t.Fatal(err)
	}
	out := strings.Join(trace.Lines, "\n")
	for _, secret := range []string{"synthetic-password", "Bearer-synthetic", "synthetic-private-content", "synthetic-token"} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret survived: %s", secret)
		}
	}
	if !strings.Contains(out, "[REDACTED") || trace.ClippedLines != 2 {
		t.Fatalf("redaction/clipping: %+v", trace)
	}
}

type monTraceBlockedReader struct {
	closed chan struct{}
	once   sync.Once
}

func (r *monTraceBlockedReader) Read([]byte) (int, error) { <-r.closed; return 0, io.EOF }
func (r *monTraceBlockedReader) Close() error             { r.once.Do(func() { close(r.closed) }); return nil }

func TestMonReplacementTraceBounds(t *testing.T) {
	t.Run("expired context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var trace monReplacementTrace
		err := readMonReplacementTrace(ctx, monTraceText("auth result=-13"), time.Second, redactFakeMonTrace, &trace)
		if err == nil || !trace.StreamAborted || trace.Matched != 0 {
			t.Fatalf("expired sample admitted: %+v %v", trace, err)
		}
	})
	t.Run("blocked reader closed on deadline", func(t *testing.T) {
		r := &monTraceBlockedReader{closed: make(chan struct{})}
		ctr := monTraceContainer{open: func(context.Context) (io.ReadCloser, error) { return r, nil }}
		var trace monReplacementTrace
		started := time.Now()
		err := readMonReplacementTrace(t.Context(), ctr, 25*time.Millisecond, redactFakeMonTrace, &trace)
		if err == nil || !trace.StreamAborted || time.Since(started) > time.Second {
			t.Fatalf("blocked stream: %+v %v", trace, err)
		}
		select {
		case <-r.closed:
		default:
			t.Fatal("owned stream left open")
		}
	})
	t.Run("total input budget", func(t *testing.T) {
		// The stream exceeds its finite byte budget before a later authentication result.
		const lineBytes = 64 << 10
		// Use large valid UTF-8 lines: this is a byte-boundary test, not
		// a benchmark of case-insensitive ASCII regexp scanning under -race.
		line := strings.Repeat("😀", (lineBytes-4)/4) + "xxx\n"
		input := strings.Repeat(line, monReplacementTraceInputBytes/lineBytes+1) + "auth result=-13\n"
		var trace monReplacementTrace
		// This is the byte-budget oracle, not the deadline oracle above.
		// Leave room for race-instrumented scanning of the full 8 MiB on a
		// loaded host.
		err := readMonReplacementTrace(t.Context(), monTraceText(input), time.Minute, redactFakeMonTrace, &trace)
		if err == nil || !trace.StreamAborted || trace.Matched != 0 || !strings.Contains(fmt.Sprint(err), "input exceeds") {
			t.Fatalf("input budget: %+v %v", trace, err)
		}
	})
}

// The mon_status record and the trace mask the same secrets: a value with
// brackets, a key of the cluster without a name and a private key over
// several lines. The record around them stays.
func TestMonReplacementRecordsUseTheClusterRedaction(t *testing.T) {
	for _, tc := range []struct{ name, text, secret, want string }{
		{"value with brackets", "auth password=a[b]c tail", "b]c", "auth password=[REDACTED] tail"},
		{"cluster key without a name", "auth sent " + fakeMonKey + " tail", fakeMonKey, "auth sent [REDACTED] tail"},
		{"private key over lines", "auth -----BEGIN PRIVATE KEY-----\nauth hidden-part\n-----END PRIVATE KEY----- tail", "hidden-part", "auth [REDACTED PRIVATE KEY] tail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeMonCluster()
			f.logs["osd.0"] = []string{tc.text}
			f.statusEdits["a"] = func(v map[string]any) { v["note"] = tc.text }
			r := newMonReplacementRecorder("fixture", f, fakeMonReplacementBounds)
			status := r.snapshot(t.Context(), false).Monitors[0]
			if status.Payload == nil || strings.Contains(status.Payload.Data, tc.secret) || !strings.Contains(status.Payload.Data, tc.want) || status.State != "leader" {
				t.Fatalf("mon_status %+v payload %+v", status, status.Payload)
			}
			for _, trace := range r.traces(t.Context()) {
				if trace.Daemon == "osd.0" && (trace.Error != "" || len(trace.Lines) != 1 || trace.Lines[0] != tc.want) {
					t.Fatalf("trace %+v", trace)
				}
			}
		})
	}
}

// Text that cannot be redacted is left out of the mon_status record and the
// trace, and both say so. The parsed summary of the response stays.
func TestMonReplacementLeavesOutTextWithoutRedaction(t *testing.T) {
	const secret = "synthetic-secret"
	for _, tc := range []struct {
		name, text, reason string
		redact             func(context.Context) ([]byte, error)
	}{
		{name: "failure", text: "auth " + secret, reason: "inventory unavailable",
			redact: func(context.Context) ([]byte, error) { return nil, errors.New("inventory unavailable") }},
		{name: "timeout", text: "auth " + secret, reason: context.DeadlineExceeded.Error(),
			redact: func(ctx context.Context) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() }},
		{name: "late answer", text: "auth " + secret, reason: context.DeadlineExceeded.Error(),
			redact: func(ctx context.Context) ([]byte, error) { <-ctx.Done(); return []byte("auth " + secret), nil }},
		{name: "open private key", text: "auth -----BEGIN PRIVATE KEY-----\nauth " + secret, reason: "incomplete private key block"},
		{name: "private key without its start", text: "auth " + secret + "\n-----END PRIVATE KEY-----", reason: "incomplete private key block"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeMonCluster()
			f.redact = tc.redact
			f.logs["osd.0"] = []string{tc.text}
			f.statusEdits["a"] = func(v map[string]any) { v["note"] = tc.text }
			r := newMonReplacementRecorder("fixture", f, fakeMonReplacementBounds)
			snapshot := r.snapshot(t.Context(), false)
			status := snapshot.Monitors[0]
			if status.State != "leader" || status.Payload.Data != "" || status.Payload.Bytes == 0 || !strings.Contains(strings.Join(status.Payload.Incomplete, ";"), tc.reason) ||
				!strings.Contains(strings.Join(snapshot.Incomplete, ";"), "mon.a mon_status response: left out, not redacted") {
				t.Fatalf("mon_status %+v payload %+v incomplete %q", status, status.Payload, snapshot.Incomplete)
			}
			traces := r.traces(t.Context())
			for _, trace := range traces {
				if trace.Daemon == "osd.0" && (len(trace.Lines) != 0 || trace.Matched != 0 || !trace.Truncated || !strings.Contains(trace.Error, tc.reason)) {
					t.Fatalf("trace %+v", trace)
				}
			}
			if record := fmt.Sprintf("%+v %+v %+v", status, status.Payload, traces); strings.Contains(record, secret) {
				t.Fatalf("the record holds the text: %s", record)
			}
		})
	}
}

// The published bundle masks what daemons answered in every field, not only in
// the mon_status payload: the summary, sessions, settings and errors. Without
// a redaction it keeps numbers and the recorder's own fields.
func TestMonReplacementBundleRedactsEveryString(t *testing.T) {
	for _, tc := range []struct {
		name   string
		redact func(context.Context) ([]byte, error)
	}{
		{name: "redacted"},
		{name: "failure", redact: func(context.Context) ([]byte, error) { return nil, errors.New("inventory unavailable") }},
		{name: "timeout", redact: func(ctx context.Context) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeMonCluster()
			f.redact = tc.redact
			f.statusEdits["a"] = func(v map[string]any) { v["outside_quorum"] = []string{fakeMonKey} }
			f.statusEdits["b"] = func(v map[string]any) { v["name"] = fakeMonKey }
			f.statusEdits["c"] = func(v map[string]any) { v["state"] = fakeMonKey }
			f.session["mgr."+fakeMonKey] = "a"
			f.debug["osd.0"] = fakeMonKey
			r := newMonReplacementRecorder("fixture", f, fakeMonReplacementBounds)
			r.Baseline = r.snapshot(t.Context(), true)
			r.Debug = []monReplacementDebug{{Daemon: "osd.0", Error: "set: " + fakeMonKey}}
			failed := monReplacementPhase{Seq: 1, Name: "add d", Error: "exit 1: " + fakeMonKey}
			raw := string(r.publish(t.Context(), &monReplacementBundle{Token: r.Token, Cluster: r.Cluster, Failed: failed, Baseline: r.Baseline, Debug: r.Debug}))
			for name, text := range map[string]string{"bundle": raw, "receipt": r.Receipt()} {
				if strings.Contains(text, fakeMonKey) {
					t.Fatalf("the %s holds the key: %s", name, text)
				}
			}
			var bundle monReplacementBundle
			if err := json.Unmarshal([]byte(raw), &bundle); err != nil {
				t.Fatalf("%v: %s", err, raw)
			}
			a := bundle.Baseline.Monitors[0]
			if bundle.Token != r.Token || bundle.Failed.Seq != 1 || bundle.Debug[0].Daemon != "osd.0" || a.Identity.Requested != "a" || a.MonMapEpoch != 3 || len(a.OutsideQuorum) != 1 || !bundle.Baseline.At.Equal(r.Baseline.At) {
				t.Fatalf("the bundle lost its own fields: %s", raw)
			}
			wantState, wantOutside := "leader", "[REDACTED]"
			if tc.redact != nil {
				wantState, wantOutside = monReplacementLeftOut, monReplacementLeftOut
			}
			if a.State != wantState || a.OutsideQuorum[0] != wantOutside {
				t.Fatalf("summary %+v", a)
			}
		})
	}
}
