package integration_test

import (
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
)

const envelopeFixtureToken = "envelopequote0123abcd"

func envelopeFixtureReport() *finalize.VerificationReport {
	return &finalize.VerificationReport{
		Sources: []finalize.VerificationSource{
			{Source: "mgr.a", ContainerID: "c2", ImageID: "sha256:image", StartedAt: "2026-10-26T01:00:00Z", LogDriver: "json-file", LogBytes: 10},
			{Source: envelopeSource, ContainerID: "c1", ImageID: "sha256:image", StartedAt: "2026-10-26T01:00:00Z", LogDriver: "json-file", LogBytes: 4096},
		},
		Logs: finalize.VerificationCheck{
			Outcome: finalize.VerificationUnexpected,
			Findings: []finalize.VerificationFinding{
				{Source: envelopeSource, Event: string(finalize.LogClusterWarning), Text: "Health check failed: noout flag(s) set (OSDMAP_FLAGS)", Expectation: envelopeProbeName},
			},
			Expectations: []finalize.ExpectationResult{
				{Name: envelopeProbeName, Required: true, MinCount: 1, Matched: 2, Satisfied: true},
				{Name: envelopeQuotedName, Required: true, MinCount: 1},
			},
		},
	}
}

func envelopeFixtureRaw() (probe, quoted envelopeRaw) {
	return envelopeRaw{Priorities: map[string]int{"WRN": 2}}, envelopeRaw{Priorities: map[string]int{"INF": 2}}
}

func TestEnvelopeEvidenceAcceptsTheDiscriminatingObservation(t *testing.T) {
	probe, quoted := envelopeFixtureRaw()
	if err := judgeEnvelopeEvidence(envelopeFixtureReport(), envelopeFixtureToken, probe, quoted); err != nil {
		t.Fatal(err)
	}
}

// Each control withholds or breaks one piece of the evidence; none may pass.
func TestEnvelopeEvidenceRefusesMissingOrBrokenEvidence(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*finalize.VerificationReport, *envelopeRaw, *envelopeRaw)
		want   string
	}{
		{"missing MON source", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources = r.Sources[:1] }, "no mon.a source"},
		{"no sources at all", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources = nil }, "no mon.a source"},
		{"unidentified generation", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources[1].ContainerID = "" }, "not identified"},
		{"missing image", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources[1].ImageID = "" }, "not identified"},
		{"rotating driver", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources[1].LogDriver = "local" }, "non-rotating"},
		{"empty driver", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources[1].LogDriver = "" }, "non-rotating"},
		{"empty log stream", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Sources[1].LogBytes = 0 }, "stream is empty"},
		{"log gap", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Gaps = []finalize.VerificationGap{{Source: "osd.0", Reason: "driver not covered"}}
		}, "log gaps"},
		{"omitted findings", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Logs.OmittedFindings = 1 }, "omitted"},
		{"no expectations", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Logs.Expectations = nil }, "no expectation warning-probe"},
		{"probe expectation absent", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Expectations = r.Logs.Expectations[1:]
		}, "no expectation warning-probe"},
		{"quoted expectation absent", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Expectations = r.Logs.Expectations[:1]
		}, "no expectation quoted-info"},
		{"probe unsatisfied", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Expectations[0].Satisfied, r.Logs.Expectations[0].Matched = false, 0
		}, "did not satisfy warning-probe"},
		{"probe satisfied without a match", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Logs.Expectations[0].Matched = 0 }, "did not satisfy warning-probe"},
		{"quoted expectation satisfied", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Expectations[1].Satisfied, r.Logs.Expectations[1].Matched = true, 1
		}, "satisfied quoted-info"},
		{"quoted expectation matched but unsatisfied", func(r *finalize.VerificationReport, _, _ *envelopeRaw) { r.Logs.Expectations[1].Matched = 1 }, "satisfied quoted-info"},
		{"finding from the token", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Findings = append(r.Logs.Findings, finalize.VerificationFinding{Source: envelopeSource, Event: string(finalize.LogClusterWarning), Text: "x " + envelopeFixtureToken})
		}, "derived from the quoted token"},
		{"probe finding of another kind", func(r *finalize.VerificationReport, _, _ *envelopeRaw) {
			r.Logs.Findings[0].Event = string(finalize.LogClusterError)
		}, "probe finding"},
		{"no raw WRN probe", func(_ *finalize.VerificationReport, probe, _ *envelopeRaw) {
			probe.Priorities = map[string]int{"INF": 1}
		}, "no WRN probe line"},
		{"nil raw probe", func(_ *finalize.VerificationReport, probe, _ *envelopeRaw) { probe.Priorities = nil }, "no WRN probe line"},
		{"no raw INF quote", func(_ *finalize.VerificationReport, _, quoted *envelopeRaw) { quoted.Priorities = map[string]int{} }, "no INF line"},
		{"only an unrecognized quote", func(_ *finalize.VerificationReport, _, quoted *envelopeRaw) {
			quoted.Priorities, quoted.Unrecognized = map[string]int{}, 1
		}, "no INF line"},
		{"quote outside any envelope", func(_ *finalize.VerificationReport, _, quoted *envelopeRaw) { quoted.Unrecognized = 1 }, "literal severity marker outside any recognized envelope"},
		{"literal marker in the command echo", func(_ *finalize.VerificationReport, _, quoted *envelopeRaw) {
			*quoted = rawEnvelopeCounts([]string{
				"2026-10-26T01:02:03.123+0000 7f3a1c0e5640  0 log_channel(cluster) log [INF] : " + envelopeFixtureToken + " quotes [WRN]",
				`2026-10-26T01:02:03.100+0000 7f3a1c0e5640  0 mon.a@0(leader) e1 handle_command mon_command([{"prefix": "log", "logtext": ["` + envelopeFixtureToken + ` quotes [WRN]"]}] v 0)`,
			}, envelopeFixtureToken)
		}, "literal severity marker outside any recognized envelope"},
		{"quote also in a WRN line", func(_ *finalize.VerificationReport, _, quoted *envelopeRaw) { quoted.Priorities["WRN"] = 1 }, "void"},
		{"quote also in an ERR line", func(_ *finalize.VerificationReport, _, quoted *envelopeRaw) { quoted.Priorities["ERR"] = 1 }, "void"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			report := envelopeFixtureReport()
			probe, quoted := envelopeFixtureRaw()
			test.mutate(report, &probe, &quoted)
			err := judgeEnvelopeEvidence(report, envelopeFixtureToken, probe, quoted)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want an error containing %q", err, test.want)
			}
		})
	}
	probe, quoted := envelopeFixtureRaw()
	if err := judgeEnvelopeEvidence(nil, envelopeFixtureToken, probe, quoted); err == nil {
		t.Fatal("a nil report passed")
	}
	if err := judgeEnvelopeEvidence(envelopeFixtureReport(), "", probe, quoted); err == nil {
		t.Fatal("an empty token passed")
	}
}

func TestArchivedMONDownRequiresClusterWarning(t *testing.T) {
	const header = "cluster 2026-10-26T01:02:03.123456+0000 mon.a (mon.0) 17 : cluster "
	const down = " Health check failed: 1 osds down (OSD_DOWN)"
	for field, want := range map[string]bool{"[WRN]": true, "3": true, "1": false, "1 quotes cluster [WRN]": false, "30": false} {
		if archivedMonDown.MatchString(header+field+down) != want {
			t.Errorf("wrong down verdict for %q", field)
		}
	}
}

func TestNumericMONPriorities(t *testing.T) {
	const prefix = "cluster 2026-10-26T01:02:03.123456+0000 client.admin (client.?) 0 : cluster "
	const stamp = "2026-10-26T01:02:04Z "
	for field, want := range map[string]string{"0": "DBG", "1": "INF", "2": "SEC", "3": "WRN", "4": "ERR", "5": "", "30": "", "-1": ""} {
		line := prefix + field + " " + envelopeFixtureToken + " quotes [WRN]"
		counts := rawEnvelopeCounts([]string{line}, envelopeFixtureToken)
		raw, _ := jsonFileRawLines([]string{stamp + line}, []string{envelopeFixtureToken})
		got := raw[envelopeFixtureToken]
		if want == "" {
			if counts.Unrecognized != 1 || got.Unrecognized != 1 || len(got.Stamps) != 0 {
				t.Errorf("unknown priority %s: %+v %+v", field, counts, got)
			}
		} else if counts.Priorities[want] != 1 || got.Priorities[want] != 1 || len(got.Stamps[want]) != 1 {
			t.Errorf("priority %s: %+v %+v", field, counts, got)
		}
	}
}

func TestEnvelopeRawCountsUseTheStructuralPriority(t *testing.T) {
	const token = envelopeFixtureToken
	lines := []string{
		"2026-10-26T01:02:03.123+0000 7f3a1c0e5640  0 log_channel(cluster) log [INF] : " + token + " quotes [WRN]",
		"cluster 2026-10-26T01:02:03.123456+0000 mon.a (mon.0) 17 : cluster [INF] " + token + " quotes [WRN]",
		`audit 2026-10-26T01:02:03.123456+0000 mon.a (mon.0) 18 : audit [INF] from='client.1' cmd=[{"prefix": "log", "logtext": ["` + token + ` quotes [WRN]"]}]: dispatch`,
		"2026-10-26T01:02:03.123+0000 7f3a1c0e5640  0 log_channel(cluster) log [WRN] : Health check failed: noout flag(s) set (OSDMAP_FLAGS) " + token,
		"unrelated " + token + " [WRN] without an envelope",
		"2026-10-26T01:02:03.123+0000 7f3a1c0e5640  0 log_channel(cluster) log [ERR] : other",
		"2026-10-26T01:02:03.123+0000 7f3a1c0e5640  0 log_channel(cluster) log [INF] : unrelated",
	}
	got := rawEnvelopeCounts(lines, token)
	if got.Priorities["INF"] != 3 || got.Priorities["WRN"] != 1 || got.Priorities["ERR"] != 0 || got.Unrecognized != 1 {
		t.Fatalf("counts %+v", got)
	}
	if empty := rawEnvelopeCounts(lines, ""); len(empty.Priorities) != 0 || empty.Unrecognized != 0 {
		t.Fatalf("an empty token counted %+v", empty)
	}
	if none := rawEnvelopeCounts(nil, token); len(none.Priorities) != 0 {
		t.Fatalf("no lines counted %+v", none)
	}
}

// The real pair of the MON for a quoted marker: the level 0 echo of the
// handled command carries the token with the marker JSON-escaped, and the
// decoded message is an INF entry. The echo is harmless, and the pair still
// passes the judge; a literal marker in the echo does not.
func TestEnvelopeEvidenceAcceptsAnEncodedCommandEcho(t *testing.T) {
	echo := `2026-10-26T01:02:03.100+0000 7f3a1c0e5640  0 mon.a@0(leader) e1 handle_command mon_command([{"prefix": "log", "logtext": ["` + envelopeFixtureToken + ` quotes \u005bWRN\u005d"]}] v 0)`
	decoded := "2026-10-26T01:02:03.123+0000 7f3a1c0e5640  0 log_channel(cluster) log [INF] : " + envelopeFixtureToken + " quotes [WRN]"
	quoted := rawEnvelopeCounts([]string{echo, decoded}, envelopeFixtureToken)
	if quoted.Priorities["INF"] != 1 || quoted.Echo != 1 || quoted.Unrecognized != 0 {
		t.Fatalf("counts %+v", quoted)
	}
	probe, _ := envelopeFixtureRaw()
	if err := judgeEnvelopeEvidence(envelopeFixtureReport(), envelopeFixtureToken, probe, quoted); err != nil {
		t.Fatal(err)
	}
}

// The MON's daemon lines can split a cluster log entry that quotes the token
// at any piece of its header, as observed natively. The raw witness joins the
// entry again, counts each daemon line on its own, and keeps a line split
// inside a message, or a head without its rest, as read.
func TestEnvelopeRawCountsJoinEntriesSplitByDaemonLines(t *testing.T) {
	const token = envelopeFixtureToken
	daemon := "2026-11-10T00:33:14.339+0000 7d9025c0d640  0 log_channel(audit) log [INF] : from='client.?' cmd='[{\"prefix\": \"log\", \"logtext\": [\"" + token + " quotes [WRN]\"]}]': finished"
	rest := "from='client.?' cmd='[{\"prefix\": \"log\", \"logtext\": [\"" + token + " quotes [WRN]\"]}]': finished"
	split := []string{
		"audit 2026-11" + daemon,
		"-10T00:" + daemon,
		"33:13.319605+0000 mon.a (" + daemon,
		"mon.0) 1027 : audit [INF] " + rest,
	}
	got := rawEnvelopeCounts(split, token)
	if got.Priorities["INF"] != 4 || got.Unrecognized != 0 || got.Split != 1 || len(got.Lines) != 0 {
		t.Fatalf("split entry counts %+v", got)
	}
	// Without the join the head and the rest would be unrecognized.
	unjoined := rawEnvelopeCounts([]string{split[0], "not the rest " + rest}, token)
	if unjoined.Split != 0 || unjoined.Unrecognized != 2 || unjoined.Priorities["INF"] != 0 || len(unjoined.Lines) != 2 {
		t.Fatalf("unjoined counts %+v", unjoined)
	}
	// A message that quotes a daemon line is not split.
	quoting := "cluster 2026-11-10T00:33:13.319590+0000 mon.a (mon.0) 17 : cluster [INF] " + token + " quotes " + daemon
	if got := rawEnvelopeCounts([]string{quoting, "(mon.0) 18 : cluster [INF] " + token + " [WRN]"}, token); got.Split != 0 || got.Priorities["INF"] != 1 || got.Unrecognized != 1 {
		t.Fatalf("quoting counts %+v", got)
	}
	// A record after a record whose whole message is a quoted daemon line is
	// counted on its own, not joined as that record's message.
	whole := "cluster 2026-11-10T00:33:13.319590+0000 mon.a (mon.0) 17 : cluster [INF] " + daemon
	for _, next := range []string{
		"cluster 2026-11-10T00:33:13.419590+0000 mon.a (mon.0) 18 : cluster [WRN] " + token,
		"2026-11-10T00:33:14.439+0000 7d9025c0d640  0 log_channel(cluster) log [WRN] : " + token,
	} {
		if got := rawEnvelopeCounts([]string{whole, next}, token); got.Split != 0 || got.Priorities["INF"] != 1 || got.Priorities["WRN"] != 1 || got.Unrecognized != 0 {
			t.Fatalf("adjacent record counts %+v", got)
		}
	}
}
