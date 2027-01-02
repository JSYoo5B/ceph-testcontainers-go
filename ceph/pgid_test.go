package ceph

import (
	"errors"
	"testing"
)

// TestParsePGIDKeepsTheV102GrammarAndReturnsTheCanonicalForm runs inputs of
// the v1.0.2 grammar ^[0-9]+\.[0-9a-f]+$ and inputs outside it. Every
// grammar input naming a pool ID and 32-bit PG number Ceph can have is
// accepted and returned in the canonical form Ceph reports.
func TestParsePGIDKeepsTheV102GrammarAndReturnsTheCanonicalForm(t *testing.T) {
	for s, want := range map[string]PGID{
		"1.0": "1.0", "7.0": "7.0", "3.1f": "3.1f", "12.ab": "12.ab", "0.0": "0.0", "10.ffff": "10.ffff",
		"1.00": "1.0", "01.0": "1.0", "007.001f": "7.1f", "1.ffffffff": "1.ffffffff",
	} {
		got, err := ParsePGID(s)
		if err != nil || got != want || got.String() != string(want) {
			t.Errorf("ParsePGID(%q) = %q, %v; want %q", s, got, err, want)
		}
	}
	for _, s := range []string{
		"", "1", "1.", ".1", "a.1", "1.G", "1.1F", "1.0\n", " 1.0", "1.0 ", "1.0; rm", "-1.0", "1.0.1", "1..0", "1.-1", "１.0",
		// The grammar admits these, but no PG has them: a pool ID beyond
		// int64 and a PG number beyond 32 bits.
		"9223372036854775808.0", "1.100000000",
	} {
		got, err := ParsePGID(s)
		if err == nil || got != "" || !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("ParsePGID(%q) = %q, %v; want a refusal matching ErrInvalidRequest", s, got, err)
		}
	}
}

func TestReportedPGIDsParseAsPGIDs(t *testing.T) {
	ready, pgs, err := decodePoolPGReports([]byte(`{"pg_ready":true,"pg_stats":[`+
		`{"pgid":"7.1f","state":"active+clean","up":[0],"acting":[0],"up_primary":0,"acting_primary":0,"reported_epoch":1,"reported_seq":1,"mapping_epoch":1,"last_epoch_clean":1,"stats_invalid":false,`+
		`"stat_sum":{"num_objects":0,"num_bytes":0,"num_object_copies":0,"num_objects_degraded":0,"num_objects_misplaced":0,"num_objects_unfound":0}}]}`), 7)
	if err != nil || !ready || len(pgs) != 1 {
		t.Fatalf("decode: %v %v %v", ready, pgs, err)
	}
	parsed, err := ParsePGID(pgs[0].PGID.String())
	if err != nil || parsed != pgs[0].PGID || parsed != "7.1f" {
		t.Fatalf("reported PG %q does not round-trip: %q %v", pgs[0].PGID, parsed, err)
	}
}
