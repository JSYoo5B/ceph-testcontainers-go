package expect

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func counterSchema(kind uint64, metric, value string) ceph.CounterSchema {
	units := "none"
	return ceph.CounterSchema{Type: &kind, MetricType: &metric, ValueType: &value, Units: &units}
}

func counterInteger(n uint64) ceph.CounterValue {
	return ceph.CounterValue{Schema: counterSchema(10, "counter", "integer"), Integer: &n}
}

func counterAverage(n uint64) ceph.CounterValue {
	return ceph.CounterValue{Schema: counterSchema(5, "gauge", "real-integer-pair"), Average: &ceph.CounterAverage{Count: n, Sum: "1.5"}}
}

func counterGauge(n uint64) ceph.CounterValue {
	return ceph.CounterValue{Schema: counterSchema(2, "gauge", "integer"), Integer: &n}
}

func counterSnapshot(v ceph.CounterValue) ceph.CounterSnapshot {
	return ceph.CounterSnapshot{Daemon: "rgw.a", ContainerID: "c1", StartedAt: "t1", Group: "rgw", Rows: []ceph.CounterRow{
		{Values: map[string]ceph.CounterValue{"req": counterInteger(1)}},
		{Labels: map[string]string{"bucket": "b", "user": "u"}, Values: map[string]ceph.CounterValue{"req": v}},
	}}
}

func TestCounterIncreaseVerdicts(t *testing.T) {
	type edit = func(*ceph.CounterSnapshot)
	noType := counterInteger(9)
	noType.Schema.Type = nil
	bytes := counterInteger(9)
	*bytes.Schema.Units = "bytes"
	real := 9.0
	seconds := ceph.CounterValue{Schema: counterSchema(9, "counter", "real"), Real: &real}
	histogram := ceph.CounterValue{Schema: counterSchema(26, "counter", "integer-2d-histogram"), Histogram: &ceph.CounterHistogram{}}
	for _, tc := range []struct {
		name          string
		before, after ceph.CounterValue
		minimum       uint64
		edit          edit
		comparable    bool
		increase      uint64
		reasons       string
	}{
		{"integer", counterInteger(4), counterInteger(6), 2, nil, true, 2, "[]"},
		{"average count", counterAverage(0), counterAverage(3), 3, nil, true, 3, "[]"},
		{"above 2^53", counterInteger(1 << 53), counterInteger(1<<53 + 1), 1, nil, true, 1, "[]"},
		{"to the uint64 limit", counterInteger(0), counterInteger(math.MaxUint64), math.MaxUint64, nil, true, math.MaxUint64, "[]"},
		{"unchanged zero", counterInteger(0), counterInteger(0), 1, nil, true, 0, "[req no-increase: want an increase of at least 1, observed 0 (0 -> 0)]"},
		{"insufficient", counterInteger(4), counterInteger(6), 3, nil, true, 2, "[req insufficient: want an increase of at least 3, observed 2 (4 -> 6)]"},
		{"decrease in one process", counterInteger(math.MaxUint64), counterInteger(3), 1, nil, false, 0, "[req decreased: want at least 18446744073709551615, observed 3]"},
		{"larger after a restart", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) { s.StartedAt = "t2" }, false, 0, "[start: want t1, observed t2]"},
		{"replaced container", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) { s.ContainerID, s.StartedAt = "c2", "t2" }, false, 0,
			"[container: want c1, observed c2 start: want t1, observed t2]"},
		{"other daemon", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) { s.Daemon = "rgw.b" }, false, 0, "[daemon: want rgw.a, observed rgw.b]"},
		{"other group", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) { s.Group = "rgw_op" }, false, 0, "[group: want rgw, observed rgw_op]"},
		{"missing row", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) { s.Rows = s.Rows[:1] }, false, 0,
			`[row: want labels {bucket="b" user="u"}, observed no such row among 1 in the later snapshot]`},
		{"missing field", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) { delete(s.Rows[1].Values, "req") }, false, 0,
			"[req field: want the field, observed none in the later snapshot]"},
		{"other rows", counterInteger(4), counterInteger(9), 1, func(s *ceph.CounterSnapshot) {
			s.Rows = []ceph.CounterRow{s.Rows[1], {Labels: map[string]string{"bucket": "x"}}, {Labels: map[string]string{"bucket": "x"}}}
		}, true, 5, "[]"},
		{"gauge", counterGauge(4), counterGauge(9), 1, nil, false, 0,
			"[req semantics: want a cumulative count, observed a gauge in the baseline snapshot req semantics: want a cumulative count, observed a gauge in the later snapshot]"},
		{"gauge becomes a counter", counterGauge(4), counterInteger(9), 1, nil, false, 0,
			`[req semantics: want a cumulative count, observed a gauge in the baseline snapshot req schema: want type=2 metric="gauge" value="integer" units="none", observed type=10 metric="counter" value="integer" units="none"]`},
		{"units change", counterInteger(4), bytes, 1, nil, false, 0,
			`[req schema: want type=10 metric="counter" value="integer" units="none", observed type=10 metric="counter" value="integer" units="bytes"]`},
		{"no native type", noType, noType, 1, nil, false, 0,
			"[req semantics: want a cumulative count, observed no native type in the baseline snapshot req semantics: want a cumulative count, observed no native type in the later snapshot]"},
		{"real", seconds, seconds, 1, nil, false, 0,
			"[req semantics: want a cumulative count, observed a real number in the baseline snapshot req semantics: want a cumulative count, observed a real number in the later snapshot]"},
		{"histogram", histogram, histogram, 1, nil, false, 0,
			"[req semantics: want a cumulative count, observed a histogram in the baseline snapshot req semantics: want a cumulative count, observed a histogram in the later snapshot]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, after := counterSnapshot(tc.before), counterSnapshot(tc.after)
			if tc.edit != nil {
				tc.edit(&after)
			}
			got, err := CounterIncrease{Labels: map[string]string{"user": "u", "bucket": "b"}, Field: "req", Minimum: tc.minimum}.Evaluate(before, after)
			if err != nil || fmt.Sprint(got.Mismatches) != tc.reasons || got.Matched != (tc.reasons == "[]") || got.Comparable != tc.comparable || got.Increase != tc.increase {
				t.Fatalf("matched=%t comparable=%t increase=%d %v\nwant %s, err=%v", got.Matched, got.Comparable, got.Increase, got.Mismatches, tc.reasons, err)
			}
		})
	}
}

func TestCounterIncreaseRefusesInputWithoutAVerdict(t *testing.T) {
	good := counterSnapshot(counterInteger(4))
	for _, e := range []CounterIncrease{{Minimum: 1}, {Field: "req"}} {
		if _, err := e.Evaluate(good, good); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("%+v: %v", e, err)
		}
	}
	set := func(edit func(*ceph.CounterValue)) func(*ceph.CounterSnapshot) {
		return func(s *ceph.CounterSnapshot) {
			v := counterInteger(4)
			edit(&v)
			s.Rows[1].Values["req"] = v
		}
	}
	for name, damage := range map[string]func(*ceph.CounterSnapshot){
		"no daemon":    func(s *ceph.CounterSnapshot) { s.Daemon = "" },
		"no container": func(s *ceph.CounterSnapshot) { s.ContainerID = "" },
		"blank group":  func(s *ceph.CounterSnapshot) { s.Group = " " },
		"no start":     func(s *ceph.CounterSnapshot) { s.StartedAt = "" },
		"no group":     func(s *ceph.CounterSnapshot) { s.Group = "" },
		"repeated row": func(s *ceph.CounterSnapshot) { s.Rows = append(s.Rows, s.Rows[1]) },
		"no value":     set(func(v *ceph.CounterValue) { v.Integer = nil }),
		"two values":   set(func(v *ceph.CounterValue) { v.Average = &ceph.CounterAverage{} }),
		"shape":        set(func(v *ceph.CounterValue) { v.Integer, v.Average = nil, &ceph.CounterAverage{} }),
		"metric type":  set(func(v *ceph.CounterValue) { *v.Schema.MetricType = "gauge" }),
		"value type":   set(func(v *ceph.CounterValue) { *v.Schema.ValueType = "real" }),
		"type bits":    set(func(v *ceph.CounterValue) { *v.Schema.Type = 11 }),
	} {
		t.Run(name, func(t *testing.T) {
			bad := counterSnapshot(counterInteger(4))
			damage(&bad)
			e := CounterIncrease{Labels: map[string]string{"user": "u", "bucket": "b"}, Field: "req", Minimum: 1}
			for _, pair := range [][2]ceph.CounterSnapshot{{bad, good}, {good, bad}} {
				if got, err := e.Evaluate(pair[0], pair[1]); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
					t.Fatalf("got %v, %v", got, err)
				}
			}
		})
	}
}

func TestCounterIncreaseKeepsNoAliasOfCallerData(t *testing.T) {
	before, after := counterSnapshot(counterAverage(1)), counterSnapshot(counterAverage(2))
	labels := map[string]string{"user": "u", "bucket": "b"}
	got, err := CounterIncrease{Labels: labels, Field: "req", Minimum: 1}.Evaluate(before, after)
	if err != nil || !got.Matched || got.String() != `rgw.a rgw.req{bucket="b" user="u"} want increase >= 1: match` {
		t.Fatalf("%v %v", got, err)
	}
	labels["user"], after.Rows[1].Labels["user"] = "x", "x"
	after.Rows[1].Values["req"].Average.Count = 9
	*before.Rows[1].Values["req"].Schema.Units = "x"
	kept := got.Observed.Rows[1]
	if got.Expectation.Labels["user"] != "u" || kept.Labels["user"] != "u" || kept.Values["req"].Average.Count != 2 || *got.Baseline.Rows[1].Values["req"].Schema.Units != "none" {
		t.Fatalf("the result shares caller data: %+v", got)
	}
}
