package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestCounterRows(t *testing.T) {
	const schema = `{"g":[{"labels":{"peer":"a"},"counters":{"n":{"type":2,"units":"bytes","description":"written"}}},{"labels":{"peer":"b"},"counters":{"lat":{"type":5},"total":{"type":6}}}]}`
	const data = `{"g":[{"labels":{"peer":"b"},"counters":{"lat":{"avgcount":0,"sum":0.000000000},"total":{"avgcount":1,"sum":18446744073709551615}}},{"labels":{"peer":"a"},"counters":{"n":0}}]}`
	rows, err := decodeCounters([]byte(schema), []byte(data), "g", false)
	if err != nil {
		t.Fatal(err)
	}
	a, b := rows[1].Values["n"], rows[0].Values
	if *a.Integer != 0 || *a.Schema.Units != "bytes" || *a.Schema.Description != "written" || b["lat"].Average.Count != 0 || b["total"].Average.Sum.String() != "18446744073709551615" {
		t.Fatal(rows)
	}
	if _, ok := b["missing"]; ok {
		t.Fatal("invented field")
	}
	for _, tc := range []struct {
		from, to string
		want     error
	}{
		{`"n":0`, `"n":null`, ErrCounterMalformed},
		{`"n":0`, `"n":0,"n":1`, ErrCounterMalformed},
		{`"n":0`, `"n":0.5`, ErrCounterMalformed},
		{`"n":0`, `"other":0`, ErrCounterMalformed},
		{`"avgcount":0`, `"other":0`, ErrCounterMalformed},
		{`"peer":"a"`, `"peer":"c"`, ErrSampleChanged},
	} {
		if _, err := decodeCounters([]byte(schema), []byte(strings.Replace(data, tc.from, tc.to, 1)), "g", false); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v", tc.to, err)
		}
	}
	if _, err := decodeCounters([]byte(schema), []byte(data), "absent", false); !errors.Is(err, ErrCounterMissing) {
		t.Fatal(err)
	}
}

func TestCounterHistogram(t *testing.T) {
	const schema = `{"osd":{"ops":{"type":26,"value_type":"integer-2d-histogram"}}}`
	const data = `{"osd":{"ops":{"axes":[{"name":"time","min":0,"scale_type":"log2","quant_size":2,"buckets":2},{"name":"bytes","min":0,"scale_type":"linear","quant_size":1,"buckets":3}],"values":[[1,0,3],[0,0,9007199254740993]]}}}`
	rows, err := decodeCounters([]byte(schema), []byte(data), "osd", true)
	if err != nil {
		t.Fatal(err)
	}
	h := rows[0].Values["ops"].Histogram
	if h.Axes[0].Name != "time" || h.Values[1][2] != 9007199254740993 {
		t.Fatal(h)
	}
	for _, bad := range []string{"[0,0]", "[0,0,-1]", "[0,0,null]", "[0,0,1.1]"} {
		if _, err := decodeCounters([]byte(schema), []byte(strings.Replace(data, "[0,0,9007199254740993]", bad, 1)), "osd", true); !errors.Is(err, ErrCounterMalformed) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := decodeCounters([]byte(`{"mon":{}}`), []byte(`{"mon":{}}`), "mon", true); !errors.Is(err, ErrCounterUnsupported) {
		t.Fatal(err)
	}
}

func TestCounterRestart(t *testing.T) {
	ctr := &debugLevelOSD{id: "osd", state: container.State{Running: true, StartedAt: "a"}}
	_, err := collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) {
		ctr.state.StartedAt = "b"
		return []byte("{}"), nil
	})
	if !errors.Is(err, ErrSampleChanged) {
		t.Fatal(err)
	}
}

func TestCounterRefusesAStoppedDaemon(t *testing.T) {
	for _, state := range []container.State{{StartedAt: "a"}, {Running: true, Paused: true, StartedAt: "a"}, {Running: true}} {
		ctr := &debugLevelOSD{id: "osd", state: state}
		ran := false
		_, err := collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) {
			ran = true
			return []byte("{}"), nil
		})
		if !errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrSampleChanged) || ran {
			t.Errorf("%+v: ran %t, %v", state, ran, err)
		}
	}
	ctr := &debugLevelOSD{id: "osd", state: container.State{Running: true, StartedAt: "a"}}
	_, err := collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) {
		ctr.state.Running = false
		return []byte("{}"), nil
	})
	if !errors.Is(err, ErrSampleChanged) || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("stop during the read: %v", err)
	}
}

func TestCounterSchemaAndFailures(t *testing.T) {
	value, err := decodeCounter([]byte(`{"value_type":"integer"}`), []byte("18446744073709551615"), false)
	if err != nil || *value.Integer != ^uint64(0) || value.Schema.Type != nil || value.Schema.Description != nil || value.Schema.Units != nil {
		t.Fatalf("unreported metadata or exact integer lost: %+v %v", value, err)
	}
	for _, schema := range []string{`{"type":5,"value_type":"integer"}`, `{"type":26}`, `{"type":2,"units":123}`, `{}`} {
		if _, err := decodeCounter([]byte(schema), []byte("1"), false); !errors.Is(err, ErrCounterMalformed) {
			t.Errorf("%s: %v", schema, err)
		}
	}
	ctr := &debugLevelOSD{id: "osd", state: container.State{Running: true, StartedAt: "a"}}
	failure := errors.New("socket failed")
	_, err = collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) { return nil, failure })
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
}
