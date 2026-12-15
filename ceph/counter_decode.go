package ceph

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

type nativeCounterRow struct {
	Labels   map[string]string          `json:"labels"`
	Counters map[string]json.RawMessage `json:"counters"`
}

func counterRows(data []byte, group string, hist bool) ([]nativeCounterRow, error) {
	var groups map[string]json.RawMessage
	if err := strictjson.Decode(data, &groups, strictjson.Options{}); err != nil || groups == nil {
		return nil, ErrCounterMalformed
	}
	raw, ok := groups[group]
	if !ok {
		return nil, nil
	}
	var rows []nativeCounterRow
	opts := strictjson.Options{RejectNull: true}
	if hist {
		row := nativeCounterRow{Labels: map[string]string{}}
		if strictjson.Decode(raw, &row.Counters, opts) != nil || row.Counters == nil {
			return nil, ErrCounterMalformed
		}
		if len(row.Counters) == 0 {
			return nil, nil
		}
		return []nativeCounterRow{row}, nil
	}
	if strictjson.Decode(raw, &rows, opts) != nil || rows == nil {
		return nil, ErrCounterMalformed
	}
	for _, row := range rows {
		if row.Labels == nil || len(row.Counters) == 0 {
			return nil, ErrCounterMalformed
		}
	}
	return rows, nil
}

func decodeCounters(schema, data []byte, group string, hist bool) ([]CounterRow, error) {
	descriptors, err := counterRows(schema, group, hist)
	if err != nil {
		return nil, fmt.Errorf("schema: %w", err)
	}
	samples, err := counterRows(data, group, hist)
	if err != nil {
		return nil, fmt.Errorf("dump: %w", err)
	}
	if len(samples) != len(descriptors) {
		return nil, ErrCounterChanged
	}
	if len(samples) == 0 {
		if hist {
			return nil, ErrCounterUnsupported
		}
		return nil, ErrCounterMissing
	}
	// JSON sorts string map keys and escapes separators in label values.
	byLabel := make(map[string]nativeCounterRow, len(descriptors))
	for _, d := range descriptors {
		key, _ := json.Marshal(d.Labels)
		if _, exists := byLabel[string(key)]; exists {
			return nil, fmt.Errorf("duplicate counter labels: %w", ErrCounterMalformed)
		}
		byLabel[string(key)] = d
	}
	rows := make([]CounterRow, 0, len(samples))
	for _, sample := range samples {
		key, _ := json.Marshal(sample.Labels)
		d, ok := byLabel[string(key)]
		if !ok {
			return nil, ErrCounterChanged
		}
		delete(byLabel, string(key))
		if len(d.Counters) != len(sample.Counters) {
			return nil, ErrCounterMalformed
		}
		row := CounterRow{Labels: sample.Labels, Values: make(map[string]CounterValue, len(sample.Counters))}
		for name, raw := range sample.Counters {
			value, err := decodeCounter(d.Counters[name], raw, hist)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", name, err)
			}
			row.Values[name] = value
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func decodeCounter(schema, data []byte, hist bool) (CounterValue, error) {
	var v CounterValue
	opts := strictjson.Options{RejectNull: true}
	if strictjson.Decode(schema, &v.Schema, opts) != nil || len(schema) == 0 || schema[0] != '{' {
		return v, ErrCounterMalformed
	}
	kind := ""
	if v.Schema.ValueType != nil {
		kind = *v.Schema.ValueType
	}
	if v.Schema.Type != nil {
		// Native perf counter bits: time=1, u64=2, average=4, counter=8, histogram=16.
		bits := *v.Schema.Type
		base := "integer"
		if bits&1 != 0 {
			base = "real"
		}
		if bits&16 != 0 {
			base += "-2d-histogram"
		} else if bits&4 != 0 {
			base += "-integer-pair"
		}
		if bits&3 == 0 || bits&3 == 3 || bits&20 == 20 || kind != "" && kind != base {
			return v, ErrCounterMalformed
		}
		kind = base
	}
	if hist {
		if kind != "integer-2d-histogram" && kind != "real-2d-histogram" {
			return v, ErrCounterMalformed
		}
		h, err := decodeHistogram(data)
		v.Histogram = h
		return v, err
	}
	switch kind {
	case "integer":
		n, err := strconv.ParseUint(string(data), 10, 64)
		if err != nil {
			return v, ErrCounterMalformed
		}
		v.Integer = &n
	case "real":
		var n float64
		if strictjson.Decode(data, &n, opts) != nil || string(data) == "null" {
			return v, ErrCounterMalformed
		}
		v.Real = &n
	case "real-integer-pair", "integer-integer-pair":
		var pair struct {
			Count   *uint64         `json:"avgcount"`
			Sum     json.RawMessage `json:"sum"`
			AvgTime *float64        `json:"avgtime"`
		}
		if strictjson.Decode(data, &pair, opts) != nil || pair.Count == nil {
			return v, ErrCounterMalformed
		}
		if kind == "integer-integer-pair" {
			if _, err := strconv.ParseUint(string(pair.Sum), 10, 64); err != nil {
				return v, ErrCounterMalformed
			}
		} else if _, err := strconv.ParseFloat(string(pair.Sum), 64); err != nil {
			return v, ErrCounterMalformed
		}
		v.Average = &CounterAverage{Count: *pair.Count, Sum: json.Number(pair.Sum)}
	default:
		return v, ErrCounterMalformed
	}
	return v, nil
}

func decodeHistogram(data []byte) (*CounterHistogram, error) {
	var h CounterHistogram
	if strictjson.Decode(data, &h, strictjson.Options{RejectNull: true}) != nil || len(h.Axes) != 2 {
		return nil, ErrCounterMalformed
	}
	var shape struct {
		Axes []struct {
			Min *int64 `json:"min"`
		} `json:"axes"`
	}
	if json.Unmarshal(data, &shape) != nil {
		return nil, ErrCounterMalformed
	}
	for i, a := range h.Axes {
		if a.Name == "" || shape.Axes[i].Min == nil || a.Buckets <= 0 || a.QuantSize <= 0 || (a.Scale != "linear" && a.Scale != "log2") {
			return nil, ErrCounterMalformed
		}
	}
	if len(h.Values) != h.Axes[0].Buckets {
		return nil, ErrCounterMalformed
	}
	for _, row := range h.Values {
		if len(row) != h.Axes[1].Buckets {
			return nil, ErrCounterMalformed
		}
	}
	return &h, nil
}
