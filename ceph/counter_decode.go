package ceph

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

type nativeCounterRow struct {
	Labels   map[string]string          `json:"labels"`
	Counters map[string]json.RawMessage `json:"counters"`
}

// nativeCounterSchema is the wire form of one counter's schema entry.
type nativeCounterSchema struct {
	Type        *uint64 `json:"type"`
	MetricType  *string `json:"metric_type"`
	ValueType   *string `json:"value_type"`
	Units       *string `json:"units"`
	Description *string `json:"description"`
}

// nativeCounterHistogram is the wire form of one perf histogram.
type nativeCounterHistogram struct {
	Axes   []nativeCounterAxis `json:"axes"`
	Values [][]uint64          `json:"values"`
}

// nativeCounterAxis is the wire form of one histogram axis. Min is a
// pointer so that an absent minimum is refused.
type nativeCounterAxis struct {
	Name      string `json:"name"`
	Min       *int64 `json:"min"`
	QuantSize int64  `json:"quant_size"`
	Buckets   int    `json:"buckets"`
	Scale     string `json:"scale_type"`
}

type counterFormat int

const (
	labeledCounters counterFormat = iota
	flatCounters
	namedCounters
	histogramCounters
)

var renamedCollection = regexp.MustCompile(`^(-0x[0-9a-f]+)+$`)

// Reef MGR repeats client.rdops. Walk the envelope without interpreting
// sibling rows, retaining the document depth limit and unique group names.
// The selected value still goes through strictjson in counterRows.
func counterGroup(data []byte, group string, named bool) (json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return nil, ErrCounterMalformed
	}
	seen := make(map[string]bool)
	var raw json.RawMessage
	for d.More() {
		tok, err := d.Token()
		name, ok := tok.(string)
		if err != nil || !ok || seen[name] {
			return nil, ErrCounterMalformed
		}
		if named && renamedCollection.MatchString(strings.TrimPrefix(name, group)) && strings.HasPrefix(name, group) {
			return nil, ErrCounterMalformed
		}
		seen[name] = true
		start := d.InputOffset()
		depth := 0
		for {
			v, err := d.Token()
			if err != nil {
				return nil, ErrCounterMalformed
			}
			switch v {
			case json.Delim('}'), json.Delim(']'):
				depth--
			default:
				if depth >= strictjson.MaxDepth {
					return nil, ErrCounterMalformed
				}
				if v == json.Delim('{') || v == json.Delim('[') {
					depth++
				}
			}
			if depth == 0 {
				break
			}
		}
		if name == group {
			_, value, _ := bytes.Cut(data[start:d.InputOffset()], []byte(":"))
			raw = bytes.TrimSpace(value)
		}
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') {
		return nil, ErrCounterMalformed
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, ErrCounterMalformed
	}
	return raw, nil
}

func counterRows(data []byte, group string, format counterFormat) ([]nativeCounterRow, error) {
	var raw json.RawMessage
	if format != histogramCounters {
		var err error
		raw, err = counterGroup(data, group, format == namedCounters)
		if err != nil {
			return nil, err
		}
	} else {
		var groups map[string]json.RawMessage
		if err := strictjson.Decode(data, &groups, strictjson.Options{}); err != nil || groups == nil {
			return nil, ErrCounterMalformed
		}
		raw = groups[group]
	}
	if raw == nil {
		return nil, nil
	}
	var rows []nativeCounterRow
	opts := strictjson.Options{RejectNull: true}
	if format != labeledCounters {
		row := nativeCounterRow{Labels: map[string]string{}}
		if strictjson.Decode(raw, &row.Counters, opts) != nil || row.Counters == nil {
			return nil, ErrCounterMalformed
		}
		if len(row.Counters) == 0 {
			if format == flatCounters || format == namedCounters {
				return nil, ErrCounterMalformed
			}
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
	format := labeledCounters
	if hist {
		format = histogramCounters
	}
	return decodeCounterPair(schema, data, group, format)
}

func decodeCounterPair(schema, data []byte, group string, format counterFormat) ([]CounterRow, error) {
	hist := format == histogramCounters
	descriptors, err := counterRows(schema, group, format)
	if err != nil {
		return nil, fmt.Errorf("schema: %w", err)
	}
	samples, err := counterRows(data, group, format)
	if err != nil {
		return nil, fmt.Errorf("dump: %w", err)
	}
	if len(samples) != len(descriptors) {
		return nil, ErrSampleChanged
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
			return nil, ErrSampleChanged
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
	var wire nativeCounterSchema
	if strictjson.Decode(schema, &wire, opts) != nil || len(schema) == 0 || schema[0] != '{' {
		return v, ErrCounterMalformed
	}
	v.Schema = CounterSchema(wire)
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
	var wire nativeCounterHistogram
	if strictjson.Decode(data, &wire, strictjson.Options{RejectNull: true}) != nil || len(wire.Axes) != 2 {
		return nil, ErrCounterMalformed
	}
	h := CounterHistogram{Values: wire.Values}
	for _, a := range wire.Axes {
		if a.Name == "" || a.Min == nil || a.Buckets <= 0 || a.QuantSize <= 0 || (a.Scale != "linear" && a.Scale != "log2") {
			return nil, ErrCounterMalformed
		}
		h.Axes = append(h.Axes, CounterAxis{Name: a.Name, Min: *a.Min, QuantSize: a.QuantSize, Buckets: a.Buckets, Scale: a.Scale})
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
