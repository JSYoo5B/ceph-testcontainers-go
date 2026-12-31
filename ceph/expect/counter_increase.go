package expect

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// CounterIncrease states the least increase of one cumulative count between
// two counter snapshots of one daemon process. Take the first before the
// client operation and the second after it.
//
// Labels is the complete label set of the row, empty for an unlabeled one.
// Field is the native field name. An integer field is read as its value and
// an average as its Count. Minimum is at least 1.
//
// A match says that the count grew by Minimum or more. It attributes no
// operation to a client: background work and other clients count too. A
// reset within the process that enough later work hides cannot be seen. The
// snapshot does not prove which rank, image or peer the daemon served, so
// check that assignment with the owning service first.
type CounterIncrease struct {
	Labels  map[string]string
	Field   string
	Minimum uint64
}

// CounterIncreaseReason names why two counter snapshots do not show an
// increase.
type CounterIncreaseReason string

// The reasons a CounterIncreaseEvaluation reports. All but
// CounterIncreaseNone and CounterIncreaseInsufficient mean that the
// snapshots support no comparison.
const (
	// CounterIncreaseDaemon means that the snapshots name different daemons.
	CounterIncreaseDaemon CounterIncreaseReason = "daemon"
	// CounterIncreaseContainer means that the containers differ.
	CounterIncreaseContainer CounterIncreaseReason = "container"
	// CounterIncreaseStart means that the container was started again.
	CounterIncreaseStart CounterIncreaseReason = "start"
	// CounterIncreaseGroup means that the counter groups differ.
	CounterIncreaseGroup CounterIncreaseReason = "group"
	// CounterIncreaseRow means that a snapshot has no row with the labels.
	CounterIncreaseRow CounterIncreaseReason = "row"
	// CounterIncreaseField means that a row lacks the field. An observed
	// zero is not a missing field.
	CounterIncreaseField CounterIncreaseReason = "field"
	// CounterIncreaseSemantics means that the schema does not establish a
	// cumulative count: its type is unreported, or it describes a gauge, a
	// real number or a histogram.
	CounterIncreaseSemantics CounterIncreaseReason = "semantics"
	// CounterIncreaseSchema means that the native type, metric type, value
	// type or units differ between the snapshots.
	CounterIncreaseSchema CounterIncreaseReason = "schema"
	// CounterIncreaseDecreased means that the count went down, so it was
	// reset between the snapshots.
	CounterIncreaseDecreased CounterIncreaseReason = "decreased"
	// CounterIncreaseNone means that the count did not change.
	CounterIncreaseNone CounterIncreaseReason = "no-increase"
	// CounterIncreaseInsufficient means that the count grew by less than
	// Minimum.
	CounterIncreaseInsufficient CounterIncreaseReason = "insufficient"
)

// CounterIncreaseMismatch is one failed condition. Field is the native field
// name, empty where the condition concerns the whole snapshot or row. Want
// and Observed are the compared values as text.
type CounterIncreaseMismatch struct {
	Reason         CounterIncreaseReason
	Field          string
	Want, Observed string
}

// String names the field, the reason and the compared values.
func (m CounterIncreaseMismatch) String() string {
	target := string(m.Reason)
	if m.Field != "" {
		target = m.Field + " " + target
	}
	return fmt.Sprintf("%s: want %s, observed %s", target, m.Want, m.Observed)
}

// CounterIncreaseEvaluation is the result of comparing two counter
// snapshots. Expectation, Baseline and Observed are deep copies of what was
// compared. Comparable reports whether the snapshots support a comparison;
// Increase is the exact difference and is zero otherwise. Mismatches follow
// the order of the reason constants, the baseline before the later snapshot.
// Matched means there are none.
type CounterIncreaseEvaluation struct {
	Expectation        CounterIncrease
	Baseline, Observed ceph.CounterSnapshot
	Comparable         bool
	Increase           uint64
	Mismatches         []CounterIncreaseMismatch
	Matched            bool
}

// String summarizes the expectation and at most eight mismatches.
func (e CounterIncreaseEvaluation) String() string {
	var b strings.Builder
	x := e.Expectation
	fmt.Fprintf(&b, "%s %s.%s%s want increase >= %d: ", e.Baseline.Daemon, e.Baseline.Group, x.Field, counterLabelsText(x.Labels), x.Minimum)
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate compares two successful counter reads of one daemon. It reads
// only its arguments: no query, wait or retry, and it does not replace the
// caller's baseline. A mismatch is a result; an error means no verdict. An
// empty Field and a zero Minimum are ceph.ErrInvalidRequest. A snapshot
// without a daemon, container ID, start time or group, one that repeats the
// selected row, and a selected value whose shape or metric type contradicts
// its native type are malformed observations. Rows with other labels are not
// read. The result shares no map or slice with its arguments.
//
//purpose:observation
func (e CounterIncrease) Evaluate(baseline, observed ceph.CounterSnapshot) (CounterIncreaseEvaluation, error) {
	if e.Field == "" || e.Minimum == 0 {
		return CounterIncreaseEvaluation{}, fmt.Errorf("%w: a counter increase needs a field and a positive minimum", ceph.ErrInvalidRequest)
	}
	e.Labels = maps.Clone(e.Labels)
	r := CounterIncreaseEvaluation{Expectation: e, Baseline: cloneCounters(baseline), Observed: cloneCounters(observed)}
	var samples [2]counterSample
	for i, snapshot := range []ceph.CounterSnapshot{baseline, observed} {
		sample, err := e.sample(snapshot)
		if err != nil {
			return CounterIncreaseEvaluation{}, fmt.Errorf("malformed %s counter snapshot: %w", counterPhases[i], err)
		}
		samples[i] = sample
	}
	for _, identity := range []struct {
		reason         CounterIncreaseReason
		want, observed string
	}{
		{CounterIncreaseDaemon, baseline.Daemon, observed.Daemon},
		{CounterIncreaseContainer, baseline.ContainerID, observed.ContainerID},
		{CounterIncreaseStart, baseline.StartedAt, observed.StartedAt},
		{CounterIncreaseGroup, baseline.Group, observed.Group},
	} {
		if identity.want != identity.observed {
			r.add(identity.reason, "", identity.want, identity.observed)
		}
	}
	for i, sample := range samples {
		if sample.problem != "" {
			field := e.Field
			if sample.problem == CounterIncreaseRow {
				field = ""
			}
			r.add(sample.problem, field, sample.want, sample.observed+" in the "+counterPhases[i]+" snapshot")
		}
	}
	before, after := samples[0], samples[1]
	if before.found && after.found && before.schema != after.schema {
		r.add(CounterIncreaseSchema, e.Field, before.schema.String(), after.schema.String())
	}
	if len(r.Mismatches) == 0 && after.count < before.count {
		r.add(CounterIncreaseDecreased, e.Field, fmt.Sprintf("at least %d", before.count), strconv.FormatUint(after.count, 10))
	}
	if len(r.Mismatches) > 0 {
		return r, nil
	}
	r.Comparable, r.Increase = true, after.count-before.count
	if r.Increase < e.Minimum {
		reason := CounterIncreaseInsufficient
		if r.Increase == 0 {
			reason = CounterIncreaseNone
		}
		r.add(reason, e.Field, fmt.Sprintf("an increase of at least %d", e.Minimum), fmt.Sprintf("%d (%d -> %d)", r.Increase, before.count, after.count))
	}
	r.Matched = len(r.Mismatches) == 0
	return r, nil
}

var counterPhases = [2]string{"baseline", "later"}

func (r *CounterIncreaseEvaluation) add(reason CounterIncreaseReason, field, want, observed string) {
	r.Mismatches = append(r.Mismatches, CounterIncreaseMismatch{Reason: reason, Field: field, Want: want, Observed: observed})
}

// counterSample is the selected value of one snapshot, or why it supports no
// comparison. found reports that the field exists.
type counterSample struct {
	count          uint64
	schema         counterMeaning
	found          bool
	problem        CounterIncreaseReason
	want, observed string
}

// counterMeaning holds the schema metadata that two samples must share, with
// "unreported" for a nil pointer. A description is free text.
type counterMeaning struct{ kind, metric, value, units string }

func (m counterMeaning) String() string {
	return fmt.Sprintf("type=%s metric=%s value=%s units=%s", m.kind, m.metric, m.value, m.units)
}

// sample selects the one row with exactly the expected labels.
func (e CounterIncrease) sample(s ceph.CounterSnapshot) (counterSample, error) {
	for _, identity := range []string{s.Daemon, s.ContainerID, s.StartedAt, s.Group} {
		if strings.TrimSpace(identity) == "" {
			return counterSample{}, errors.New("no daemon, container, start time or group")
		}
	}
	matches := func(row ceph.CounterRow) bool { return maps.Equal(row.Labels, e.Labels) }
	index := slices.IndexFunc(s.Rows, matches)
	if index < 0 {
		return counterSample{problem: CounterIncreaseRow, want: "labels " + counterLabelsText(e.Labels), observed: fmt.Sprintf("no such row among %d", len(s.Rows))}, nil
	}
	if slices.ContainsFunc(s.Rows[index+1:], matches) {
		return counterSample{}, fmt.Errorf("labels %s are repeated", counterLabelsText(e.Labels))
	}
	value, ok := s.Rows[index].Values[e.Field]
	if !ok {
		return counterSample{problem: CounterIncreaseField, want: "the field", observed: "none"}, nil
	}
	return cumulativeCount(value)
}

// Native perf counter type bits, from src/common/perf_counters_collection.h
// of Ceph.
const (
	counterTypeTime      = 1
	counterTypeU64       = 2
	counterTypeAverage   = 4
	counterTypeCounter   = 8
	counterTypeHistogram = 16
)

// cumulativeCount reads the count that the native type establishes as
// cumulative. A plain integer needs the counter bit, since a gauge has the
// same shape. An average counts its samples without that bit, and Ceph
// reports its metric type as a gauge.
func cumulativeCount(v ceph.CounterValue) (counterSample, error) {
	text := func(s *string) string {
		if s == nil {
			return "unreported"
		}
		return strconv.Quote(*s)
	}
	sample := counterSample{found: true, schema: counterMeaning{kind: "unreported", metric: text(v.Schema.MetricType), value: text(v.Schema.ValueType), units: text(v.Schema.Units)}}
	shapes := 0
	for _, set := range []bool{v.Integer != nil, v.Real != nil, v.Average != nil, v.Histogram != nil} {
		if set {
			shapes++
		}
	}
	if shapes != 1 {
		return counterSample{}, errors.New("the field does not carry exactly one value")
	}
	unusable := func(observed string) (counterSample, error) {
		sample.problem, sample.want, sample.observed = CounterIncreaseSemantics, "a cumulative count", observed
		return sample, nil
	}
	if v.Schema.Type == nil {
		return unusable("no native type")
	}
	bits := *v.Schema.Type
	sample.schema.kind = strconv.FormatUint(bits, 10)
	average, histogram, isTime := bits&counterTypeAverage != 0, bits&counterTypeHistogram != 0, bits&counterTypeTime != 0
	contradicts := isTime == (bits&counterTypeU64 != 0) || average && histogram ||
		(v.Average != nil) != average || (v.Histogram != nil) != histogram ||
		(v.Integer != nil) != (!average && !histogram && !isTime)
	if metric := v.Schema.MetricType; metric != nil {
		contradicts = contradicts || *metric == "counter" && bits&counterTypeCounter == 0 || *metric == "gauge" && bits&counterTypeCounter != 0
	}
	if value := v.Schema.ValueType; value != nil {
		kind := "integer"
		if isTime {
			kind = "real"
		}
		if average {
			kind += "-integer-pair"
		} else if histogram {
			kind += "-2d-histogram"
		}
		contradicts = contradicts || *value != kind
	}
	if contradicts {
		return counterSample{}, fmt.Errorf("the field's value and schema contradict native type %d", bits)
	}
	switch {
	case average:
		sample.count = v.Average.Count
	case v.Integer != nil && bits&counterTypeCounter != 0:
		sample.count = *v.Integer
	case v.Integer != nil:
		return unusable("a gauge")
	case histogram:
		return unusable("a histogram")
	default:
		return unusable("a real number")
	}
	return sample, nil
}

// counterLabelsText writes the labels sorted by name.
func counterLabelsText(labels map[string]string) string {
	parts := make([]string, 0, len(labels))
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		parts = append(parts, fmt.Sprintf("%s=%q", name, labels[name]))
	}
	return "{" + strings.Join(parts, " ") + "}"
}

func cloneCounters(s ceph.CounterSnapshot) ceph.CounterSnapshot {
	s.Rows = slices.Clone(s.Rows)
	for i, row := range s.Rows {
		values := maps.Clone(row.Values)
		for name, v := range values {
			v.Schema.Type, v.Schema.MetricType, v.Schema.ValueType = clonePointer(v.Schema.Type), clonePointer(v.Schema.MetricType), clonePointer(v.Schema.ValueType)
			v.Schema.Units, v.Schema.Description = clonePointer(v.Schema.Units), clonePointer(v.Schema.Description)
			v.Integer, v.Real, v.Average, v.Histogram = clonePointer(v.Integer), clonePointer(v.Real), clonePointer(v.Average), clonePointer(v.Histogram)
			if v.Histogram != nil {
				v.Histogram.Axes, v.Histogram.Values = slices.Clone(v.Histogram.Axes), slices.Clone(v.Histogram.Values)
				for j := range v.Histogram.Values {
					v.Histogram.Values[j] = slices.Clone(v.Histogram.Values[j])
				}
			}
			values[name] = v
		}
		s.Rows[i] = ceph.CounterRow{Labels: maps.Clone(row.Labels), Values: values}
	}
	return s
}

func clonePointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
