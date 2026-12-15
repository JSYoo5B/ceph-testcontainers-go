package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

var (
	// ErrCounterMissing means the requested group has no current rows.
	ErrCounterMissing = errors.New("counter group missing")
	// ErrCounterChanged means the process or the schema's row set changed during collection.
	ErrCounterChanged = errors.New("counter source changed")
	// ErrCounterMalformed means a native response or its schema is inconsistent.
	ErrCounterMalformed = errors.New("invalid native counters")
	// ErrCounterUnsupported means the daemon exposes no distribution for the group.
	ErrCounterUnsupported = errors.New("unsupported native counters")
)

// CounterSnapshot binds one group's schema and values to one container
// incarnation. Compare ContainerID and Process (the container start time)
// before comparing samples. A reset within that process can go undetected.
type CounterSnapshot struct {
	Daemon, ContainerID, Process, Group string
	Rows                                []CounterRow
}

// CounterRow keeps the native label set with the values it identifies.
// Map lookup with the second result distinguishes absent fields from zero.
type CounterRow struct {
	Labels map[string]string
	Values map[string]CounterValue
}

// CounterValue carries exactly one of Integer, Real, Average and Histogram.
// Time values are seconds. Integer units depend on the field.
type CounterValue struct {
	Schema    CounterSchema
	Integer   *uint64
	Real      *float64
	Average   *CounterAverage
	Histogram *CounterHistogram
}

// CounterSchema preserves the native type bits and metadata. Nil means
// unreported, including when the native field has no declared unit.
type CounterSchema struct {
	Type        *uint64 `json:"type"`
	MetricType  *string `json:"metric_type"`
	ValueType   *string `json:"value_type"`
	Units       *string `json:"units"`
	Description *string `json:"description"`
}

// CounterAverage retains avgcount and the exact numeric sum, including
// integer totals above 2^53 and fractional seconds. A zero count has no mean.
type CounterAverage struct {
	Count uint64
	Sum   json.Number
}

// CounterHistogram is a two-dimensional native distribution. Values[i][j]
// uses bucket i of the first axis and bucket j of the second.
type CounterHistogram struct {
	Axes   []CounterAxis `json:"axes"`
	Values [][]uint64    `json:"values"`
}

// CounterAxis describes the native bucket scale in array order.
type CounterAxis struct {
	Name      string `json:"name"`
	Min       int64  `json:"min"`
	QuantSize int64  `json:"quant_size"`
	Buckets   int    `json:"buckets"`
	Scale     string `json:"scale_type"`
}

type counterCommand func(context.Context, ...string) ([]byte, error)

func counterProcess(ctx context.Context, ctr testcontainers.Container) (string, error) {
	if ctr == nil || ctr.GetContainerID() == "" {
		return "", invalidRequest("missing counter container")
	}
	s, err := ctr.State(ctx)
	if err != nil {
		return "", err
	}
	if s == nil || !s.Running || s.StartedAt == "" {
		return "", ErrCounterChanged
	}
	return s.StartedAt, nil
}

func collectCounters(ctx context.Context, ctr testcontainers.Container, daemon, group string, hist bool, run counterCommand) (CounterSnapshot, error) {
	if strings.TrimSpace(group) == "" {
		return CounterSnapshot{}, invalidRequest("empty counter group")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	process, err := counterProcess(ctx, ctr)
	if err != nil {
		return CounterSnapshot{}, err
	}
	containerID := ctr.GetContainerID()
	command := []string{"counter"}
	if hist {
		command = []string{"perf", "histogram"}
	}
	read := func(op string) ([]byte, error) {
		data, err := run(ctx, append(command, op)...)
		if err != nil {
			return nil, fmt.Errorf("%s %s %s: %w", daemon, strings.Join(command, " "), op, err)
		}
		return data, nil
	}
	schema, err := read("schema")
	if err != nil {
		return CounterSnapshot{}, err
	}
	data, err := read("dump")
	if err != nil {
		return CounterSnapshot{}, err
	}
	after, err := counterProcess(ctx, ctr)
	if err != nil {
		return CounterSnapshot{}, err
	}
	if process != after || containerID != ctr.GetContainerID() {
		return CounterSnapshot{}, ErrCounterChanged
	}
	rows, err := decodeCounters(schema, data, group, hist)
	if err != nil {
		return CounterSnapshot{}, fmt.Errorf("%s group %q: %w", daemon, group, err)
	}
	if err := ctx.Err(); err != nil {
		return CounterSnapshot{}, err
	}
	return CounterSnapshot{Daemon: daemon, ContainerID: containerID, Process: process, Group: group, Rows: rows}, nil
}

func (serviceHooks) Counters(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (CounterSnapshot, error) {
	return collectCounters(ctx, ctr, daemon, group, false, run)
}

// Counters reads one labeled counter group and its schema through AdminSocket.
// It requires a current owned OSD and rejects restarts during the read.
//
//purpose:observation
func (d *OSDContainer) Counters(ctx context.Context, group string) (CounterSnapshot, error) {
	if _, err := d.cluster("OSDContainer.Counters"); err != nil {
		return CounterSnapshot{}, err
	}
	kind, id := d.daemonRef()
	return collectCounters(ctx, d.Container, kind+"."+id, group, false, d.AdminSocket)
}

// Counters reads one labeled counter group and its schema through AdminSocket.
// It requires a current owned Monitor and rejects restarts during the read.
//
//purpose:observation
func (d *MonitorContainer) Counters(ctx context.Context, group string) (CounterSnapshot, error) {
	if _, err := d.cluster("MonitorContainer.Counters"); err != nil {
		return CounterSnapshot{}, err
	}
	kind, id := d.daemonRef()
	return collectCounters(ctx, d.Container, kind+"."+id, group, false, d.AdminSocket)
}

// Counters reads one labeled counter group and its schema through AdminSocket.
// It requires a current owned Manager and rejects restarts during the read.
//
//purpose:observation
func (d *ManagerContainer) Counters(ctx context.Context, group string) (CounterSnapshot, error) {
	if _, err := d.cluster("ManagerContainer.Counters"); err != nil {
		return CounterSnapshot{}, err
	}
	kind, id := d.daemonRef()
	return collectCounters(ctx, d.Container, kind+"."+id, group, false, d.AdminSocket)
}

// Histograms reads the native perf histogram schema and distribution
// for group through this OSD's admin socket. A group without histograms
// returns ErrCounterUnsupported.
//
//purpose:observation
func (d *OSDContainer) Histograms(ctx context.Context, group string) (CounterSnapshot, error) {
	if _, err := d.cluster("OSDContainer.Histograms"); err != nil {
		return CounterSnapshot{}, err
	}
	kind, id := d.daemonRef()
	return collectCounters(ctx, d.Container, kind+"."+id, group, true, d.AdminSocket)
}
