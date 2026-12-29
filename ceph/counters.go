package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

var (
	// ErrCounterMissing means the requested group has no current rows.
	ErrCounterMissing = errors.New("counter group missing")
	// ErrSampleChanged means the source of a sample changed between the reads
	// that bracket it: the sampled daemon process (its container ID or start
	// time), the row set of a counter schema, the rank, session or replay
	// assignment that the read selected, or the OSDMap epoch or OSD identity
	// of a CRUSH hierarchy read. A daemon that stops during the read is a
	// change too. A new sample can succeed.
	ErrSampleChanged = errors.New("sample source changed")
	// ErrCounterMalformed means a native response or its schema is inconsistent.
	ErrCounterMalformed = errors.New("invalid native counters")
	// ErrCounterUnsupported means the daemon exposes no distribution for the group.
	ErrCounterUnsupported = errors.New("unsupported native counters")
)

// errDaemonNotRunning is the cause of the ErrInvalidRequest refusal of a
// daemon whose container is not running, is paused or restarting, or reports
// no start time when a sample starts.
var errDaemonNotRunning = errors.New("daemon is not running")

// runningStartTime returns the start time of the running process that state
// describes, or the refusal of a daemon that is not running.
func runningStartTime(state *container.State) (string, error) {
	if state == nil || !state.Running || state.Paused || state.Restarting || state.StartedAt == "" {
		return "", newInvalid(errDaemonNotRunning)
	}
	return state.StartedAt, nil
}

// CounterSnapshot binds one group's schema and values to one daemon process.
// ContainerID and StartedAt (the container start time that Docker reports)
// identify that process. Compare both before comparing samples. A reset
// within that process can go undetected.
type CounterSnapshot struct {
	Daemon, ContainerID, StartedAt, Group string
	Rows                                  []CounterRow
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
	Type        *uint64
	MetricType  *string
	ValueType   *string
	Units       *string
	Description *string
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
	Axes   []CounterAxis
	Values [][]uint64
}

// CounterAxis describes the native bucket scale in array order.
type CounterAxis struct {
	Name      string
	Min       int64
	QuantSize int64
	Buckets   int
	Scale     string
}

type counterCommand func(context.Context, ...string) ([]byte, error)

// counterProcess returns the start time of ctr's running process, or the
// refusal of a daemon that is not running.
func counterProcess(ctx context.Context, ctr testcontainers.Container) (string, error) {
	if ctr == nil || ctr.GetContainerID() == "" {
		return "", invalidRequest("missing counter container")
	}
	s, err := ctr.State(ctx)
	if err != nil {
		return "", classifyDocker(ctx, err)
	}
	return runningStartTime(s)
}

func collectCounters(ctx context.Context, ctr testcontainers.Container, daemon, group string, hist bool, run counterCommand) (CounterSnapshot, error) {
	format := labeledCounters
	if hist {
		format = histogramCounters
	}
	return collectCounterFormat(ctx, ctr, daemon, group, format, run)
}

func collectCounterFormat(ctx context.Context, ctr testcontainers.Container, daemon, group string, format counterFormat, run counterCommand) (CounterSnapshot, error) {
	if strings.TrimSpace(group) == "" {
		return CounterSnapshot{}, invalidRequest("empty counter group")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	startedAt, err := counterProcess(ctx, ctr)
	if err != nil {
		return CounterSnapshot{}, err
	}
	containerID := ctr.GetContainerID()
	command := []string{"counter"}
	if format == namedCounters {
		command = []string{"perf"}
	}
	if format == histogramCounters {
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
	var failure *NativeFailure
	if format == labeledCounters && errors.As(err, &failure) && failure.Program == "ceph" && failure.ExitCode == 22 && strings.Contains(failure.Reason, "no valid command found") {
		// A generic group read lacks the destination image identity. Use
		// groups whose unlabelled meaning is known for this daemon.
		kind, _, _ := strings.Cut(daemon, ".")
		switch {
		case kind == "rbd-mirror" && (group == "rbd_mirror_snapshot_image" || group == "rbd_mirror_journal_image"):
			return CounterSnapshot{}, &OperationError{Kind: ErrNotImplemented, Op: "read counters", Target: daemon, Capability: "legacy per-image counter lookup for " + group}
		case kind == "cephfs-mirror" && (group == "cephfs_mirror" || group == "cephfs_mirror_mirrored_filesystems" || group == "cephfs_mirror_peers"):
			// A cephfs-mirror without the command registers none of these
			// counters, so perf dump has no values for them either.
			return CounterSnapshot{}, &OperationError{Kind: ErrUnsupported, Op: "read counters", Target: daemon, Capability: "counter group " + group,
				Err: errors.New("the daemon has no counter schema command and does not keep " + group + " counters")}
		case kind == "mds" && group != "mds_server":
			return CounterSnapshot{}, &OperationError{Kind: ErrNotImplemented, Op: "read counters", Target: daemon, Capability: "legacy MDS counter lookup for " + group}
		case kind == "mds" && group == "mds_server",
			(kind == "mon" || kind == "mgr" || kind == "osd") && group == "cct",
			kind == "rgw" && group == "rgw",
			kind == "rbd-mirror" && (group == "rbd_mirror" || group == "rbd_mirror_snapshot"):
			format = flatCounters
			command = []string{"perf"}
			schema, err = read("schema")
		}
	}
	if err != nil {
		return CounterSnapshot{}, err
	}
	data, err := read("dump")
	if err != nil {
		return CounterSnapshot{}, err
	}
	after, err := counterProcess(ctx, ctr)
	if errors.Is(err, ErrInvalidRequest) || err == nil && (startedAt != after || containerID != ctr.GetContainerID()) {
		return CounterSnapshot{}, fmt.Errorf("%s process changed during the counter read: %w", daemon, ErrSampleChanged)
	}
	if err != nil {
		return CounterSnapshot{}, err
	}
	rows, err := decodeCounterPair(schema, data, group, format)
	if err != nil {
		return CounterSnapshot{}, fmt.Errorf("%s group %q: %w", daemon, group, err)
	}
	if err := ctx.Err(); err != nil {
		return CounterSnapshot{}, err
	}
	return CounterSnapshot{Daemon: daemon, ContainerID: containerID, StartedAt: startedAt, Group: group, Rows: rows}, nil
}

// Counters reads one counter group and its schema through AdminSocket.
// If the daemon lacks counter schema, cct uses an unlabelled perf row.
// It requires a current owned OSD. A daemon that is not running when the
// read starts is refused with ErrInvalidRequest, and a restart or stop during
// the read returns ErrSampleChanged.
//
//purpose:observation
func (d *OSDContainer) Counters(ctx context.Context, group string) (CounterSnapshot, error) {
	if _, err := d.cluster("OSDContainer.Counters"); err != nil {
		return CounterSnapshot{}, err
	}
	kind, id := d.daemonRef()
	return collectCounters(ctx, d.Container, kind+"."+id, group, false, d.AdminSocket)
}

// Counters reads one counter group and its schema through AdminSocket.
// If the daemon lacks counter schema, cct uses an unlabelled perf row.
// It requires a current owned Monitor. A daemon that is not running when the
// read starts is refused with ErrInvalidRequest, and a restart or stop during
// the read returns ErrSampleChanged.
//
//purpose:observation
func (d *MonitorContainer) Counters(ctx context.Context, group string) (CounterSnapshot, error) {
	if _, err := d.cluster("MonitorContainer.Counters"); err != nil {
		return CounterSnapshot{}, err
	}
	kind, id := d.daemonRef()
	return collectCounters(ctx, d.Container, kind+"."+id, group, false, d.AdminSocket)
}

// Counters reads one counter group and its schema through AdminSocket.
// If the daemon lacks counter schema, cct uses an unlabelled perf row.
// It requires a current owned Manager. A daemon that is not running when the
// read starts is refused with ErrInvalidRequest, and a restart or stop during
// the read returns ErrSampleChanged.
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
