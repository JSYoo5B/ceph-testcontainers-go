// Package cpulimit holds what fault.ApplyCPULimit and ceph/preflight share
// about a container's CPU bandwidth: the engine information that a limit
// needs, the cgroup files read inside the container and their decoding.
package cpulimit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
)

// Environment is an error that belongs to ceph.ErrEnvironmentUnavailable.
func Environment(format string, args ...any) error {
	return nshelper.Category(fmt.Sprintf(format, args...), ceph.ErrEnvironmentUnavailable)
}

// CgroupRefusal refuses an engine whose reported cgroup version is not 2.
func CgroupRefusal(version string) error {
	if version != "2" {
		return Environment("a CPU limit needs cgroup v2; the engine reports cgroup version %q", version)
	}
	return nil
}

// QuotaRefusal refuses an engine that reports no CFS bandwidth control.
func QuotaRefusal(cfsQuota bool) error {
	if !cfsQuota {
		return Environment("the engine's kernel has no CFS bandwidth control")
	}
	return nil
}

// filesArgv prints the cgroup membership of the container's init and of the
// reader itself, then the bandwidth setting and statistics of the cgroup at
// the root of the container's cgroup namespace.
var filesArgv = []string{"cat", "/proc/1/cgroup", "/proc/self/cgroup", "/sys/fs/cgroup/cpu.max", "/sys/fs/cgroup/cpu.stat"}

// filesLimit bounds the output read from the container.
const filesLimit = 64 << 10

// Read runs filesArgv in ctr. Files that cat cannot read are an Environment
// error.
func Read(ctx context.Context, ctr testcontainers.Container) ([]byte, error) {
	code, reader, err := ctr.Exec(ctx, filesArgv)
	if err != nil {
		return nil, fmt.Errorf("read the target's CPU cgroup files: %w", err)
	}
	var stdout, stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, io.LimitReader(reader, filesLimit)); err != nil {
		return nil, fmt.Errorf("read the target's CPU cgroup files: %w", err)
	}
	if code != 0 {
		return nil, Environment("the target's cgroup v2 CPU files are unreadable: cat exited %d: %.256s", code, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// Max is a cpu.max reading in microseconds.
type Max struct {
	Unlimited     bool
	Quota, Period int64
}

func (m Max) String() string {
	if m.Unlimited {
		return fmt.Sprintf("max %d", m.Period)
	}
	return fmt.Sprintf("%d %d", m.Quota, m.Period)
}

// Stat is the CFS bandwidth statistics of cpu.stat: nr_periods,
// nr_throttled and throttled_usec.
type Stat struct {
	Periods, Throttled, ThrottledUsec int64
}

// Parse decodes the output of filesArgv. Both cgroup lines must name the
// root of a cgroup v2 namespace: the init process and the reader then share
// the container's own cgroup, whose files follow. A container outside a
// namespace of its own and a cpu.stat without the bandwidth statistics are
// Environment errors; other malformed output is an error of neither kind.
func Parse(data []byte) (Max, Stat, error) {
	text := string(data)
	if !strings.HasSuffix(text, "\n") {
		return Max{}, Stat{}, errors.New("the target's CPU cgroup files are truncated")
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) < 3 || lines[0] != "0::/" || lines[1] != "0::/" {
		return Max{}, Stat{}, Environment("the target does not run in a cgroup v2 namespace of its own")
	}
	limit, err := parseMax(lines[2])
	if err != nil {
		return Max{}, Stat{}, err
	}
	stat := map[string]int64{}
	for _, line := range lines[3:] {
		key, value, ok := strings.Cut(line, " ")
		n, err := strconv.ParseInt(value, 10, 64)
		if _, seen := stat[key]; !ok || err != nil || n < 0 || seen {
			return Max{}, Stat{}, fmt.Errorf("cpu.stat line %q is malformed", line)
		}
		stat[key] = n
	}
	for _, key := range []string{"nr_periods", "nr_throttled", "throttled_usec"} {
		if _, ok := stat[key]; !ok {
			return Max{}, Stat{}, Environment("the target's cpu.stat has no %s: CFS bandwidth statistics are unavailable", key)
		}
	}
	return limit, Stat{Periods: stat["nr_periods"], Throttled: stat["nr_throttled"], ThrottledUsec: stat["throttled_usec"]}, nil
}

// parseMax decodes "<quota|max> <period>".
func parseMax(line string) (Max, error) {
	fields := strings.Fields(line)
	if len(fields) != 2 {
		return Max{}, fmt.Errorf("cpu.max %q is malformed", line)
	}
	period, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || period <= 0 {
		return Max{}, fmt.Errorf("cpu.max %q has no period", line)
	}
	if fields[0] == "max" {
		return Max{Unlimited: true, Period: period}, nil
	}
	quota, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil || quota <= 0 {
		return Max{}, fmt.Errorf("cpu.max %q has no quota", line)
	}
	return Max{Quota: quota, Period: period}, nil
}
