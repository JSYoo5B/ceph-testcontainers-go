package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

func TestMemoryPressureCompletion(t *testing.T) {
	before := fault.MemoryLimitReading{High: "16777216", Max: "max", SwapMax: "0", Events: map[string]uint64{"high": 7}}
	for _, tc := range []struct {
		name       string
		high       uint64
		allocation memoryAllocation
		missing    bool
		changed    bool
		readErr    error
		want       string
	}{
		{name: "completed allocation with local pressure", high: 8, allocation: memoryAllocation{complete: true}},
		{name: "successful allocation is not pressure", high: 7, allocation: memoryAllocation{complete: true}, want: "without a local high event"},
		{name: "counter regression is not pressure", high: 6, allocation: memoryAllocation{complete: true}, want: "without a local high event"},
		{name: "missing live reading", missing: true, allocation: memoryAllocation{complete: true}, want: "missing live"},
		{name: "failed final read", readErr: errors.New("read failed"), allocation: memoryAllocation{complete: true}, want: "read failed"},
		{name: "foreign limits", high: 8, changed: true, allocation: memoryAllocation{complete: true}, want: "limits changed"},
		{name: "nonzero allocator", high: 8, allocation: memoryAllocation{exit: 1, complete: true}, want: "allocator failed"},
		{name: "incomplete allocator", high: 8, allocation: memoryAllocation{}, want: "allocator failed"},
		{name: "allocator transport error", high: 8, allocation: memoryAllocation{complete: true, err: errors.New("exec failed")}, want: "exec failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan memoryAllocation, 1)
			done <- tc.allocation
			reads := 0
			// Only the native reading is substituted. A ready completion and no tick
			// deterministically exercise the old oracle's failing select branch.
			observation, err := waitMemoryPressure(t.Context(), &before, done, nil, func() (fault.MemoryLimitStatus, error) {
				reads++
				after := before
				after.Events = map[string]uint64{"high": tc.high}
				if tc.changed {
					after.High = "max"
				}
				status := fault.MemoryLimitStatus{Running: true, Kernel: &after}
				if tc.missing {
					status.Kernel = nil
				}
				return status, tc.readErr
			})
			if reads != 1 || observation.allocation == nil || len(done) != 0 {
				t.Fatalf("lost completion/final read: reads=%d observation=%+v queued=%d", reads, observation, len(done))
			}
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v, want %q", err, tc.want)
			}
		})
	}
}

func TestMemoryPressureObservationWindow(t *testing.T) {
	for _, trigger := range []string{"tick", "deadline"} {
		for _, high := range []uint64{7, 8} {
			if trigger == "tick" && high == 7 {
				continue
			}
			t.Run(trigger+"/"+map[uint64]string{7: "no pressure", 8: "pressure"}[high], func(t *testing.T) {
				before := fault.MemoryLimitReading{Events: map[string]uint64{"high": 7}}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				tick := make(chan time.Time, 1)
				if trigger == "deadline" {
					cancel()
				} else {
					tick <- time.Time{}
				}
				done := make(chan memoryAllocation, 1)
				// The pending allocator is left untouched for the caller to join after
				// restoration; the final native read also runs on deadline expiry.
				observation, err := waitMemoryPressure(ctx, &before, done, tick, func() (fault.MemoryLimitStatus, error) {
					after := before
					after.Events = map[string]uint64{"high": high}
					return fault.MemoryLimitStatus{Running: true, Kernel: &after}, nil
				})
				if observation.allocation != nil || observation.status.Kernel == nil {
					t.Fatalf("lost pending allocator or final reading: %+v", observation)
				}
				if high == 8 && err != nil {
					t.Fatal(err)
				}
				if high == 7 && !errors.Is(err, context.Canceled) {
					t.Fatalf("no-pressure error: %v", err)
				}
			})
		}
	}
}

func TestMemoryOOMKill(t *testing.T) {
	reading := func(kills uint64) *fault.MemoryLimitReading {
		return &fault.MemoryLimitReading{Events: map[string]uint64{"oom_kill": kills}}
	}
	for _, tc := range []struct {
		name    string
		outcome fault.MemoryLimitStatus
		ok      bool
	}{
		{"Docker reports the OOM", fault.MemoryLimitStatus{OOMKilled: true, ExitCode: 137, LastKernel: reading(1)}, true},
		{"only the kernel counted the kill", fault.MemoryLimitStatus{ExitCode: 137, LastKernel: reading(2)}, true},
		{"exit 137 without an OOM", fault.MemoryLimitStatus{ExitCode: 137, LastKernel: reading(1)}, false},
		{"exit 137 without a reading", fault.MemoryLimitStatus{ExitCode: 137}, false},
		{"another exit after a kill", fault.MemoryLimitStatus{ExitCode: 1, LastKernel: reading(2)}, false},
		{"the daemon still runs", fault.MemoryLimitStatus{Running: true, Kernel: reading(2), LastKernel: reading(2)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := memoryOOMKill(reading(1), tc.outcome); (err == nil) != tc.ok {
				t.Fatalf("memoryOOMKill = %v, want accepted %t", err, tc.ok)
			}
		})
	}
}
