package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const osdPolicyUUID = "f7e51c0d-b1c5-4b02-9cf3-07e980da36f1"

func TestOSDStatesAndMembershipVerifyOwnedUUID(t *testing.T) {
	ctr := &osdPolicyFixture{osds: []OSDState{{ID: 3, UUID: osdPolicyUUID, Up: true, In: true, Weight: 0.75}}}
	c := osdPolicyCluster(ctr)
	states, err := c.osdStates(t.Context())
	if err != nil || len(states) != 1 || states[0] != ctr.osds[0] {
		t.Fatalf("authoritative owned state: %v %v", states, err)
	}
	if err := osdHandle(t, t.Context(), c, 3).SetIn(t.Context(), false); err != nil || ctr.osds[0].In || ctr.osds[0].Up == false || ctr.osds[0].UUID != osdPolicyUUID {
		t.Fatalf("out changed unrelated native identity/daemon state: %v", err)
	}
	if err := osdHandle(t, t.Context(), c, 3).SetIn(t.Context(), true); err != nil || !ctr.osds[0].In || ctr.osds[0].Weight != 0.75 {
		t.Fatalf("in did not recover original map reweight: %v", err)
	}
	before := len(ctr.calls)
	if err := osdHandle(t, t.Context(), c, 99).SetIn(t.Context(), false); err == nil || len(ctr.calls) != before {
		t.Fatal("a handle that the cluster does not own reached the native membership")
	}
	ctr.osds[0].UUID = "c09ab9b3-3f50-4169-a6a4-4a58ab1c0d6c"
	before = len(ctr.calls)
	if _, err := c.osdStates(t.Context()); err == nil {
		t.Fatal("outside replacement accepted for native state")
	}
	if err := osdHandle(t, t.Context(), c, 3).SetIn(t.Context(), false); err == nil || len(ctr.calls) != before+2 || !ctr.osds[0].In {
		t.Fatal("outside replacement was mutated")
	}
}

func TestOSDMembershipRejectsAbsentAndPostMutationReplacement(t *testing.T) {
	for _, phase := range []string{"before", "after"} {
		ctr := &osdPolicyFixture{osds: []OSDState{{ID: 3, UUID: osdPolicyUUID, Up: true, In: true, Weight: 1}}}
		if phase == "before" {
			ctr.osds = nil
		} else {
			ctr.replaceAfter = true
		}
		c := osdPolicyCluster(ctr)
		if err := osdHandle(t, t.Context(), c, 3).SetIn(t.Context(), false); err == nil {
			t.Fatalf("%s missing/replaced registration accepted", phase)
		}
	}
	ctr := &osdPolicyFixture{osds: []OSDState{{ID: 3, UUID: osdPolicyUUID, Up: true, In: true, Weight: 1}}}
	c := osdPolicyCluster(ctr)
	c.fleet.osdHandles.get(3).nativeUUID = ""
	if err := osdHandle(t, t.Context(), c, 3).SetIn(t.Context(), false); err == nil || len(ctr.calls) != 1 {
		t.Fatal("missing captured UUID adopted from current native state")
	}
	c.fleet.osdHandles.get(3).nativeUUID = osdPolicyUUID
	c.fleet.osdHandles.get(3).purged = true
	if _, err := c.osdStates(t.Context()); err == nil {
		t.Fatal("purged registration treated as active")
	}
}

func TestOSDFlagMalformedDump(t *testing.T) {
	for _, raw := range []string{
		`null`, `{}`,
		`{"epoch":1,"flags":[],"osds":[]}`,
		`{"epoch":1,"flags":"noout,noout","osds":[]}`,
		`{"epoch":1,"flags":"noout,","osds":[]}`,
		osdDumpFor(osdEntry("3", osdPolicyUUID, 1, 2)),
		osdDumpFor(osdEntry("3", osdPolicyUUID, 1, 1), osdEntry("3", osdLifecycleOtherUUID, 1, 1)),
	} {
		ctr := &osdPolicyFixture{raw: raw}
		if _, err := (&Observer{target: osdPolicyCluster(ctr)}).OSDFlags(t.Context()); err == nil {
			t.Fatal("malformed native dump accepted", raw)
		}
	}
}

func TestWaitForPGCleanAllowsOutOSDs(t *testing.T) {
	ctr := &osdPolicyFixture{}
	c := osdPolicyCluster(ctr)
	ctr.status = `{"mgrmap":{"available":true},"osdmap":{"num_osds":4,"num_up_osds":4,"num_in_osds":3},"pgmap":{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":8}]}}`
	if err := observeWaitCluster(c).WaitForPGClean(t.Context()); err != nil {
		t.Fatal("out OSD prevented a PG recovery barrier", err)
	}
}

func TestWaitForPGCleanRejectsClosedOrUnavailableControlImmediately(t *testing.T) {
	ctr := &osdPolicyFixture{status: `{"mgrmap":{"available":true},"pgmap":{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":8}]}}`}
	c := osdPolicyCluster(ctr)
	c.closed = true
	if err := observeWaitCluster(c).WaitForPGClean(t.Context()); err == nil || len(ctr.calls) != 0 {
		t.Fatal("closed cluster accepted or queried readiness")
	}
	c.closed = false
	c.Container = nil
	if err := observeWaitCluster(c).WaitForPGClean(t.Context()); err == nil || len(ctr.calls) != 0 {
		t.Fatal("missing control container waited for readiness")
	}
}

func osdPolicyCluster(ctr *osdPolicyFixture) *Container {
	return &Container{Container: ctr, settings: options{startupTimeout: time.Second}, fleet: osdFleetState{osdHandles: osdRegistry{owned: map[int]*OSDContainer{3: {ID: 3, Container: ctr, nativeUUID: osdPolicyUUID}}}}}
}

type osdPolicyFixture struct {
	testcontainers.Container
	flags                  []string
	osds                   []OSDState
	calls                  [][]string
	raw, status, failAfter string
	replaceAfter           bool
	oldWeight              float64
}

func (ctr *osdPolicyFixture) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	args = slices.Clone(args[3:])
	ctr.calls = append(ctr.calls, args)
	output, code := "", 0
	if slices.Equal(args, []string{"osd", "dump", "--format", "json"}) {
		rows := make([]map[string]any, 0, len(ctr.osds))
		for _, osd := range ctr.osds {
			up, in := 0, 0
			if osd.Up {
				up = 1
			}
			if osd.In {
				in = 1
			}
			rows = append(rows, map[string]any{"osd": osd.ID, "uuid": osd.UUID, "up": up, "in": in, "weight": osd.Weight})
		}
		raw, _ := json.Marshal(map[string]any{"epoch": 1, "flags": strings.Join(ctr.flags, ","), "osds": rows})
		output = string(raw)
		if ctr.raw != "" {
			output = ctr.raw
		}
	} else if slices.Equal(args, []string{"status", "--format", "json"}) {
		output = ctr.status
	} else if len(args) == 3 && args[0] == "osd" && (args[1] == "set" || args[1] == "unset") {
		ctr.flags = slices.DeleteFunc(ctr.flags, func(flag string) bool { return flag == args[2] })
		if args[1] == "set" {
			ctr.flags = append(ctr.flags, args[2])
		}
		if ctr.failAfter == args[1] {
			code, output = 1, "uncertain native reply"
		}
	} else if len(args) == 3 && args[0] == "osd" && (args[1] == "in" || args[1] == "out") {
		id, _ := strconv.Atoi(args[2])
		for i := range ctr.osds {
			if ctr.osds[i].ID != id {
				continue
			}
			ctr.osds[i].In = args[1] == "in"
			if args[1] == "out" {
				ctr.oldWeight, ctr.osds[i].Weight = ctr.osds[i].Weight, 0
			} else {
				ctr.osds[i].Weight = ctr.oldWeight
			}
			if ctr.replaceAfter {
				ctr.osds[i].UUID = "c09ab9b3-3f50-4169-a6a4-4a58ab1c0d6c"
			}
		}
	} else {
		return 0, nil, fmt.Errorf("unexpected command %v: %w", args, errors.New("test fixture"))
	}
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	binary.BigEndian.PutUint32(header[4:], uint32(len(output)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.WriteString(output)
	return code, &stream, nil
}

// TestWaitForCleanAndWaitForPGCleanJudgeOnePGReportAlike runs one status
// through both waits; with every OSD up and in they differ only in the OSD
// condition, so each report gets the same verdict and reason from both. The
// time is synthetic, so a wait always judges the status before its limit.
func TestWaitForCleanAndWaitForPGCleanJudgeOnePGReportAlike(t *testing.T) {
	for _, tc := range []struct {
		name, pgmap string
		reason      string // empty for a clean report
	}{
		{"clean", `{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":8}]}`, ""},
		{"zero-count row", `{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":8},{"state_name":"active+clean","count":0}]}`, "counts 0 PGs as active+clean"},
		{"negative-count row", `{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":9},{"state_name":"active+clean","count":-1}]}`, "counts -1 PGs as active+clean"},
		{"short count", `{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":7}]}`, "counts 7 of 8 PGs as active+clean"},
		{"remapped", `{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean+remapped","count":8}]}`, "counts 8 PGs as active+clean+remapped"},
		{"no PGs", `{"num_pgs":0}`, "has no PGs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctr := &osdPolicyFixture{status: `{"mgrmap":{"available":true},"osdmap":{"num_osds":1,"num_up_osds":1,"num_in_osds":1},"pgmap":` + tc.pgmap + `}`}
			c := osdPolicyCluster(ctr)
			for name, wait := range map[string]func(context.Context) error{
				"WaitForClean": observeWaitCluster(c).WaitForClean, "WaitForPGClean": observeWaitCluster(c).WaitForPGClean,
			} {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
					defer cancel()
					err := wait(ctx)
					if tc.reason == "" && err != nil {
						t.Errorf("%s of a clean report: %v", name, err)
					}
					if tc.reason != "" && (!errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), tc.reason)) {
						t.Errorf("%s: err = %v, want the deadline and %q", name, err, tc.reason)
					}
				})
			}
		})
	}
}

func TestOSDFlagsReportsFlagsOutsideTheConstantSet(t *testing.T) {
	ctr := &osdPolicyFixture{flags: []string{"sortbitwise", "noout", "purged_snapdirs", "pglog_hardlimit"}}
	c := osdPolicyCluster(ctr)
	flags, err := (&Observer{target: c}).OSDFlags(t.Context())
	want := []OSDFlag{"noout", "pglog_hardlimit", "purged_snapdirs", "sortbitwise"}
	if err != nil || !slices.Equal(flags, want) {
		t.Fatalf("flags %q, want %q: %v", flags, want, err)
	}
	if !slices.Contains(flags, OSDFlagNoOut) {
		t.Fatal("a reported flag does not compare equal to its constant")
	}
	flags[0] = "changed"
	again, err := (&Observer{target: c}).OSDFlags(t.Context())
	if err != nil || !slices.Equal(again, want) {
		t.Fatalf("returned flags alias cluster state: %q %v", again, err)
	}
	empty := osdPolicyCluster(&osdPolicyFixture{})
	if flags, err := (&Observer{target: empty}).OSDFlags(t.Context()); err != nil || len(flags) != 0 {
		t.Fatalf("no flags: %q %v", flags, err)
	}
	failing := osdPolicyCluster(&osdPolicyFixture{raw: `null`})
	if flags, err := (&Observer{target: failing}).OSDFlags(t.Context()); err == nil || flags != nil {
		t.Fatalf("malformed dump returned flags %q with err %v", flags, err)
	}
}
