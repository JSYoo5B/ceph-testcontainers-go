package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
)

var kernelClients = []Capability{CapabilityKernelRBD, CapabilityKernelCephFS}

func kernelRequest() Request {
	return Request{Capabilities: kernelClients, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}}
}

// kernelOutput is the probe's output for client with each gate in the
// state that states gives it as "state" or "state:cause", observed when it
// gives none. A raw text of the engine rides
// along in an extra field, which must never reach the report.
func kernelOutput(client kernelclient.Client, states map[kernelclient.GateKey]string) string {
	type gate struct {
		Key   kernelclient.GateKey `json:"key"`
		State string               `json:"state"`
		Cause string               `json:"cause"`
		Raw   string               `json:"raw"`
	}
	var gates []gate
	for _, key := range kernelclient.Gates(client) {
		state, cause, _ := strings.Cut(states[key], ":")
		switch state {
		case "":
			state = "observed"
		case "unknown":
			cause = string(kernelclient.CauseUnreadable)
		}
		gates = append(gates, gate{Key: key, State: state, Cause: cause, Raw: "/home/secret-user"})
	}
	data, _ := json.Marshal(map[string]any{"client": client, "gates": gates})
	return string(data)
}

// kernelHelper answers the kernel client probe of the client it was started
// for, by the argv it runs.
func kernelHelper(id string, outputs map[kernelclient.Client]string) *testContainer {
	return &testContainer{id: id, run: func(_ context.Context, argv []string) (supervised.Report, error) {
		for client, output := range outputs {
			if slices.Equal(argv, kernelclient.ProbeCommand(client)) {
				return supervised.Report{Stdout: []byte(output)}, nil
			}
		}
		return supervised.Report{}, errors.New("unexpected argv")
	}}
}

func TestKernelClientVerdicts(t *testing.T) {
	absent := map[kernelclient.GateKey]string{kernelclient.GateRBDBus: "unavailable:absent", kernelclient.GateRBDControl: "not-run"}
	for name, tc := range map[string]struct {
		rbd, cephfs  map[kernelclient.GateKey]string
		wantRBD      State
		wantCephFS   State
		wantError    error
		unavailable  []CheckKey
		unknown      []CheckKey
		notRun       []CheckKey
		reasonPhrase string
	}{
		// A registered driver is a registered driver whether it is built
		// in or a module: the probe reads sysfs and /proc/filesystems only.
		"both registered": {wantRBD: StateObserved, wantCephFS: StateObserved},
		"CephFS only": {rbd: absent, wantRBD: StateUnavailable, wantCephFS: StateObserved,
			unavailable: []CheckKey{CheckKeyKernelRBDDriver}, notRun: []CheckKey{CheckKeyKernelRBDControl}, reasonPhrase: "no rbd driver registered"},
		"RBD only": {cephfs: map[kernelclient.GateKey]string{kernelclient.GateCephFSFilesystem: "unavailable:absent"}, wantRBD: StateObserved, wantCephFS: StateUnavailable,
			unavailable: []CheckKey{CheckKeyKernelCephFSFilesystem}, reasonPhrase: "no ceph filesystem type registered"},
		"neither registered": {rbd: absent, cephfs: map[kernelclient.GateKey]string{kernelclient.GateCephFSFilesystem: "unavailable:absent"}, wantRBD: StateUnavailable, wantCephFS: StateUnavailable,
			unavailable: []CheckKey{CheckKeyKernelRBDDriver, CheckKeyKernelCephFSFilesystem}, notRun: []CheckKey{CheckKeyKernelRBDControl}},
		"rootless": {rbd: map[kernelclient.GateKey]string{kernelclient.GatePrivileges: "unavailable:user-namespace"}, cephfs: map[kernelclient.GateKey]string{kernelclient.GatePrivileges: "unavailable:user-namespace"},
			wantRBD: StateUnavailable, wantCephFS: StateUnavailable, unavailable: []CheckKey{CheckKeyKernelRBDPrivileges, CheckKeyKernelCephFSPrivileges}, reasonPhrase: "user namespace"},
		"no CAP_SYS_ADMIN": {cephfs: map[kernelclient.GateKey]string{kernelclient.GatePrivileges: "unavailable:no-sys-admin"},
			wantRBD: StateObserved, wantCephFS: StateUnavailable, unavailable: []CheckKey{CheckKeyKernelCephFSPrivileges}, reasonPhrase: "CAP_SYS_ADMIN"},
		"read-only control": {rbd: map[kernelclient.GateKey]string{kernelclient.GateRBDControl: "unavailable:read-only"},
			wantRBD: StateUnavailable, wantCephFS: StateObserved, unavailable: []CheckKey{CheckKeyKernelRBDControl}},
		"private /dev": {rbd: map[kernelclient.GateKey]string{kernelclient.GateRBDDevices: "unavailable:not-devtmpfs"},
			wantRBD: StateUnavailable, wantCephFS: StateObserved, unavailable: []CheckKey{CheckKeyKernelRBDDevices}, reasonPhrase: "devtmpfs"},
		// Evidence the probe could not read proves neither absence nor
		// presence, and comes with an error.
		"unreadable filesystems": {cephfs: map[kernelclient.GateKey]string{kernelclient.GateCephFSFilesystem: "unknown"},
			wantRBD: StateObserved, wantCephFS: StateUnknown, wantError: ceph.ErrNativeFailure, unknown: []CheckKey{CheckKeyKernelCephFSFilesystem}},
		"unreadable bus": {rbd: map[kernelclient.GateKey]string{kernelclient.GateRBDBus: "unknown", kernelclient.GateRBDControl: "not-run"},
			wantRBD: StateUnknown, wantCephFS: StateObserved, wantError: ceph.ErrNativeFailure, unknown: []CheckKey{CheckKeyKernelRBDDriver}, notRun: []CheckKey{CheckKeyKernelRBDControl}},
		// An unavailable gate decides the verdict even when another stays
		// unknown.
		"absent and unreadable": {rbd: map[kernelclient.GateKey]string{kernelclient.GateRBDBus: "unavailable:absent", kernelclient.GateRBDControl: "not-run", kernelclient.GatePrivileges: "unknown"},
			wantRBD: StateUnavailable, wantCephFS: StateObserved, wantError: ceph.ErrNativeFailure,
			unavailable: []CheckKey{CheckKeyKernelRBDDriver}, unknown: []CheckKey{CheckKeyKernelRBDPrivileges}, notRun: []CheckKey{CheckKeyKernelRBDControl}},
	} {
		t.Run(name, func(t *testing.T) {
			outputs := map[kernelclient.Client]string{kernelclient.RBD: kernelOutput(kernelclient.RBD, tc.rbd), kernelclient.CephFS: kernelOutput(kernelclient.CephFS, tc.cephfs)}
			rbd, cephfs := kernelHelper("rbd0", outputs), kernelHelper("cephfs0", outputs)
			report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: rbd}, {ctr: cephfs}}}, cephRun()).check(t.Context(), kernelRequest())
			requireShareable(t, report, err)
			if (err == nil) != (tc.wantError == nil) || (tc.wantError != nil && !errors.Is(err, tc.wantError)) {
				t.Fatalf("error %v, want %v", err, tc.wantError)
			}
			if got := [2]State{report.Verdict(CapabilityKernelRBD), report.Verdict(CapabilityKernelCephFS)}; got != [2]State{tc.wantRBD, tc.wantCephFS} {
				t.Fatalf("verdicts %v, want %s and %s\n%s", got, tc.wantRBD, tc.wantCephFS, report)
			}
			want := map[CheckKey]State{CheckKeyEngineInfo: StateObserved, CheckKeyEngineOS: StateObserved}
			for _, key := range append(kernelRBD.keys(), kernelCephFS.keys()...) {
				want[key] = StateObserved
			}
			for state, keys := range map[State][]CheckKey{StateUnavailable: tc.unavailable, StateUnknown: tc.unknown, StateNotRun: tc.notRun} {
				for _, key := range keys {
					want[key] = state
				}
			}
			if got := states(report); !reflect.DeepEqual(got, want) {
				t.Fatalf("states %v\nwant   %v", got, want)
			}
			for _, check := range report.Checks {
				if (check.State == StateUnavailable) != (check.Kind == KindEnvironment) || (check.State == StateUnavailable && check.Guidance == "") {
					t.Errorf("%s: %+v", check.Key, check)
				}
			}
			if tc.reasonPhrase != "" && !strings.Contains(report.String(), tc.reasonPhrase) {
				t.Errorf("text lacks %q:\n%s", tc.reasonPhrase, report)
			}
			if !slices.Equal(helperNames(report), []string{"kernel.rbd.helper", "kernel.cephfs.helper"}) || rbd.terminated != 1 || cephfs.terminated != 1 {
				t.Fatalf("helpers %+v", report.Helpers)
			}
			for _, h := range report.Helpers {
				if !h.Started || !h.Released || h.Cleanup != "" {
					t.Fatalf("helper %+v", h)
				}
			}
		})
	}
}

// The helper's start and its image are judged apart from the kernel: a
// refused privileged configuration is unavailable, an image that cannot run
// the probe and a pull the registry refused are unknown with an image error,
// and none of them judges the kernel checks.
func TestKernelClientHelperAndImage(t *testing.T) {
	missingPython := &supervised.ExitError{Label: "kernel client probe", Code: 127}
	for name, tc := range map[string]struct {
		start      testStart
		run        error
		stdout     string
		code       int
		want       State
		wantError  error
		startState State
		firstState State
	}{
		"refused configuration": {start: testStart{err: errdefs.ErrPermissionDenied}, want: StateUnavailable, startState: StateUnavailable, firstState: StateNotRun},
		"pull refused":          {start: testStart{err: &pullError{errors.New("denied: secret-host.example.internal")}}, want: StateUnknown, wantError: ceph.ErrImageCapability, startState: StateUnknown, firstState: StateNotRun},
		"did not start":         {start: testStart{err: errors.New("start failed: 10.9.8.7")}, want: StateUnknown, wantError: ceph.ErrEnvironmentUnavailable, startState: StateUnknown, firstState: StateNotRun},
		"no python3":            {run: missingPython, want: StateUnknown, wantError: ceph.ErrImageCapability, startState: StateObserved, firstState: StateUnknown},
		"probe failed":          {run: errors.New("exec failed: /home/secret-user"), want: StateUnknown, wantError: ceph.ErrNativeFailure, startState: StateObserved, firstState: StateUnknown},
		"probe exited":          {code: 1, want: StateUnknown, wantError: ceph.ErrNativeFailure, startState: StateObserved, firstState: StateUnknown},
		"invalid output":        {stdout: `{"client":"cephfs","gates":[]}`, want: StateUnknown, wantError: ceph.ErrNativeFailure, startState: StateObserved, firstState: StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			ctr := &testContainer{id: "c0", run: func(context.Context, []string) (supervised.Report, error) {
				return supervised.Report{ExitCode: tc.code, Stdout: []byte(tc.stdout)}, tc.run
			}}
			start := tc.start
			if start.err == nil {
				start.ctr = ctr
			}
			report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{start}}, cephRun()).check(t.Context(),
				Request{Capabilities: []Capability{CapabilityKernelCephFS}, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}})
			requireShareable(t, report, err)
			if (err == nil) != (tc.wantError == nil) || (tc.wantError != nil && !errors.Is(err, tc.wantError)) {
				t.Fatalf("error %v, want %v", err, tc.wantError)
			}
			if got := report.Verdict(CapabilityKernelCephFS); got != tc.want {
				t.Fatalf("verdict %s, want %s\n%s", got, tc.want, report)
			}
			if report.state(CheckKeyKernelCephFSHelperStart) != tc.startState || report.state(CheckKeyKernelCephFSFilesystem) != tc.firstState || report.state(CheckKeyKernelCephFSPrivileges) != StateNotRun {
				t.Fatalf("states %v", states(report))
			}
			if check, _ := report.Lookup(CheckKeyKernelCephFSFilesystem); check.Kind == KindEnvironment {
				t.Fatalf("an image or helper failure judged the kernel: %+v", check)
			}
			if len(report.Helpers) != 1 || !report.Helpers[0].Released || (start.ctr != nil && ctr.terminated != 1) {
				t.Fatalf("helpers %+v", report.Helpers)
			}
		})
	}
}

// A cancelled probe keeps the cause, leaves the kernel unknown and still
// removes the helpers with a live context; a helper whose removal was not
// confirmed is reported with the partial report.
func TestKernelClientCancellationAndCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	rbd := &testContainer{id: "rbd0", run: func(ctx context.Context, _ []string) (supervised.Report, error) {
		cancel()
		return supervised.Report{}, ctx.Err()
	}}
	cephfs := &testContainer{id: "cephfs0", run: reply(kernelOutput(kernelclient.CephFS, nil), 0, ""), terminateErr: errors.New("removal failed: secret-host.example.internal")}
	report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: rbd}, {ctr: cephfs}}}, cephRun()).check(ctx, kernelRequest())
	requireShareable(t, report, err)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, ceph.ErrEnvironmentUnavailable) {
		t.Fatalf("error %v", err)
	}
	if report.Verdict(CapabilityKernelRBD) != StateUnknown || report.state(CheckKeyKernelRBDDriver) != StateUnknown {
		t.Fatalf("cancelled probe:\n%s", report)
	}
	if rbd.terminated != 1 || !rbd.terminateCtxLive || !report.Helpers[0].Released {
		t.Fatalf("helper not removed with a live context: %+v %+v", rbd, report.Helpers)
	}
	if cephfs.terminated != 1 || report.Helpers[1].Released || report.Helpers[1].Cleanup == "" || !strings.Contains(report.String(), "cephfs0") {
		t.Fatalf("unconfirmed removal: %+v\n%s", report.Helpers, report)
	}
}

// Inspection starts nothing and leaves every kernel check not run; a
// non-Linux engine is conclusive without a helper.
func TestKernelClientInspect(t *testing.T) {
	report, err := probeChecker(linuxEngine(), &testProbes{}, cephRun()).check(t.Context(), Request{Capabilities: kernelClients})
	requireShareable(t, report, err)
	if err != nil || len(report.Helpers) != 0 || report.Verdict(CapabilityKernelRBD) != StateUnknown || report.Verdict(CapabilityKernelCephFS) != StateUnknown {
		t.Fatalf("%v\n%s", err, report)
	}
	for _, key := range append(kernelRBD.keys(), kernelCephFS.keys()...) {
		if check, _ := report.Lookup(key); check.State != StateNotRun || check.Reason != "needs a helper level check" {
			t.Errorf("%s: %+v", key, check)
		}
	}
	windows := linuxEngine()
	windows.info.OSType = "windows"
	report, err = probeChecker(windows, &testProbes{}, cephRun()).check(t.Context(), kernelRequest())
	if err != nil || len(report.Helpers) != 0 || report.Verdict(CapabilityKernelRBD) != StateUnavailable || report.Verdict(CapabilityKernelCephFS) != StateUnavailable {
		t.Fatalf("%v\n%s", err, report)
	}
	if _, err := probeChecker(linuxEngine(), &testProbes{}, cephRun()).check(t.Context(), Request{Capabilities: kernelClients, Level: LevelHelper}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a helper level call without Images.Ceph: %v", err)
	}
}

// The text and the JSON of a kernel client report carry the same
// conclusions, and the JSON round-trips to the same verdicts.
func TestKernelClientTextAndJSONAgree(t *testing.T) {
	outputs := map[kernelclient.Client]string{
		kernelclient.RBD:    kernelOutput(kernelclient.RBD, map[kernelclient.GateKey]string{kernelclient.GateRBDBus: "unavailable:absent", kernelclient.GateRBDControl: "not-run"}),
		kernelclient.CephFS: kernelOutput(kernelclient.CephFS, nil),
	}
	report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: kernelHelper("r", outputs)}, {ctr: kernelHelper("c", outputs)}}}, cephRun()).check(t.Context(), kernelRequest())
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Report
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	text := report.String()
	for _, capability := range kernelClients {
		if decoded.Verdict(capability) != report.Verdict(capability) || !strings.Contains(text, string(capability)+": "+string(report.Verdict(capability))) {
			t.Errorf("%s: JSON %s, report %s, text:\n%s", capability, decoded.Verdict(capability), report.Verdict(capability), text)
		}
	}
	if !strings.Contains(text, "kernel.rbd.driver: unavailable (environment)") || !strings.Contains(string(data), `"key":"kernel.rbd.driver","capabilities":["kernel.rbd"],"state":"unavailable","kind":"environment"`) {
		t.Fatalf("text:\n%s\njson: %s", text, data)
	}
}
