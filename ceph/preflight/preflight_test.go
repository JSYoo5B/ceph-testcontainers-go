package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/system"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Synthetic sensitive engine details. No report text, JSON or error may
// carry any of them.
var secrets = []string{"secret-host.example.internal", "/home/secret-user", "s3cr3t-token", "10.9.8.7"}

// testEngine returns fixed engine information: a substitute whose behavior
// is the Info reply below, read where each test sets it.
type testEngine struct {
	apiErr error
	info   system.Info
	err    error
	host   string
	closed bool
}

func (e *testEngine) EffectiveAPI(context.Context) (string, error) { return "1.45", e.apiErr }
func (e *testEngine) Info(context.Context) (system.Info, error)    { return e.info, e.err }
func (e *testEngine) DaemonHost() string                           { return e.host }
func (e *testEngine) Close() error                                 { e.closed = true; return nil }

func linuxEngine() *testEngine {
	return &testEngine{host: "tcp://secret-host.example.internal:2376", info: system.Info{
		Name: "secret-host.example.internal", DockerRootDir: "/home/secret-user/docker",
		HTTPProxy: "http://user:s3cr3t-token@10.9.8.7:3128", Labels: []string{"owner=/home/secret-user"},
		ServerVersion: "29.1.0", OSType: "linux", Architecture: "x86_64", KernelVersion: "6.8.0-90-generic",
		OperatingSystem: "Ubuntu 24.04.3 LTS", CgroupVersion: "2", SecurityOptions: []string{"name=seccomp,profile=builtin", "name=cgroupns"},
	}}
}

// testHelper is the prober and the container of one block I/O helper: Start
// returns startErr, Run returns probe or probeErr, Terminate returns
// terminateErr. It records the image and the calls. A bridge, a second helper
// and any other container call are unexpected and panic.
type testHelper struct {
	prober
	probeContainer
	startErr, probeErr, terminateErr error
	probe                            string
	image                            string
	probed, terminated               int
	terminateCtxLive                 bool
	onProbe                          func()
}

func (h *testHelper) Start(_ context.Context, image string, _ ...testcontainers.ContainerCustomizer) (probeContainer, error) {
	if h.image != "" {
		panic("unexpected second helper")
	}
	h.image = image
	if h.startErr != nil && errdefs.IsNotFound(h.startErr) {
		return nil, h.startErr
	}
	return h, h.startErr
}

func (h *testHelper) ID() string { return "0123456789ab" }

func (h *testHelper) Run(ctx context.Context, _ string, argv ...string) (supervised.Report, error) {
	if !slices.Equal(argv, []string{"python3", "-I", "-c", control.ProbeScript}) {
		panic(fmt.Sprintf("unexpected helper command %v", argv))
	}
	h.probed++
	if h.onProbe != nil {
		h.onProbe()
	}
	if h.probeErr != nil {
		return supervised.Report{}, h.probeErr
	}
	if err := ctx.Err(); err != nil {
		return supervised.Report{}, err
	}
	return supervised.Report{Stdout: []byte(h.probe)}, nil
}

func (h *testHelper) Terminate(ctx context.Context) error {
	h.terminated++
	h.terminateCtxLive = ctx.Err() == nil
	return h.terminateErr
}

func probeOutput(targets ...string) string {
	gates := `[{"key":"tools","state":"observed"},{"key":"drivers","state":"observed"},{"key":"control","state":"observed"},{"key":"targets","state":"observed"}]`
	list, _ := json.Marshal(targets)
	return `{"gates":` + gates + `,"targets":` + string(list) + `}`
}

func helperChecker(engine *testEngine, helper *testHelper) checker {
	return checker{
		engine: func(context.Context) (engineClient, error) { return engine, nil },
		probes: func() prober { return helper },
	}
}

var both = []Capability{CapabilityBlockIODelay, CapabilityBlockIOEIO}

func helperRequest() Request {
	return Request{Capabilities: both, Level: LevelHelper, Images: Images{BlockIO: "registry.example/helper:v1"}}
}

// blockHelper returns the block I/O helper of r, or nil.
func blockHelper(r *Report) *HelperRun {
	for i := range r.Helpers {
		if r.Helpers[i].Name == "blockio.helper" {
			return &r.Helpers[i]
		}
	}
	return nil
}

func states(r *Report) map[CheckKey]State {
	out := map[CheckKey]State{}
	for _, check := range r.Checks {
		out[check.Key] = check.State
	}
	return out
}

// requireShareable fails when the report text, its JSON or err carries a
// synthetic sensitive detail.
func requireShareable(t *testing.T, r *Report, err error) {
	t.Helper()
	data, marshalErr := json.Marshal(r)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	texts := map[string]string{"json": string(data), "text": r.String()}
	if err != nil {
		texts["error"] = err.Error()
	}
	for name, text := range texts {
		for _, secret := range secrets {
			if strings.Contains(text, secret) {
				t.Errorf("%s carries %q:\n%s", name, secret, text)
			}
		}
	}
}

func TestInspectStartsNoHelperAndLeavesHelperChecksNotRun(t *testing.T) {
	engine := linuxEngine()
	c := checker{
		engine: func(context.Context) (engineClient, error) { return engine, nil },
		probes: func() prober { t.Fatal("inspect level started a helper"); return nil },
	}
	report, err := c.check(t.Context(), Request{Capabilities: both})
	if err != nil {
		t.Fatal(err)
	}
	if report.Level != LevelInspect || blockHelper(report) != nil || !engine.closed {
		t.Fatalf("report %+v, engine closed %t", report, engine.closed)
	}
	want := map[CheckKey]State{CheckKeyEngineInfo: StateObserved, CheckKeyEngineOS: StateObserved, CheckKeyBlockIOHelperStart: StateNotRun, CheckKeyBlockIOImageTools: StateNotRun, CheckKeyBlockIODrivers: StateNotRun,
		CheckKeyBlockIOControlAccess: StateNotRun, CheckKeyBlockIOTargetLinear: StateNotRun, CheckKeyBlockIOTargetDelay: StateNotRun, CheckKeyBlockIOTargetError: StateNotRun}
	if got := states(report); !reflect.DeepEqual(got, want) {
		t.Fatalf("states %v, want %v", got, want)
	}
	if check, _ := report.Lookup(CheckKeyBlockIOTargetDelay); check.Reason != "needs a helper level check" {
		t.Fatalf("delay check: %+v", check)
	}
	for capability, want := range map[Capability]State{CapabilityEngine: StateObserved, CapabilityBlockIODelay: StateUnknown, CapabilityBlockIOEIO: StateUnknown} {
		if got := report.Verdict(capability); got != want {
			t.Errorf("%s: %s, want %s", capability, got, want)
		}
	}
	if report.Engine.ServerVersion != "29.1.0" || report.Engine.Transport != "tcp" || *report.Engine.Rootless || report.Engine.Desktop == nil || *report.Engine.Desktop {
		t.Fatalf("engine facts: %+v", report.Engine)
	}
	if text := report.String(); !strings.Contains(text, "desktop no") {
		t.Fatalf("a Linux engine read without error is not reported as no Desktop:\n%s", text)
	}
	if report.Process.OS == "" || report.Process.Architecture == "" {
		t.Fatalf("process platform: %+v", report.Process)
	}
	requireShareable(t, report, err)
}

func TestEngineOnlyRequestChecksTheEngine(t *testing.T) {
	report, err := helperChecker(linuxEngine(), nil).check(t.Context(), Request{Capabilities: []Capability{CapabilityEngine}})
	if err != nil || len(report.Checks) != 1 || report.Verdict(CapabilityEngine) != StateObserved || report.Verdict(CapabilityBlockIODelay) != StateNotRun {
		t.Fatalf("%+v %v", report, err)
	}
}

func TestHelperVerdicts(t *testing.T) {
	gates := func(tools, drivers, control, targets string) string {
		kind := func(state, k string) string {
			if state == "unavailable" || state == "unknown" {
				return k
			}
			return ""
		}
		return fmt.Sprintf(`{"gates":[{"key":"tools","state":%q,"kind":%q,"missing":["blockdev"]},{"key":"drivers","state":%q,"kind":%q},{"key":"control","state":%q,"kind":%q},{"key":"targets","state":%q,"kind":%q,"error":"dmsetup exited 1: /home/secret-user"}],"targets":[]}`,
			tools, kind(tools, "image"), drivers, kind(drivers, "environment"), control, kind(control, "environment"), targets, kind(targets, "environment"))
	}
	for _, tc := range []struct {
		name         string
		helper       testHelper
		delay, eio   State
		checks       map[CheckKey]State
		kind         Kind
		wantErr      error
		wantReleased bool
	}{
		{name: "supported targets", helper: testHelper{probe: probeOutput("striped", "linear", "error", "delay")}, delay: StateObserved, eio: StateObserved, wantReleased: true},
		{name: "delay missing, EIO available", helper: testHelper{probe: probeOutput("linear", "error")}, delay: StateUnavailable, eio: StateObserved,
			checks: map[CheckKey]State{CheckKeyBlockIOTargetDelay: StateUnavailable, CheckKeyBlockIOTargetError: StateObserved}, kind: KindEnvironment, wantReleased: true},
		{name: "common prerequisite missing", helper: testHelper{probe: gates("observed", "unavailable", "not-run", "not-run")}, delay: StateUnavailable, eio: StateUnavailable,
			checks: map[CheckKey]State{CheckKeyBlockIODrivers: StateUnavailable, CheckKeyBlockIOControlAccess: StateNotRun, CheckKeyBlockIOTargetLinear: StateNotRun, CheckKeyBlockIOTargetDelay: StateNotRun}, kind: KindEnvironment, wantReleased: true},
		{name: "image tool missing", helper: testHelper{probe: gates("unavailable", "not-run", "not-run", "not-run")}, delay: StateUnavailable, eio: StateUnavailable,
			checks: map[CheckKey]State{CheckKeyBlockIOImageTools: StateUnavailable, CheckKeyBlockIODrivers: StateNotRun}, kind: KindImage, wantReleased: true},
		{name: "python3 missing", helper: testHelper{probeErr: &supervised.ExitError{Label: "preflight helper", Code: 127}}, delay: StateUnavailable, eio: StateUnavailable,
			checks: map[CheckKey]State{CheckKeyBlockIOHelperStart: StateObserved, CheckKeyBlockIOImageTools: StateUnavailable, CheckKeyBlockIODrivers: StateNotRun}, kind: KindImage, wantReleased: true},
		{name: "targets unreadable", helper: testHelper{probe: gates("observed", "observed", "observed", "unknown")}, delay: StateUnknown, eio: StateUnknown,
			checks: map[CheckKey]State{CheckKeyBlockIOControlAccess: StateObserved, CheckKeyBlockIOTargetLinear: StateUnknown, CheckKeyBlockIOTargetDelay: StateUnknown, CheckKeyBlockIOTargetError: StateUnknown}, wantErr: ceph.ErrNativeFailure, wantReleased: true},
		{name: "helper configuration refused", helper: testHelper{startErr: fmt.Errorf("create container: %w", errdefs.ErrPermissionDenied.WithMessage("authorization denied by plugin for /home/secret-user"))},
			delay: StateUnavailable, eio: StateUnavailable, checks: map[CheckKey]State{CheckKeyBlockIOHelperStart: StateUnavailable, CheckKeyBlockIOImageTools: StateNotRun, CheckKeyBlockIOTargetDelay: StateNotRun}, kind: KindEnvironment, wantReleased: true},
		{name: "registry refused pull", helper: testHelper{startErr: &pullError{errdefs.ErrNotFound.WithMessage("pull access denied")}},
			delay: StateUnknown, eio: StateUnknown, checks: map[CheckKey]State{CheckKeyBlockIOHelperStart: StateUnknown}, wantErr: ceph.ErrImageCapability, wantReleased: true},
		{name: "unclassified create not found", helper: testHelper{startErr: fmt.Errorf("create: %w", errdefs.ErrNotFound.WithMessage("secret-host.example.internal/helper"))},
			delay: StateUnknown, eio: StateUnknown, checks: map[CheckKey]State{CheckKeyBlockIOHelperStart: StateUnknown, CheckKeyBlockIOImageTools: StateNotRun}, wantErr: ceph.ErrEnvironmentUnavailable, wantReleased: true},
		{name: "helper start inconclusive", helper: testHelper{startErr: errors.New("start: exec failed on 10.9.8.7")}, delay: StateUnknown, eio: StateUnknown,
			checks: map[CheckKey]State{CheckKeyBlockIOHelperStart: StateUnknown, CheckKeyBlockIOImageTools: StateNotRun}, wantErr: ceph.ErrEnvironmentUnavailable, wantReleased: true},
		{name: "probe inconclusive", helper: testHelper{probeErr: errors.New("exec: s3cr3t-token")}, delay: StateUnknown, eio: StateUnknown,
			checks: map[CheckKey]State{CheckKeyBlockIOHelperStart: StateObserved, CheckKeyBlockIOImageTools: StateUnknown, CheckKeyBlockIODrivers: StateNotRun}, wantErr: ceph.ErrNativeFailure, wantReleased: true},
		{name: "probe output invalid", helper: testHelper{probe: `{"gates":[]}`}, delay: StateUnknown, eio: StateUnknown,
			checks: map[CheckKey]State{CheckKeyBlockIOImageTools: StateUnknown}, wantErr: ceph.ErrNativeFailure, wantReleased: true},
		{name: "cleanup failure", helper: testHelper{probe: probeOutput("linear", "error", "delay"), terminateErr: errors.New("remove on /home/secret-user failed")},
			delay: StateObserved, eio: StateObserved, wantErr: ceph.ErrEnvironmentUnavailable},
		{name: "already removed", helper: testHelper{probe: probeOutput("linear", "error", "delay"), terminateErr: fmt.Errorf("stop: %w", errdefs.ErrNotFound.WithMessage("no such container"))},
			delay: StateObserved, eio: StateObserved, wantReleased: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			helper := tc.helper
			report, err := helperChecker(linuxEngine(), &helper).check(t.Context(), helperRequest())
			if tc.wantErr == nil && err != nil || tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			}
			if got := report.Verdict(CapabilityBlockIODelay); got != tc.delay {
				t.Errorf("delay verdict %s, want %s\n%s", got, tc.delay, report)
			}
			if got := report.Verdict(CapabilityBlockIOEIO); got != tc.eio {
				t.Errorf("EIO verdict %s, want %s\n%s", got, tc.eio, report)
			}
			if check, ok := report.Lookup(CheckKeyBlockIOHelperStart); ok && check.State == StateUnknown {
				want := ""
				if errors.Is(err, ceph.ErrImageCapability) {
					want = blockPullGuidance
				}
				if check.Guidance != want {
					t.Fatalf("start guidance %q, want %q", check.Guidance, want)
				}
			}
			got := states(report)
			for key, want := range tc.checks {
				if got[key] != want {
					t.Errorf("%s: %s, want %s", key, got[key], want)
				}
				if want == StateUnavailable {
					if check, _ := report.Lookup(key); check.Kind != tc.kind || check.Reason == "" || check.Guidance == "" {
						t.Errorf("%s: %+v, want kind %s with reason and guidance", key, check, tc.kind)
					}
				}
			}
			for key, state := range got {
				if state == "" {
					t.Errorf("%s has no state", key)
				}
			}
			created := 1
			if errdefs.IsNotFound(helper.startErr) {
				created = 0
			}
			if helper.image != "registry.example/helper:v1" || helper.terminated != created || helper.terminateCtxLive != (created == 1) {
				t.Fatalf("helper image %q, terminated %d, live context %t", helper.image, helper.terminated, helper.terminateCtxLive)
			}
			if blockHelper(report) == nil || blockHelper(report).Released != tc.wantReleased || (blockHelper(report).Cleanup != "") == tc.wantReleased {
				t.Fatalf("helper run %+v", blockHelper(report))
			}
			if !tc.wantReleased && blockHelper(report).Cleanup != "the removal of the helper container was not confirmed" {
				t.Fatalf("cleanup text %q", blockHelper(report).Cleanup)
			}
			requireShareable(t, report, err)
		})
	}
}

func TestCancellationKeepsCauseAndStillRemovesHelper(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	helper := &testHelper{probe: probeOutput("linear", "error", "delay"), onProbe: cancel}
	report, err := helperChecker(linuxEngine(), helper).check(ctx, helperRequest())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want context.Canceled", err)
	}
	if report == nil || report.Verdict(CapabilityBlockIODelay) != StateUnknown || report.Verdict(CapabilityBlockIOEIO) != StateUnknown {
		t.Fatalf("partial report:\n%s", report)
	}
	if helper.terminated != 1 || !helper.terminateCtxLive || !blockHelper(report).Released {
		t.Fatalf("helper not removed with a live context: %+v %+v", helper, blockHelper(report))
	}
}

func TestCancelledEngineSelectionKeepsCause(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c := checker{engine: func(ctx context.Context) (engineClient, error) { return nil, ctx.Err() }}
	report, err := c.check(ctx, Request{Capabilities: both})
	if !errors.Is(err, context.Canceled) || report.Verdict(CapabilityEngine) != StateUnknown || report.Verdict(CapabilityBlockIODelay) != StateUnknown {
		t.Fatalf("%v\n%s", err, report)
	}
}

// A real client on a socket that nothing listens on: the connection
// failure is conclusive, and neither the socket path nor the client's
// message leaves the report or the error.
func TestUnreachableEngineIsUnavailable(t *testing.T) {
	socket := "/nonexistent/secret-host.example.internal/docker.sock"
	docker, err := client.New(client.WithHost("unix://" + socket))
	if err != nil {
		t.Fatal(err)
	}
	engine := clientEngine{docker}
	c := checker{engine: func(context.Context) (engineClient, error) { return engine, nil }}
	report, err := c.check(t.Context(), Request{Capabilities: both})
	if err != nil {
		t.Fatal(err)
	}
	check, _ := report.Lookup(CheckKeyEngineInfo)
	if check.State != StateUnavailable || check.Kind != KindEnvironment || report.Verdict(CapabilityBlockIODelay) != StateUnavailable || report.Engine.Transport != "unix" {
		t.Fatalf("%+v\n%s", check, report)
	}
	for _, want := range []string{"tc.host", "DOCKER_HOST", "Changing the Docker CLI context alone does not select"} {
		if !strings.Contains(check.Guidance, want) {
			t.Errorf("engine guidance %q lacks %q", check.Guidance, want)
		}
	}
	if got := states(report); got[CheckKeyEngineOS] != StateNotRun || got[CheckKeyBlockIOTargetDelay] != StateNotRun {
		t.Fatalf("checks after an unreachable engine ran: %v", got)
	}
	requireShareable(t, report, err)
	for _, text := range []string{report.String()} {
		if strings.Contains(text, socket) {
			t.Fatalf("socket path in report: %s", text)
		}
	}
}

// A selection failure that is not a typed connection failure proves
// nothing, even when its text reads like one.
func TestEngineSelectionFailureIsUnknown(t *testing.T) {
	c := checker{engine: func(context.Context) (engineClient, error) {
		return nil, errors.New(`check host "unix:///home/secret-user/docker.sock": connection refused`)
	}}
	report, err := c.check(t.Context(), Request{Capabilities: both})
	if !errors.Is(err, ceph.ErrEnvironmentUnavailable) || report.Verdict(CapabilityEngine) != StateUnknown || report.Verdict(CapabilityBlockIOEIO) != StateUnknown {
		t.Fatalf("%v\n%s", err, report)
	}
	requireShareable(t, report, err)
}

func TestEngineInfoFailureIsUnknown(t *testing.T) {
	engine := linuxEngine()
	engine.err = errors.New("Error response from daemon: secret-host.example.internal: 500")
	report, err := helperChecker(engine, nil).check(t.Context(), Request{Capabilities: both})
	if !errors.Is(err, ceph.ErrEnvironmentUnavailable) || report.Verdict(CapabilityEngine) != StateUnknown || report.Verdict(CapabilityBlockIODelay) != StateUnknown {
		t.Fatalf("%v\n%s", err, report)
	}
	if report.Engine.Desktop != nil || !strings.Contains(report.String(), "desktop unknown") {
		t.Fatalf("an engine whose information was not read has a Desktop fact: %+v\n%s", report.Engine, report)
	}
	requireShareable(t, report, err)
}

func TestNonLinuxEngineIsUnavailableWithoutHelper(t *testing.T) {
	engine := linuxEngine()
	engine.info.OSType = "windows"
	probes := &testProbes{}
	report, err := probeChecker(engine, probes, cephRun()).check(t.Context(), helperRequest())
	if probes.started != 0 {
		t.Fatal("a helper started on a Windows engine")
	}
	if err != nil || report.Verdict(CapabilityBlockIODelay) != StateUnavailable || blockHelper(report) != nil {
		t.Fatalf("%v\n%s", err, report)
	}
}

func TestEngineWithoutOperatingSystemIsUnknownWithError(t *testing.T) {
	engine := linuxEngine()
	engine.info.OSType = ""
	probes := &testProbes{}
	report, err := probeChecker(engine, probes, cephRun()).check(t.Context(), helperRequest())
	if probes.started != 0 {
		t.Fatal("a helper started without a known engine OS")
	}
	if !errors.Is(err, ceph.ErrEnvironmentUnavailable) || report.Verdict(CapabilityBlockIODelay) != StateUnknown || report.Verdict(CapabilityEngine) != StateObserved {
		t.Fatalf("%v\n%s", err, report)
	}
}

func TestEngineFacts(t *testing.T) {
	info := system.Info{OperatingSystem: "Docker Desktop", KernelVersion: "6.6.87.2-microsoft-standard-WSL2", SecurityOptions: []string{"name=rootless", "name=userns"}}
	f := facts(info, "npipe")
	if f.Desktop == nil || !*f.Desktop || f.Backend != "wsl2" || !*f.Rootless || !*f.UserNamespaces || f.Transport != "npipe" {
		t.Fatalf("%+v", f)
	}
	if f := facts(system.Info{}, ""); f.Desktop == nil || *f.Desktop || f.Rootless != nil || f.UserNamespaces != nil {
		t.Fatalf("read information without Docker Desktop or security options: %+v", f)
	}
	for host, want := range map[string]string{"unix:///var/run/docker.sock": "unix", "ssh://user@secret-host.example.internal": "ssh", "tcp://10.9.8.7:2376": "tcp", "fd://": "", "::": ""} {
		if got := transport(host); got != want {
			t.Errorf("%s: %q, want %q", host, got, want)
		}
	}
}

func TestRequestValidation(t *testing.T) {
	for name, request := range map[string]Request{
		"unknown capability":     {Capabilities: []Capability{"blockio.netem"}},
		"duplicate capability":   {Capabilities: []Capability{CapabilityBlockIOEIO, CapabilityBlockIOEIO}},
		"unknown level":          {Level: "active"},
		"helper without image":   {Capabilities: both, Level: LevelHelper},
		"image at inspect level": {Capabilities: both, Images: Images{BlockIO: "helper:v1"}},
		"image without blockio":  {Level: LevelHelper, Images: Images{BlockIO: "helper:v1"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := checker{engine: func(context.Context) (engineClient, error) {
				t.Fatal("an invalid request reached the engine")
				return nil, nil
			}}
			report, err := c.check(t.Context(), request)
			if report != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("%v %v", report, err)
			}
		})
	}
}

func TestReportJSONRoundTrip(t *testing.T) {
	report, err := helperChecker(linuxEngine(), &testHelper{probe: probeOutput("linear", "error")}).check(t.Context(), helperRequest())
	if err != nil {
		t.Fatal(err)
	}
	decoded, data := roundTripReport(t, report)
	for capability, want := range map[Capability]State{
		CapabilityEngine: StateObserved, CapabilityBlockIODelay: StateUnavailable, CapabilityBlockIOEIO: StateObserved,
	} {
		got := decoded.Coverage(Operation{Capability: capability})
		if !got.Requested || !got.Complete || got.Verdict != want || decoded.Verdict(capability) != want || len(got.Gaps) != 0 {
			t.Fatalf("decoded %s: %+v", capability, got)
		}
	}
	if got := decoded.Coverage(Operation{Capability: CapabilityNetworkRate}); got.Requested || got.Complete || got.Verdict != StateNotRun || len(got.Gaps) != 0 {
		t.Fatalf("unrequested capability: %+v", got)
	}
	if strings.Contains(data, `"rbd"`) {
		t.Fatalf("unexpected RBD probe: %s", data)
	}
	for _, want := range []string{`"schema_version":1`, `"state":"unavailable"`, `"key":"blockio.target.delay"`, `"level":"helper"`} {
		if !strings.Contains(data, want) {
			t.Errorf("JSON lacks %s: %s", want, data)
		}
	}
	text := decoded.String()
	for _, want := range []string{"recorded verdicts", "blockio.delay: unavailable", "blockio.eio: observed", "blockio.target.delay: unavailable (environment)", "helper blockio.helper: started true, released true"} {
		if !strings.Contains(text, want) {
			t.Errorf("text lacks %q:\n%s", want, text)
		}
	}
}

func roundTripReport(t *testing.T, report *Report) (*Report, string) {
	t.Helper()
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Report
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&decoded, report) {
		t.Fatalf("decoded %+v\nwant %+v", decoded, report)
	}
	return &decoded, string(data)
}

// Verdict keeps a proven absence apart from an unknown one whatever the
// order of the checks.
func TestVerdictKeepsUnavailableAndUnknownApart(t *testing.T) {
	for _, tc := range []struct {
		states []State
		want   State
	}{
		{[]State{StateObserved, StateObserved}, StateObserved},
		{[]State{StateObserved, StateNotRun}, StateUnknown},
		{[]State{StateUnknown, StateObserved}, StateUnknown},
		{[]State{StateUnknown, StateUnavailable}, StateUnavailable},
		{[]State{StateUnavailable, StateNotRun}, StateUnavailable},
		{[]State{StateNotRun, StateUnknown}, StateUnknown},
	} {
		r := &Report{Capabilities: []Capability{CapabilityBlockIODelay}}
		for i, state := range tc.states {
			r.Checks = append(r.Checks, Check{Key: CheckKey(fmt.Sprint(i)), Capabilities: []Capability{CapabilityBlockIODelay}, State: state})
		}
		if got := r.Verdict(CapabilityBlockIODelay); got != tc.want {
			t.Errorf("%v: %s, want %s", tc.states, got, tc.want)
		}
	}
	if (*Report)(nil).Verdict(CapabilityEngine) != StateNotRun {
		t.Fatal("nil report")
	}
}

// Only a selection whose every candidate failed to connect proves the
// engine unreachable; one candidate that answered keeps it inconclusive.
func TestOnlyConnectionFailures(t *testing.T) {
	docker, err := client.New(client.WithHost("unix:///nonexistent/secret-host.example.internal/docker.sock"))
	if err != nil {
		t.Fatal(err)
	}
	_, refused := docker.Info(t.Context(), client.InfoOptions{})
	if !client.IsErrConnectionFailed(refused) {
		t.Fatalf("not a connection failure: %v", refused)
	}
	answered := errors.New("Error response from daemon: 500")
	candidate := func(err error) error { return fmt.Errorf("check host: docker info: %w", err) }
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"one refused":           {candidate(refused), true},
		"all refused":           {errors.Join(candidate(refused), candidate(refused)), true},
		"refused and answered":  {errors.Join(candidate(refused), candidate(answered)), false},
		"answered":              {candidate(answered), false},
		"wrapped join":          {fmt.Errorf("connect: %w", errors.Join(candidate(refused), candidate(answered))), false},
		"wrapped refused joins": {fmt.Errorf("connect: %w", errors.Join(candidate(refused), candidate(refused))), true},
		"empty join":            {errors.Join(), false},
		"no candidate":          {errors.New("socket not found"), false},
	} {
		if got := onlyConnectionFailures(tc.err); got != tc.want {
			t.Errorf("%s: %t, want %t", name, got, tc.want)
		}
	}
}

// A block I/O helper report lists the expected engine and helper keys in order.
func TestReportedKeysAreExported(t *testing.T) {
	exported := []CheckKey{CheckKeyEngineInfo, CheckKeyEngineOS, CheckKeyBlockIOHelperStart, CheckKeyBlockIOImageTools,
		CheckKeyBlockIODrivers, CheckKeyBlockIOControlAccess, CheckKeyBlockIOTargetLinear, CheckKeyBlockIOTargetDelay, CheckKeyBlockIOTargetError}
	report, err := helperChecker(linuxEngine(), &testHelper{probe: probeOutput("linear", "error", "delay")}).check(t.Context(), helperRequest())
	if err != nil {
		t.Fatal(err)
	}
	var keys []CheckKey
	for _, check := range report.Checks {
		if !slices.Contains(exported, check.Key) {
			t.Errorf("report key %q is not an exported CheckKey", check.Key)
		}
		if !slices.Contains([]Source{SourceEngineInfo, SourceHelperStart, SourceHelperProbe}, check.Source) {
			t.Errorf("%s has source %q", check.Key, check.Source)
		}
		keys = append(keys, check.Key)
	}
	if !slices.Equal(keys, exported) {
		t.Fatalf("report keys %v, want %v", keys, exported)
	}
}

// The helper names a missing tool from the probe's tool list and maps the
// probe's gates by key, so a tool added to the probe and gates in another
// order are reported as the probe concluded.
func TestRecordFollowsTheProbeToolsAndGateKeys(t *testing.T) {
	t.Run("added tool", func(t *testing.T) {
		tools := control.ProbeTools
		control.ProbeTools = append(slices.Clone(tools), "mkfs.xfs")
		t.Cleanup(func() { control.ProbeTools = tools })
		probe := `{"gates":[{"key":"tools","state":"unavailable","kind":"image","missing":["mkfs.xfs"]},{"key":"drivers","state":"not-run"},{"key":"control","state":"not-run"},{"key":"targets","state":"not-run"}],"targets":[]}`
		report, err := helperChecker(linuxEngine(), &testHelper{probe: probe}).check(t.Context(), helperRequest())
		if err != nil {
			t.Fatal(err)
		}
		if check, _ := report.Lookup(CheckKeyBlockIOImageTools); check.State != StateUnavailable || check.Kind != KindImage || check.Reason != "the helper image lacks mkfs.xfs" {
			t.Fatalf("added tool: %+v", check)
		}
	})
	t.Run("reordered gates", func(t *testing.T) {
		report := &Report{Checks: plan([]Capability{CapabilityBlockIODelay, CapabilityBlockIOEIO})}
		probe := control.Probe{Gates: []control.Gate{
			{Key: control.GateTargets, State: control.GateObserved},
			{Key: control.GateControl, State: control.GateUnavailable, Kind: control.GateEnvironment},
			{Key: control.GateTools, State: control.GateObserved},
			{Key: control.GateDrivers, State: control.GateObserved},
		}, Targets: []string{"linear", "error"}}
		if err := record(probe, report); err != nil {
			t.Fatal(err)
		}
		for key, want := range map[CheckKey]State{
			CheckKeyBlockIOImageTools: StateObserved, CheckKeyBlockIODrivers: StateObserved, CheckKeyBlockIOControlAccess: StateUnavailable,
			CheckKeyBlockIOTargetLinear: StateObserved, CheckKeyBlockIOTargetDelay: StateUnavailable, CheckKeyBlockIOTargetError: StateObserved,
		} {
			if check, _ := report.Lookup(key); check.State != want {
				t.Errorf("%s: %+v, want %s", key, check, want)
			}
		}
		if check, _ := report.Lookup(CheckKeyBlockIOControlAccess); check.Kind != KindEnvironment {
			t.Errorf("control access kind: %+v", check)
		}
	})
}

// The helper runs with the block I/O keeper's privileges and host
// configuration: it starts from the request that fault/blockio's keeper
// starts from, and adds only its owner label.
func TestHelperRequestIsTheKeeperConfiguration(t *testing.T) {
	probes := &testProbes{starts: []testStart{{ctr: &testContainer{id: "b", run: reply(probeOutput("linear", "error", "delay"), 0, "")}}}}
	if _, err := probeChecker(linuxEngine(), probes, cephRun()).check(t.Context(), helperRequest()); err != nil {
		t.Fatal(err)
	}
	request := testcontainers.GenericContainerRequest{ContainerRequest: testcontainers.ContainerRequest{Image: probes.images[0]}}
	for _, option := range probes.options[0] {
		if err := option.Customize(&request); err != nil {
			t.Fatal(err)
		}
	}
	shared := control.HelperRequest("registry.example/helper:v1", request.Name)
	if !strings.HasPrefix(request.Name, "tcpre-") || !strings.HasPrefix(request.Labels[ownerLabel], "tcpre-") {
		t.Fatalf("helper identity: %+v", request)
	}
	if request.Image != shared.Image || !slices.Equal(request.Entrypoint, shared.Entrypoint) || !slices.Equal(request.Cmd, shared.Cmd) || request.User != shared.User {
		t.Fatalf("helper request %+v, keeper request %+v", request.ContainerRequest, shared)
	}
	var got, want container.HostConfig
	request.HostConfigModifier(&got)
	shared.HostConfigModifier(&want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("helper host configuration %+v, keeper %+v", got, want)
	}
}

func TestVolumeSubpathNegotiationFailure(t *testing.T) {
	engine := linuxEngine()
	engine.apiErr = errors.New(secrets[0])
	report, err := helperChecker(engine, nil).check(t.Context(), Request{Capabilities: []Capability{CapabilityVolumeSubpath}, Level: LevelHelper})
	requireShareable(t, report, err)
	if !errors.Is(err, ceph.ErrEnvironmentUnavailable) || report.Verdict(CapabilityEngine) != StateObserved || report.Verdict(CapabilityVolumeSubpath) != StateUnknown || report.Engine.ClientAPI != "" || !engine.closed || len(report.Helpers) != 0 {
		t.Fatalf("inconclusive negotiation: %s %v", report, err)
	}
}

// A probe command without a complete result, or that exited nonzero, is a
// failed probe whatever it wrote.
func TestBlockIOProbeNeedsACompleteRun(t *testing.T) {
	valid := []byte(probeOutput("linear", "error", "delay"))
	for name, tc := range map[string]struct {
		run     supervised.Report
		want    State
		wantErr error
	}{
		"timed out": {supervised.Report{TimedOut: true, Stdout: valid}, StateUnknown, context.DeadlineExceeded},
		"truncated": {supervised.Report{StderrTruncated: true, Stdout: valid}, StateUnknown, ceph.ErrNativeFailure},
		"failed":    {supervised.Report{ExitCode: 1, Stdout: valid}, StateUnknown, ceph.ErrNativeFailure},
		"no python": {supervised.Report{ExitCode: 127}, StateUnavailable, nil},
	} {
		t.Run(name, func(t *testing.T) {
			ctr := &testContainer{id: "b", run: func(context.Context, []string) (supervised.Report, error) { return tc.run, nil }}
			report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: ctr}}}, cephRun()).check(t.Context(), helperRequest())
			if check, _ := report.Lookup(CheckKeyBlockIOImageTools); check.State != tc.want || !errors.Is(err, tc.wantErr) || ctr.terminated != 1 {
				t.Fatalf("%+v, err %v, terminated %d", check, err, ctr.terminated)
			}
		})
	}
}

// terminateRecorder is a container whose Terminate only records the stop
// timeout of its options.
type terminateRecorder struct {
	testcontainers.Container
	timeout *time.Duration
}

func (r *terminateRecorder) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	r.timeout = testcontainers.NewTerminateOptions(ctx, opts...).StopTimeout()
	return nil
}

// The idle helpers ignore SIGTERM as PID 1, so their removal must not wait
// for a grace period.
func TestHelperRemovalHasNoGracePeriod(t *testing.T) {
	ctr := &terminateRecorder{}
	if err := (dockerContainer{ctr}).Terminate(t.Context()); err != nil || ctr.timeout == nil || *ctr.timeout != 0 {
		t.Fatalf("stop timeout %v, err %v", ctr.timeout, err)
	}
}
