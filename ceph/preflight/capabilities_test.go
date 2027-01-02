package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cpulimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdcache"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// testProbes replays the helper containers and the bridge of one Observe
// call: each Start takes the next of starts and records its arguments.
type testProbes struct {
	provideErr error
	starts     []testStart
	bridge     *testBridge
	bridgeErr  error
	started    int
	images     []string
	options    [][]testcontainers.ContainerCustomizer
}

type testStart struct {
	ctr *testContainer
	err error
}

func (p *testProbes) Provide(_ context.Context, image string) error {
	p.images = append(p.images, image)
	return p.provideErr
}

func (p *testProbes) Start(_ context.Context, image string, opts ...testcontainers.ContainerCustomizer) (probeContainer, error) {
	if p.started >= len(p.starts) {
		return nil, errors.New("unexpected helper start")
	}
	start := p.starts[p.started]
	p.started++
	p.images = append(p.images, image)
	p.options = append(p.options, opts)
	if start.ctr == nil {
		return nil, start.err
	}
	return start.ctr, start.err
}

func (p *testProbes) Bridge(context.Context) (probeBridge, error) {
	if p.bridge == nil {
		return nil, p.bridgeErr
	}
	return p.bridge, p.bridgeErr
}

// testContainer answers the probe commands with run, exec and cpu, and
// records its removal.
type testContainer struct {
	missingSandbox   bool
	inspectErr       error
	id               string
	run, exec        func(ctx context.Context, argv []string) (supervised.Report, error)
	cpu              []byte
	cpuErr           error
	terminateErr     error
	terminated       int
	terminateCtxLive bool
}

func (c *testContainer) HasSandbox(context.Context) (bool, error) {
	return !c.missingSandbox, c.inspectErr
}

func (c *testContainer) ID() string { return c.id }

func (c *testContainer) Run(ctx context.Context, _ string, argv ...string) (supervised.Report, error) {
	return c.run(ctx, argv)
}

// Exec answers with exec; without one every command succeeds silently.
func (c *testContainer) Exec(ctx context.Context, argv ...string) (supervised.Report, error) {
	if c.exec == nil {
		return supervised.Report{}, nil
	}
	return c.exec(ctx, argv)
}

func (c *testContainer) CPUFiles(context.Context) ([]byte, error) { return c.cpu, c.cpuErr }

func (c *testContainer) Terminate(ctx context.Context) error {
	c.terminated++
	c.terminateCtxLive = ctx.Err() == nil
	return c.terminateErr
}

type testBridge struct {
	removed   int
	removeErr error
}

func (b *testBridge) ID() string { return "bridge0123" }

func (b *testBridge) Attach() testcontainers.ContainerCustomizer {
	return testcontainers.WithLabels(nil)
}

func (b *testBridge) Remove(context.Context) error { b.removed++; return b.removeErr }

// testRun is ceph's registered checks with the host-network reservation and
// banner probe replaced.
type testRun struct {
	runChecks
	reserve func(ctx context.Context) (int, string, func(context.Context) error, error)
	probe   func(ctx context.Context, address string, port int) error
	address string
}

func (r *testRun) ReserveHostPort(ctx context.Context, _, address, _ string, _ time.Duration, _ ...testcontainers.ContainerCustomizer) (int, string, func(context.Context) error, error) {
	r.address = address
	return r.reserve(ctx)
}

func (r *testRun) ProbeHostBanner(ctx context.Context, address string, port int, _ string) error {
	return r.probe(ctx, address, port)
}

func cephRun() runChecks { return hookreg.Preflight.(runChecks) }

func probeChecker(engine *testEngine, probes *testProbes, run runChecks) checker {
	return checker{
		engine: func(context.Context) (engineClient, error) { return engine, nil },
		probes: func() prober { return probes },
		run:    func() runChecks { return run },
	}
}

func cpuEngineInfo() *testEngine {
	engine := linuxEngine()
	engine.info.CPUCfsQuota = true
	engine.info.Driver = "overlay2"
	return engine
}

func reply(stdout string, code int, stderr string) func(context.Context, []string) (supervised.Report, error) {
	return func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{ExitCode: code, Stdout: []byte(stdout), Stderr: []byte(stderr)}, nil
	}
}

// netemReport is a preflight report of netem.Script on which every part of
// the check succeeds, changed by change.
func netemReport(change func(map[string]any)) string {
	report := map[string]any{
		"namespace": "net:[4026532999]", "net_admin": true, "missing": []string{}, "broken": []string{},
		"add": []any{0, ""}, "shown": `[{"kind":"netem","handle":"c7e1:","root":true}]`, "delete": []any{0, ""},
		"rate": []any{0, ""}, "rate_shown": `[{"kind":"netem","handle":"c7e3:","options":{"rate":{"rate":125000},"limit":100}}]`, "rate_delete": []any{0, ""},
		"faults": []any{0, ""}, "faults_delete": []any{0, ""},
		"faults_shown": `[{"kind":"netem","handle":"c7e4:","options":{"reorder":{"reorder":0.25,"correlation":0.5},"duplicate":{"duplicate":0.03,"correlation":0.1},"corrupt":{"corrupt":0.02,"correlation":0.05},"gap":1}}]`,
		"prio":         []any{0, ""}, "u32": []any{0, ""}, "u32_shown": `[{"kind":"u32","options":{"flowid":"c7e2:3"}}]`, "prio_delete": []any{0, ""},
	}
	if change != nil {
		change(report)
	}
	data, _ := json.Marshal(report)
	return string(data)
}

func decodeNetem(t *testing.T, text string) netem.Report {
	t.Helper()
	var report netem.Report
	if err := json.Unmarshal([]byte(text), &report); err != nil {
		t.Fatal(err)
	}
	return report
}

var allNetwork = []Capability{CapabilityNetworkNetem, CapabilityNetworkRate, CapabilityNetworkPacketFaults, CapabilityNetworkPeers}

// Every outcome of netem.Preflight.Check, the check that the network
// profile operations run before installing anything, maps to one state, and
// a check is unavailable exactly when the operation's error is
// ceph.ErrEnvironmentUnavailable.
func TestNetworkStateFollowsThePreflightCheck(t *testing.T) {
	all := netem.Preflight{Rate: true, Faults: networkFaults, Peers: true}
	for name, tc := range map[string]struct {
		change func(map[string]any)
		want   map[CheckKey]State
		kind   error
	}{
		"supported": {nil, map[CheckKey]State{CheckKeyNetworkNetAdmin: StateObserved, CheckKeyNetworkNetem: StateObserved,
			CheckKeyNetworkRate: StateObserved, CheckKeyNetworkPacketFaults: StateObserved, CheckKeyNetworkPeers: StateObserved}, nil},
		"no NET_ADMIN": {func(r map[string]any) { r["net_admin"] = false },
			map[CheckKey]State{CheckKeyNetworkNetAdmin: StateUnavailable, CheckKeyNetworkNetem: StateNotRun, CheckKeyNetworkRate: StateNotRun}, ceph.ErrEnvironmentUnavailable},
		"tc refused": {func(r map[string]any) { r["add"] = []any{2, "RTNETLINK answers: Operation not permitted"} },
			map[CheckKey]State{CheckKeyNetworkNetAdmin: StateUnavailable, CheckKeyNetworkNetem: StateNotRun}, ceph.ErrEnvironmentUnavailable},
		"no sch_netem": {func(r map[string]any) { r["add"] = []any{2, "Error: Specified qdisc kind is unknown."} },
			map[CheckKey]State{CheckKeyNetworkNetAdmin: StateObserved, CheckKeyNetworkNetem: StateUnavailable, CheckKeyNetworkPeers: StateNotRun}, ceph.ErrEnvironmentUnavailable},
		"image without tc": {func(r map[string]any) { r["missing"] = []string{"tc"} },
			map[CheckKey]State{CheckKeyNetworkNetAdmin: StateUnknown, CheckKeyNetworkNetem: StateUnknown, CheckKeyNetworkRate: StateNotRun}, ceph.ErrImageCapability},
		"tc failed": {func(r map[string]any) { r["add"] = []any{1, "Error: something else"} },
			map[CheckKey]State{CheckKeyNetworkNetAdmin: StateObserved, CheckKeyNetworkNetem: StateUnknown}, ceph.ErrNativeFailure},
		"rate refused": {func(r map[string]any) { r["rate"] = []any{2, "Error: Specified qdisc kind is unknown."} },
			map[CheckKey]State{CheckKeyNetworkNetem: StateObserved, CheckKeyNetworkRate: StateUnavailable, CheckKeyNetworkPeers: StateObserved}, ceph.ErrEnvironmentUnavailable},
		"fault not kept": {func(r map[string]any) { r["faults_shown"] = `[{"kind":"netem","handle":"c7e4:","options":{"gap":1}}]` },
			map[CheckKey]State{CheckKeyNetworkPacketFaults: StateUnavailable, CheckKeyNetworkRate: StateObserved}, ceph.ErrEnvironmentUnavailable},
		"fault unparsable": {func(r map[string]any) { r["faults"] = []any{1, `What is "reorder"?`} },
			map[CheckKey]State{CheckKeyNetworkPacketFaults: StateUnknown, CheckKeyNetworkNetem: StateObserved}, ceph.ErrImageCapability},
		"no prio": {func(r map[string]any) { r["prio"] = []any{2, "Error: Specified qdisc kind is unknown."} },
			map[CheckKey]State{CheckKeyNetworkPeers: StateUnavailable, CheckKeyNetworkPacketFaults: StateObserved}, ceph.ErrEnvironmentUnavailable},
		"no u32": {func(r map[string]any) { r["u32"] = []any{2, "Error: TC classifier not found."} },
			map[CheckKey]State{CheckKeyNetworkPeers: StateUnavailable}, ceph.ErrEnvironmentUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			result := decodeNetem(t, netemReport(tc.change))
			report := &Report{Level: LevelHelper, Checks: plan(allNetwork)}
			err := recordNetwork(result, all, report)
			notRun(report)
			for key, want := range tc.want {
				check, _ := report.Lookup(key)
				if check.State != want {
					t.Errorf("%s: %+v, want %s", key, check, want)
				}
				if (check.State == StateUnavailable) != (check.Kind == KindEnvironment) {
					t.Errorf("%s: kind %q", key, check.Kind)
				}
			}
			// The operation's own verdict on the same report.
			opErr := all.Check(result)
			if tc.kind == nil && opErr != nil {
				t.Fatalf("operation refused a supported report: %v", opErr)
			}
			unavailable := slices.ContainsFunc(report.Checks, func(c Check) bool { return c.State == StateUnavailable })
			if unavailable != errors.Is(opErr, ceph.ErrEnvironmentUnavailable) {
				t.Errorf("unavailable %t, operation error %v", unavailable, opErr)
			}
			if tc.kind != nil && tc.kind != ceph.ErrEnvironmentUnavailable && !errors.Is(err, tc.kind) {
				t.Errorf("error %v, want %v", err, tc.kind)
			}
			if tc.kind == ceph.ErrEnvironmentUnavailable && err != nil {
				t.Errorf("an unavailable check came with an error: %v", err)
			}
		})
	}
	for _, err := range []error{nil, netem.ErrPermissionDenied, netem.ErrKernelUnsupported, netem.ErrImageUnsupported, errors.New("tc: exit 1")} {
		state, kind := networkState(err)
		if (state == StateUnavailable) != errors.Is(err, ceph.ErrEnvironmentUnavailable) || (state == StateUnavailable) != (kind == KindEnvironment) {
			t.Errorf("%v: %s %s", err, state, kind)
		}
	}
}

// The network helper starts with the operations' netem.HelperOptions in a
// namespace of its own, runs their script and is removed in every case.
func TestNetworkHelperLifecycle(t *testing.T) {
	ok := func(ctx context.Context, argv []string) (supervised.Report, error) {
		if argv[0] != "python3" || argv[2] != netem.Script || !slices.Equal(argv[3:], []string{"preflight", "rate", "reorder", "duplicate", "corrupt", "peers"}) {
			return supervised.Report{}, fmt.Errorf("argv %q", argv)
		}
		return supervised.Report{Stdout: []byte(netemReport(nil))}, nil
	}
	request := Request{Capabilities: allNetwork, Level: LevelHelper, Images: Images{Netem: "registry.example/netem:v1"}}
	for name, tc := range map[string]struct {
		start      testStart
		verdict    State
		wantErr    error
		released   bool
		startState State
	}{
		"missing init":       {testStart{err: errors.New(`lookup init binary: exec: "catatonit": executable file not found in $PATH`)}, StateUnavailable, nil, true, StateUnavailable},
		"no sandbox":         {testStart{ctr: &testContainer{missingSandbox: true}}, StateUnavailable, nil, true, StateObserved},
		"inspect failure":    {testStart{ctr: &testContainer{inspectErr: errors.New("inspect failed")}}, StateUnknown, ceph.ErrEnvironmentUnavailable, true, StateObserved},
		"supported":          {testStart{ctr: &testContainer{id: "c1", run: ok}}, StateObserved, nil, true, StateObserved},
		"capability refused": {testStart{err: errdefs.ErrPermissionDenied.WithMessage("NET_ADMIN refused for /home/secret-user")}, StateUnavailable, nil, true, StateUnavailable},
		"image not pulled":   {testStart{err: errdefs.ErrNotFound.WithMessage("secret-host.example.internal/netem")}, StateUnknown, ceph.ErrEnvironmentUnavailable, true, StateUnknown},
		"python3 missing":    {testStart{ctr: &testContainer{id: "c1", run: reply("", 127, "python3: not found")}}, StateUnknown, ceph.ErrImageCapability, true, StateObserved},
		"probe failed": {testStart{ctr: &testContainer{id: "c1", run: func(context.Context, []string) (supervised.Report, error) {
			return supervised.Report{}, errors.New("exec on 10.9.8.7")
		}}}, StateUnknown, ceph.ErrNativeFailure, true, StateObserved},
		"partial cleanup":      {testStart{ctr: &testContainer{id: "c1", run: ok, terminateErr: errors.New("remove on /home/secret-user")}}, StateObserved, ceph.ErrEnvironmentUnavailable, false, StateObserved},
		"created, not started": {testStart{ctr: &testContainer{id: "c1"}, err: errors.New("start failed on 10.9.8.7")}, StateUnknown, ceph.ErrEnvironmentUnavailable, true, StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			probes := &testProbes{starts: []testStart{tc.start}}
			report, err := probeChecker(linuxEngine(), probes, cephRun()).check(t.Context(), request)
			requireShareable(t, report, err)
			if tc.wantErr == nil && err != nil || tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			}
			for _, capability := range allNetwork {
				if got := report.Verdict(capability); got != tc.verdict {
					t.Errorf("%s: %s, want %s", capability, got, tc.verdict)
				}
			}
			if check, _ := report.Lookup(CheckKeyNetworkHelperStart); check.State != tc.startState {
				t.Errorf("helper start %+v", check)
			}
			if check, _ := report.Lookup(CheckKeyNetworkNetem); name == "no sandbox" && !strings.Contains(check.Guidance, "SandboxID") {
				t.Errorf("missing sandbox guidance: %+v", check)
			}
			if check, _ := report.Lookup(CheckKeyNetworkHelperStart); name == "missing init" && !strings.Contains(check.Guidance, "catatonit") {
				t.Errorf("missing prerequisite guidance: %+v", check)
			}
			if len(report.Helpers) != 1 || report.Helpers[0].Name != "network.helper" || report.Helpers[0].Released != tc.released {
				t.Fatalf("helpers %+v", report.Helpers)
			}
			if ctr := tc.start.ctr; ctr != nil && (ctr.terminated != 1 || !ctr.terminateCtxLive) {
				t.Fatalf("helper removal %+v", ctr)
			}
		})
	}
}

// A cancelled probe keeps the cause and still removes every helper with a
// live context.
func TestHelperCancellationKeepsCauseAndRemoves(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ctr := &testContainer{id: "c1", run: func(ctx context.Context, _ []string) (supervised.Report, error) {
		cancel()
		return supervised.Report{}, ctx.Err()
	}}
	report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: ctr}}}, cephRun()).check(ctx,
		Request{Capabilities: []Capability{CapabilityNetworkNetem}, Level: LevelHelper, Images: Images{Netem: "netem:v1"}})
	if !errors.Is(err, context.Canceled) || report.Verdict(CapabilityNetworkNetem) != StateUnknown {
		t.Fatalf("%v %s", err, report.Verdict(CapabilityNetworkNetem))
	}
	if ctr.terminated != 1 || !ctr.terminateCtxLive || !report.Helpers[0].Released {
		t.Fatalf("helper not removed with a live context: %+v %+v", ctr, report.Helpers)
	}
}

// The zone checks start a router with the zone router's sysctls and an agent
// with NET_ADMIN only in the router's namespace, both removed, the agent
// first.
func TestZoneBoundary(t *testing.T) {
	request := Request{Capabilities: []Capability{CapabilityZoneBoundary}, Level: LevelHelper, Images: Images{Zone: "zone:v1"}}
	for name, tc := range map[string]struct {
		starts []testStart
		router State
		agent  State
	}{
		"supported":               {[]testStart{{ctr: &testContainer{id: "r"}}, {ctr: &testContainer{id: "a", exec: reply("", 0, "")}}}, StateObserved, StateObserved},
		"sysctls refused":         {[]testStart{{ctr: &testContainer{id: "r"}, err: errors.New("OCI runtime create failed: sysctl \"net.ipv4.ip_forward\" not allowed")}}, StateUnavailable, StateNotRun},
		"agent without NET_ADMIN": {[]testStart{{ctr: &testContainer{id: "r"}}, {ctr: &testContainer{id: "a", exec: reply("", 4, "RTNETLINK answers: Operation not permitted")}}}, StateObserved, StateUnavailable},
		"image without ip":        {[]testStart{{ctr: &testContainer{id: "r"}}, {ctr: &testContainer{id: "a", exec: reply("", 3, "")}}}, StateObserved, StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			report, err := probeChecker(linuxEngine(), &testProbes{starts: tc.starts}, cephRun()).check(t.Context(), request)
			requireShareable(t, report, err)
			if got := states(report); got[CheckKeyZoneRouterStart] != tc.router || got[CheckKeyZoneRouteAgent] != tc.agent {
				t.Fatalf("states %v, err %v", got, err)
			}
			if (err == nil) != (tc.agent != StateUnknown) {
				t.Errorf("error %v", err)
			}
			for _, start := range tc.starts {
				if start.ctr.terminated != 1 {
					t.Errorf("%s not removed", start.ctr.id)
				}
			}
			if names := helperNames(report); !slices.Equal(names, []string{"zone.router", "zone.agent"}[:len(tc.starts)]) {
				t.Errorf("helpers %v", names)
			}
		})
	}
}

func helperNames(r *Report) []string {
	var names []string
	for _, h := range r.Helpers {
		names = append(names, h.Name)
	}
	return names
}

// At LevelInspect the CPU limit verdict is unavailable exactly when
// fault.ApplyCPULimit's engine rules (cpulimit.CgroupRefusal and
// QuotaRefusal) refuse the engine information.
func TestCPUInspectFollowsApplyCPULimit(t *testing.T) {
	for _, tc := range []struct {
		cgroup string
		quota  bool
	}{{"2", true}, {"1", true}, {"", true}, {"2", false}, {"1", false}} {
		engine := linuxEngine()
		engine.info.CgroupVersion, engine.info.CPUCfsQuota = tc.cgroup, tc.quota
		report, err := probeChecker(engine, &testProbes{}, cephRun()).check(t.Context(), Request{Capabilities: []Capability{CapabilityCPULimit}})
		if err != nil {
			t.Fatal(err)
		}
		refused := errors.Join(cpulimit.CgroupRefusal(tc.cgroup), cpulimit.QuotaRefusal(tc.quota)) != nil
		if got := report.Verdict(CapabilityCPULimit); (got == StateUnavailable) != refused || (!refused && got != StateUnknown) {
			t.Errorf("cgroup %q quota %t: %s", tc.cgroup, tc.quota, got)
		}
		if _, planned := report.Lookup(CheckKeyEngineOS); planned {
			t.Errorf("the CPU limit judges the engine by its cgroup only")
		}
	}
}

func cpuFiles(cgroup, max string) []byte {
	return []byte(cgroup + "\n" + cgroup + "\n" + max + "\nusage_usec 10\nnr_periods 0\nnr_throttled 0\nthrottled_usec 0\n")
}

func TestCPUController(t *testing.T) {
	request := Request{Capabilities: []Capability{CapabilityCPULimit}, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}}
	for name, tc := range map[string]struct {
		ctr  *testContainer
		want State
	}{
		"limited":          {&testContainer{id: "c", cpu: cpuFiles("0::/", "50000 100000")}, StateObserved},
		"host cgroup":      {&testContainer{id: "c", cpu: cpuFiles("0::/system.slice/docker-1.scope", "50000 100000")}, StateUnavailable},
		"files unreadable": {&testContainer{id: "c", cpuErr: cpulimit.Environment("the target's cgroup v2 CPU files are unreadable: cat exited 1: /sys/fs/cgroup/cpu.max")}, StateUnavailable},
		"limit not shown":  {&testContainer{id: "c", cpu: cpuFiles("0::/", "max 100000")}, StateUnknown},
		"exec failed":      {&testContainer{id: "c", cpuErr: errors.New("exec on 10.9.8.7")}, StateUnknown},
		"exec create failed": {&testContainer{id: "c", exec: func(context.Context, []string) (supervised.Report, error) {
			return supervised.Report{}, errors.New("engine disconnected")
		}}, StateUnknown},
		"cat failed": {&testContainer{id: "c", exec: reply("", 1, "")}, StateUnknown},
		// cpulimit.Read would take cat's exit for unreadable files.
		"image without cat": {&testContainer{id: "c", exec: reply("", 127, "exec: \"cat\": executable file not found in $PATH"),
			cpuErr: cpulimit.Environment("the target's cgroup v2 CPU files are unreadable: cat exited 127")}, StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			report, err := probeChecker(cpuEngineInfo(), &testProbes{starts: []testStart{{ctr: tc.ctr}}}, cephRun()).check(t.Context(), request)
			requireShareable(t, report, err)
			if tc.want == StateUnknown {
				want := ceph.ErrNativeFailure
				if name == "image without cat" {
					want = ceph.ErrImageCapability
				}
				if !errors.Is(err, want) {
					t.Fatalf("got %v, want %v", err, want)
				}
			}
			if got := report.Verdict(CapabilityCPULimit); got != tc.want || (err != nil) != (tc.want == StateUnknown) {
				t.Fatalf("%s, err %v", got, err)
			}
			if tc.ctr.terminated != 1 || !report.Helpers[0].Released {
				t.Fatalf("helper %+v", report.Helpers)
			}
		})
	}
	// The probe's decoding is the operation's: cpulimit.Parse judges each
	// reading the same way.
	for _, data := range [][]byte{cpuFiles("0::/", "50000 100000"), cpuFiles("0::/x", "50000 100000"), cpuFiles("0::/", "max 100000")} {
		_, _, err := cpulimit.Parse(data)
		if state, _ := cpuState(data, nil); (state == StateUnavailable) != errors.Is(err, ceph.ErrEnvironmentUnavailable) {
			t.Errorf("%q: %s, operation %v", data, state, err)
		}
	}
}

// At LevelInspect host networking is unavailable only on a non-Linux
// engine; otherwise the path stays unknown, with guidance and no error.
func TestHostNetworkInspect(t *testing.T) {
	for name, tc := range map[string]struct {
		os, operatingSystem, host string
		want                      State
		guidance                  string
	}{
		"linux":              {"linux", "Ubuntu 24.04.3 LTS", "unix:///var/run/docker.sock", StateUnknown, "bridge-networked container"},
		"desktop":            {"linux", "Docker Desktop", "unix:///var/run/docker.sock", StateUnknown, "host networking enabled"},
		"remote loopback":    {"linux", "Ubuntu", "tcp://secret-host.example.internal:2376", StateUnknown, "the engine is remote"},
		"windows containers": {"windows", "Windows Server", "npipe:////./pipe/docker_engine", StateUnavailable, ""},
	} {
		t.Run(name, func(t *testing.T) {
			engine := linuxEngine()
			engine.info.OSType, engine.info.OperatingSystem, engine.host = tc.os, tc.operatingSystem, tc.host
			report, err := probeChecker(engine, &testProbes{}, cephRun()).check(t.Context(), Request{Capabilities: []Capability{CapabilityHostNetwork}})
			requireShareable(t, report, err)
			if err != nil || report.Verdict(CapabilityHostNetwork) != tc.want {
				t.Fatalf("%s %v", report.Verdict(CapabilityHostNetwork), err)
			}
			if check, _ := report.Lookup(CheckKeyHostNetworkReach); tc.guidance != "" && !strings.Contains(check.Guidance, tc.guidance) {
				t.Errorf("reach %+v", check)
			}
		})
	}
}

// The host address follows ceph.NetworkConfig.WithHostAddress's rule and
// never reaches the report.
func TestHostNetworkAddressRule(t *testing.T) {
	for _, address := range []string{"::1", "0.0.0.0", "224.0.0.1", "secret-host.example.internal"} {
		_, err := probeChecker(linuxEngine(), &testProbes{}, cephRun()).check(t.Context(), Request{Capabilities: []Capability{CapabilityHostNetwork}, HostAddress: address})
		_, ruleErr := cephRun().HostAddress(address)
		if !errors.Is(err, ceph.ErrInvalidRequest) || ruleErr == nil {
			t.Errorf("%s: %v / %v", address, err, ruleErr)
		}
	}
	if _, err := probeChecker(linuxEngine(), &testProbes{}, cephRun()).check(t.Context(), Request{HostAddress: "127.0.0.1"}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("a host address without host networking: %v", err)
	}
}

func TestHostNetworkHelper(t *testing.T) {
	unassigned := fmt.Errorf("%w: address 10.9.8.7 is not assigned on the Docker host", ceph.ErrHostNetworkUnavailable)
	for name, tc := range map[string]struct {
		reserveErr     error
		probeErr       error
		address, reach State
		wantErr        bool
		releaseErr     error
	}{
		"reached":            {nil, nil, StateObserved, StateObserved, false, nil},
		"address unassigned": {unassigned, nil, StateUnavailable, StateNotRun, false, nil},
		"not reached":        {nil, errors.New("not reachable within 5s: dial tcp 10.9.8.7:40000: connect: connection refused"), StateObserved, StateUnavailable, false, nil},
		"foreign responder":  {nil, nil, StateObserved, StateUnknown, true, nil},
		"listener failed":    {errors.New("python3 not found in secret-host.example.internal"), nil, StateUnknown, StateNotRun, true, nil},
		"release failed":     {nil, nil, StateObserved, StateObserved, true, errors.New("remove on /home/secret-user")},
	} {
		t.Run(name, func(t *testing.T) {
			released := 0
			run := &testRun{runChecks: cephRun()}
			run.reserve = func(context.Context) (int, string, func(context.Context) error, error) {
				return 40000, "c1", func(context.Context) error { released++; return tc.releaseErr }, tc.reserveErr
			}
			run.probe = func(_ context.Context, address string, port int) error {
				if name == "foreign responder" {
					// The operation's own probe meets a listener with another banner.
					return cephRun().ProbeHostBanner(t.Context(), "127.0.0.1", foreignListener(t), hostBanner)
				}
				return tc.probeErr
			}
			report, err := probeChecker(linuxEngine(), &testProbes{}, run).check(t.Context(),
				Request{Capabilities: []Capability{CapabilityHostNetwork}, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}, HostAddress: "10.9.8.7"})
			requireShareable(t, report, err)
			if got := states(report); got[CheckKeyHostNetworkAddress] != tc.address || got[CheckKeyHostNetworkReach] != tc.reach || (err != nil) != tc.wantErr {
				t.Fatalf("states %v, err %v", got, err)
			}
			if run.address != "10.9.8.7" || released != 1 || report.Helpers[0].Released != (tc.releaseErr == nil) {
				t.Fatalf("address %q, released %d, helpers %+v", run.address, released, report.Helpers)
			}
		})
	}
}

// foreignListener answers every connection with another banner.
func foreignListener(t *testing.T) int {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_, _ = conn.Write([]byte("SSH-2.0-other\n"))
			_ = conn.Close()
		}
	}()
	return listener.Addr().(*net.TCPAddr).Port
}

func captureReport(change func(map[string]any)) string {
	report := map[string]any{"uid": 101, "euid": 101, "missing": []string{},
		"version": []any{0, "tcpdump version 4.99.5", ""}, "filter": []any{0, "(000) ret #0", ""},
		"open":      []any{0, "", "tcpdump: listening on lo, link-type EN10MB (Ethernet), snapshot length 262144 bytes"},
		"namespace": "net:[4026532999]", "mac": "00:00:00:00:00:00"}
	if change != nil {
		change(report)
	}
	data, _ := json.Marshal(report)
	return string(data)
}

// The capture checks run capture.Start's probe and judge it with
// capture.Start's classification: a refused NET_RAW capture is unavailable,
// an image that fails the contract leaves the check unknown.
func TestPacketCapture(t *testing.T) {
	request := Request{Capabilities: []Capability{CapabilityPacketCapture}, Level: LevelHelper, Images: Images{Capture: "capture:v1"}}
	for name, tc := range map[string]struct {
		report  string
		want    State
		errKind error
	}{
		"supported": {captureReport(nil), StateObserved, nil},
		"NET_RAW dropped": {captureReport(func(r map[string]any) {
			r["open"] = []any{1, "", "tcpdump: lo: You don't have permission to capture on that device"}
		}), StateUnavailable, nil},
		"exec refused":   {captureReport(func(r map[string]any) { r["version"] = []any{-1, "", "[Errno 1] Operation not permitted"} }), StateUnavailable, nil},
		"no tcpdump":     {captureReport(func(r map[string]any) { r["missing"] = []string{"tcpdump"} }), StateUnknown, ceph.ErrImageCapability},
		"runs as root":   {captureReport(func(r map[string]any) { r["uid"], r["euid"] = 0, 0 }), StateUnknown, ceph.ErrImageCapability},
		"did not listen": {captureReport(func(r map[string]any) { r["open"] = []any{1, "", "tcpdump: lo: No such device exists"} }), StateUnknown, ceph.ErrNativeFailure},
	} {
		t.Run(name, func(t *testing.T) {
			var argv []string
			ctr := &testContainer{id: "c", run: func(_ context.Context, a []string) (supervised.Report, error) {
				argv = a
				return supervised.Report{Stdout: []byte(tc.report)}, nil
			}}
			report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: ctr}}}, cephRun()).check(t.Context(), request)
			requireShareable(t, report, err)
			if got := report.Verdict(CapabilityPacketCapture); got != tc.want || (tc.errKind == nil) != (err == nil) || tc.errKind != nil && !errors.Is(err, tc.errKind) {
				t.Fatalf("%s, err %v", got, err)
			}
			if !slices.Equal(argv, captureprobe.Argv("lo", "tcp", true)) || ctr.terminated != 1 {
				t.Fatalf("argv %q, removed %d", argv, ctr.terminated)
			}
			// capture.Start's classification of the same probe.
			result := captureprobe.Result{Stdout: []byte(tc.report)}
			parsed, _ := captureprobe.Parse(result)
			opErr := parsed.Check("lo", "", captureLoopbackMAC)
			if opErr == nil {
				opErr = parsed.CheckOpen()
			}
			if (tc.want == StateUnavailable) != errors.Is(opErr, captureprobe.ErrPermissionDenied) {
				t.Errorf("operation verdict %v", opErr)
			}
		})
	}
}

func TestCaptureBridgeIdentity(t *testing.T) {
	for name, tc := range map[string]struct {
		inspectErr error
		want       State
		wantErr    error
	}{
		"present": {nil, StateObserved, nil},
		"absent":  {nil, StateUnavailable, nil},
		"failed":  {errors.New("private inspect detail"), StateUnknown, ceph.ErrEnvironmentUnavailable},
	} {
		for _, mode := range []string{"alone", "with netem"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				request := Request{Capabilities: []Capability{CapabilityPacketCapture}, Level: LevelHelper, Images: Images{Capture: "capture:v1"}}
				ctr := &testContainer{id: "capture", missingSandbox: tc.want != StateObserved, inspectErr: tc.inspectErr, run: reply(captureReport(nil), 0, "")}
				network := &testContainer{id: "network", run: reply(netemReport(nil), 0, "")}
				p := &testProbes{}
				if mode == "with netem" {
					request.Capabilities = append(request.Capabilities, CapabilityNetworkNetem)
					request.Images.Netem = "netem:v1"
					p.starts = append(p.starts, testStart{ctr: network})
				}
				p.starts = append(p.starts, testStart{ctr: ctr})
				report, err := probeChecker(linuxEngine(), p, cephRun()).check(t.Context(), request)
				requireShareable(t, report, err)
				report, _ = roundTripReport(t, report)
				got := report.Coverage(Operation{Capability: CapabilityPacketCapture})
				if !got.Complete || got.Verdict != tc.want || (tc.wantErr != nil) != slices.Contains(got.CollectionFailures, CheckKeyCaptureSandbox) {
					t.Fatalf("capture coverage: %+v", got)
				}
				if tc.want == StateObserved && mode == "with netem" {
					checkOlderCapture(t, report)
				}
				check, ok := report.Lookup(CheckKeyCaptureSandbox)
				if !errors.Is(err, tc.wantErr) || !ok || check.State != tc.want || report.Verdict(CapabilityPacketCapture) != tc.want {
					t.Fatalf("capture identity: %+v, err %v", report, err)
				}
				if tc.want == StateUnavailable && (check.Kind != KindEnvironment || !strings.Contains(check.Guidance, "SandboxID")) {
					t.Errorf("missing sandbox diagnosis: %+v", check)
				}
				if report.state(CheckKeyCaptureNetRaw) != StateObserved || report.state(CheckKeyCaptureHelperStart) != StateObserved {
					t.Errorf("lost independent observations: %+v", report.Checks)
				}
				if mode == "with netem" && report.Verdict(CapabilityNetworkNetem) != StateObserved {
					t.Errorf("capture changed netem verdict: %+v", report.Checks)
				}
				for i, start := range p.starts {
					if start.ctr.terminated != 1 || !report.Helpers[i].Released {
						t.Errorf("cleanup: %+v", report.Helpers)
					}
				}
			})
		}
	}
}

// The IPv6 checks create a dual-stack bridge, run the MON bootstrap's
// address rule on it and remove the container before the bridge.
func TestIPv6(t *testing.T) {
	request := Request{Capabilities: []Capability{CapabilityIPv6}, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}}
	noPool := errdefs.ErrInvalidArgument.WithMessage("could not find an available, non-overlapping IPv6 address pool among the defaults to assign to the network")
	for name, tc := range map[string]struct {
		bridgeErr       error
		exec            func(context.Context, []string) (supervised.Report, error)
		bridge, address State
	}{
		"dual stack":      {nil, reply("fd00:9::2\n", 0, ""), StateObserved, StateObserved},
		"no IPv6 pool":    {noPool, nil, StateUnavailable, StateNotRun},
		"no IPv6 address": {nil, reply("", 2, "tc-ceph: environment: this container has no ipv6 address\n"), StateObserved, StateUnavailable},
		"no hostname":     {nil, reply("", 127, "sh: hostname: not found"), StateObserved, StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			bridge := &testBridge{}
			probes := &testProbes{bridge: bridge, bridgeErr: tc.bridgeErr}
			ctr := &testContainer{id: "c", exec: func(ctx context.Context, argv []string) (supervised.Report, error) {
				want, _ := ipv6Argv(cephRun())
				if !slices.Equal(argv, want) {
					return supervised.Report{}, fmt.Errorf("argv %q", argv)
				}
				return tc.exec(ctx, argv)
			}}
			if tc.bridgeErr == nil {
				probes.starts = []testStart{{ctr: ctr}}
			}
			report, err := probeChecker(linuxEngine(), probes, cephRun()).check(t.Context(), request)
			requireShareable(t, report, err)
			if got := states(report); got[CheckKeyIPv6Bridge] != tc.bridge || got[CheckKeyIPv6Address] != tc.address {
				t.Fatalf("states %v, err %v", got, err)
			}
			if bridge.removed != 1 || !slices.Equal(helperNames(report)[:1], []string{"ipv6.bridge"}) {
				t.Fatalf("bridge removed %d, helpers %+v", bridge.removed, report.Helpers)
			}
		})
	}
}

// The cache checks reserve the default paths' directories with the
// operation's script and judge them with its classification.
func TestImmutableObjectCache(t *testing.T) {
	request := Request{Capabilities: []Capability{CapabilityImmutableObjectCache}, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}}
	for name, tc := range map[string]struct {
		code   int
		stdout string
		want   State
	}{
		"overlay2":    {0, "", StateObserved},
		"EOPNOTSUPP":  {4, "95\n", StateUnavailable},
		"other errno": {5, "13\n", StateUnknown},
		"no result":   {6, "1\n", StateUnknown},
		"conflict":    {3, "", StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			var directories []string
			ctr := &testContainer{id: "c", run: func(_ context.Context, argv []string) (supervised.Report, error) {
				if argv[2] != rbdcache.Script || argv[4] != "reserve" {
					return supervised.Report{}, fmt.Errorf("argv %q", argv)
				}
				directories = append(directories, argv[5])
				return supervised.Report{ExitCode: tc.code, Stdout: []byte(tc.stdout)}, nil
			}}
			report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{ctr: ctr}}}, cephRun()).check(t.Context(), request)
			requireShareable(t, report, err)
			if got := report.Verdict(CapabilityImmutableObjectCache); got != tc.want || (err != nil) != (tc.want == StateUnknown) {
				t.Fatalf("%s, err %v", got, err)
			}
			if len(directories) != 2 || !strings.HasPrefix(directories[0], "/var/run/ceph/immutable-object-cache-") || !strings.HasPrefix(directories[1], "/var/cache/ceph/.immutable-object-cache-") {
				t.Fatalf("directories %q", directories)
			}
			if check, _ := report.Lookup(CheckKeyImmutableObjectCacheCachePath); strings.Contains(check.Reason+check.Guidance, "/var/") {
				t.Errorf("a path reached the report: %+v", check)
			}
			if state, _ := cacheState(directories[1], supervised.Report{ExitCode: tc.code, Stdout: []byte(tc.stdout)}); tc.code >= 4 && (state == StateUnavailable) != errors.Is(rbdcache.RenameProbeError(directories[1], supervised.Report{ExitCode: tc.code, Stdout: []byte(tc.stdout)}), ceph.ErrEnvironmentUnavailable) {
				t.Errorf("state %s disagrees with the operation", state)
			}
		})
	}
}

// One call observes block I/O and network faults with one image each, and
// records each family's helper.
func TestImagesServeSeveralFamilies(t *testing.T) {
	probes := &testProbes{starts: []testStart{
		{ctr: &testContainer{id: "b", run: reply(probeOutput("linear", "error", "delay"), 0, "")}},
		{ctr: &testContainer{id: "n", run: reply(netemReport(nil), 0, "")}},
	}}
	c := probeChecker(linuxEngine(), probes, cephRun())
	report, err := c.check(t.Context(), Request{Capabilities: []Capability{CapabilityBlockIODelay, CapabilityNetworkNetem}, Level: LevelHelper,
		Images: Images{BlockIO: "blockio:v1", Netem: "netem:v1"}})
	if err != nil || report.Verdict(CapabilityBlockIODelay) != StateObserved || report.Verdict(CapabilityNetworkNetem) != StateObserved {
		t.Fatalf("%v\n%s", err, report)
	}
	if !slices.Equal(probes.images, []string{"blockio:v1", "netem:v1"}) || !slices.Equal(helperNames(report), []string{"blockio.helper", "network.helper"}) {
		t.Fatalf("images %q, helpers %v", probes.images, helperNames(report))
	}
	for name, images := range map[string]Images{
		"missing netem":  {BlockIO: "blockio:v1"},
		"unused capture": {BlockIO: "blockio:v1", Netem: "netem:v1", Capture: "capture:v1"},
	} {
		if _, err := c.check(t.Context(), Request{Capabilities: []Capability{CapabilityBlockIODelay, CapabilityNetworkNetem}, Level: LevelHelper, Images: images}); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Every capability's checks at LevelInspect are concluded by the engine
// information or not run; the facts keep only the allowlist.
func TestInspectEveryCapability(t *testing.T) {
	report, err := probeChecker(cpuEngineInfo(), &testProbes{}, cephRun()).check(t.Context(), Request{Capabilities: capabilities})
	requireShareable(t, report, err)
	if err != nil || len(report.Helpers) != 0 {
		t.Fatalf("%v %+v", err, report.Helpers)
	}
	if report.Engine.StorageDriver != "overlay2" || report.Engine.CPUCFSQuota == nil || !*report.Engine.CPUCFSQuota {
		t.Fatalf("facts %+v", report.Engine)
	}
	for _, check := range report.Checks {
		if slices.Contains(inspectKeys, check.Key) {
			continue
		}
		if check.State != StateNotRun || check.Reason != "needs a helper level check" {
			t.Errorf("%+v", check)
		}
	}
	for _, capability := range capabilities {
		want := StateUnknown
		if capability == CapabilityVolumeSubpath {
			want = StateObserved
		}
		if got := report.Verdict(capability); got != want {
			t.Errorf("%s: %s", capability, got)
		}
	}
}

// The IPv6 probe's real shell output: a container whose hostname -i is
// missing, fails or lists nothing is the image's, not an engine without
// IPv6; only the rule's own refusal of listed addresses is unavailable.
func TestIPv6AddressRuleOutput(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	for name, tc := range map[string]struct {
		hostname string // the fake hostname's script; empty means no hostname
		want     State
	}{
		"global IPv6":       {"echo '172.18.0.2 fd00:9::2'", StateObserved},
		"IPv4 only":         {"echo '172.18.0.2'", StateUnavailable},
		"link-local only":   {"echo '172.18.0.2 fe80::1'", StateUnavailable},
		"no hostname":       {"", StateUnknown},
		"hostname fails":    {"echo 'hostname: Name or service not known' >&2; exit 1", StateUnknown},
		"hostname is empty": {"true", StateUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			bin := t.TempDir()
			if tc.hostname != "" {
				if err := os.WriteFile(filepath.Join(bin, "hostname"), []byte("#!/bin/sh\n"+tc.hostname+"\n"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			ctr := &testContainer{id: "c", exec: func(ctx context.Context, argv []string) (supervised.Report, error) {
				cmd := exec.CommandContext(ctx, "/bin/sh", argv[1:]...)
				cmd.Env = []string{"PATH=" + bin}
				var stdout, stderr strings.Builder
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				if err := cmd.Run(); err != nil {
					var exit *exec.ExitError
					if !errors.As(err, &exit) {
						return supervised.Report{}, err
					}
				}
				return supervised.Report{ExitCode: cmd.ProcessState.ExitCode(), Stdout: []byte(stdout.String()), Stderr: []byte(stderr.String())}, nil
			}}
			report, err := probeChecker(linuxEngine(), &testProbes{bridge: &testBridge{}, starts: []testStart{{ctr: ctr}}}, cephRun()).check(t.Context(),
				Request{Capabilities: []Capability{CapabilityIPv6}, Level: LevelHelper, Images: Images{Ceph: "ceph:v1"}})
			check, _ := report.Lookup(CheckKeyIPv6Address)
			if check.State != tc.want || (tc.want == StateUnknown) != errors.Is(err, ceph.ErrImageCapability) {
				t.Fatalf("%+v, err %v", check, err)
			}
		})
	}
}

// A pull is a stage of its own: a registry that refuses the image leaves
// the engine unknown, while the engine's refusal of the created helper is
// unavailable.
func TestPullRefusalIsNotAConfigurationRefusal(t *testing.T) {
	request := Request{Capabilities: []Capability{CapabilityNetworkNetem}, Level: LevelHelper, Images: Images{Netem: "registry.example/netem:v1"}}
	for name, tc := range map[string]struct {
		err  error
		want State
		kind error
	}{
		"pull unauthenticated": {&pullError{errdefs.ErrUnauthenticated.WithMessage("pull access denied: authentication required")}, StateUnknown, ceph.ErrImageCapability},
		"pull forbidden":       {&pullError{errdefs.ErrPermissionDenied.WithMessage("denied: requested access to the resource is denied")}, StateUnknown, ceph.ErrImageCapability},
		"pull not found":       {&pullError{errdefs.ErrNotFound.WithMessage("manifest unknown")}, StateUnknown, ceph.ErrImageCapability},
		"create refused":       {errdefs.ErrPermissionDenied.WithMessage("authorization denied by plugin: NET_ADMIN"), StateUnavailable, nil},
	} {
		t.Run(name, func(t *testing.T) {
			report, err := probeChecker(linuxEngine(), &testProbes{starts: []testStart{{err: tc.err}}}, cephRun()).check(t.Context(), request)
			check, _ := report.Lookup(CheckKeyNetworkHelperStart)
			if check.State != tc.want || (tc.kind == nil) != (err == nil) || tc.kind != nil && !errors.Is(err, tc.kind) {
				t.Fatalf("%+v, err %v", check, err)
			}
		})
	}
	// The block I/O check has the same two cases: a refused pull leaves it
	// unknown, and a refused create makes it unavailable.
	for name, tc := range map[string]struct {
		err  error
		want State
	}{
		"pull unauthorized": {&pullError{errdefs.ErrUnauthenticated.WithMessage("pull access denied")}, StateUnknown},
		"create refused":    {errdefs.ErrPermissionDenied.WithMessage("privileged refused"), StateUnavailable},
	} {
		report, _ := helperChecker(linuxEngine(), &testHelper{startErr: tc.err}).check(t.Context(), helperRequest())
		if check, _ := report.Lookup(CheckKeyBlockIOHelperStart); check.State != tc.want {
			t.Errorf("block I/O %s: %+v", name, check)
		}
	}
}

// testImages answers pullImage's inspections and pull.
type testImages struct {
	present, presentAfter, pulled bool
	inspectErr, pullErr           error
}

func (i *testImages) ImageInspect(context.Context, string, ...mobycl.ImageInspectOption) (mobycl.ImageInspectResult, error) {
	switch {
	case i.present || i.pulled && i.presentAfter:
		return mobycl.ImageInspectResult{}, nil
	case i.inspectErr != nil:
		return mobycl.ImageInspectResult{}, i.inspectErr
	}
	return mobycl.ImageInspectResult{}, errdefs.ErrNotFound.WithMessage("no such image")
}

func (i *testImages) PullImage(context.Context, string) error {
	if i.pullErr != nil {
		return i.pullErr
	}
	i.pulled = true
	return nil
}

func TestInspectionDenialPrecedesHelperConfiguration(t *testing.T) {
	denied := errdefs.ErrPermissionDenied.WithMessage("inspect denied")
	err := pullImage(t.Context(), &testImages{inspectErr: denied}, "helper")
	if !errors.Is(err, denied) {
		t.Fatalf("inspection cause: %v", err)
	}
	key := CheckKeyNetworkHelperStart
	report := &Report{Checks: []Check{{Key: key}}}
	got := startFailed(t.Context(), err, report, key, refused, netAdminGuidance, netemImageGuidance)
	check, _ := report.Lookup(key)
	if !errors.Is(got, ceph.ErrEnvironmentUnavailable) || errors.Is(got, ceph.ErrImageCapability) || check.State != StateUnknown || check.Guidance == netAdminGuidance {
		t.Fatalf("inspection: %+v, %v", check, got)
	}
}

func TestPullImage(t *testing.T) {
	offline := errors.New("engine unavailable")
	if err := pullImage(t.Context(), &testImages{inspectErr: offline}, "helper"); !errors.Is(err, offline) || errors.As(err, new(*pullError)) {
		t.Fatalf("engine inspection: %v", err)
	}
	for name, tc := range map[string]struct {
		images *testImages
		pull   bool
	}{
		"present":           {&testImages{present: true}, false},
		"pulled":            {&testImages{presentAfter: true}, false},
		"pull refused":      {&testImages{pullErr: errdefs.ErrUnauthenticated.WithMessage("pull access denied")}, true},
		"absent after pull": {&testImages{}, true},
	} {
		err := pullImage(t.Context(), tc.images, "registry.example/helper:v1")
		var pull *pullError
		if errors.As(err, &pull) != tc.pull || (err == nil) == tc.pull {
			t.Errorf("%s: %v", name, err)
		}
	}
}
