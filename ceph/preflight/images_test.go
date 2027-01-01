package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdcache"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/roleprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestImageRequestsValidateBeforeStarting(t *testing.T) {
	for _, requests := range [][]ImageRequest{
		{{Image: "image", Contract: "unknown"}},
		{{Contract: ImageContractBlockIO}},
		{{Image: "image", Contract: ImageContractDashboard}},
		{{Image: "image", Contract: ImageContractNativeCommand, BootstrapImage: "unused"}},
		{{Image: "image", Contract: ImageContractBlockIO}, {Image: "image", Contract: "unknown"}},
	} {
		p := &testProbes{}
		report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), requests)
		if report != nil || !errors.Is(err, ceph.ErrInvalidRequest) || p.started != 0 {
			t.Fatalf("invalid request started work: report=%v err=%v starts=%d", report, err, p.started)
		}
	}
}

func TestImageProbesShareOperationCommands(t *testing.T) {
	bootstrap, err := cephRun().BootstrapToolsArgv()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		contract ImageContract
		argv     []string
		output   string
		code     int
		want     State
	}{
		{ImageContractBlockIO, []string{"python3", "-I", "-c", control.ImageProbeScript}, `{"key":"tools","state":"observed"}`, 0, StateObserved},
		{ImageContractBlockIO, []string{"python3", "-I", "-c", control.ImageProbeScript}, `{"key":"tools","state":"unavailable","kind":"image","missing":["dmsetup"]}`, 0, StateUnavailable},
		{ImageContractCapture, captureprobe.ImageArgv(), `{"uid":1000,"euid":1000,"missing":[],"version":[0,"tcpdump version 4.99.5",""],"filter":[0,"compiled",""]}`, 0, StateObserved},
		{ImageContractCapture, captureprobe.ImageArgv(), `{"uid":1000,"euid":1000,"missing":["tcpdump"]}`, 0, StateUnavailable},
		{ImageContractNativeCommand, []string{"python3", "-I", "-c", "pass"}, "", 0, StateObserved},
		{ImageContractNativeCommand, []string{"python3", "-I", "-c", "pass"}, "", 127, StateUnavailable},
		{ImageContractRGWMetadata, roleprobe.CurlArgv(), "", 0, StateObserved},
		{ImageContractRGWMetadata, roleprobe.CurlArgv(), "", 127, StateUnavailable},
		{ImageContractBootstrap, bootstrap, "", 0, StateObserved},
		{ImageContractBootstrap, bootstrap, "tc-ceph: image: missing executable cat", 2, StateUnavailable},
		{ImageContractImmutableObjectCache, rbdcache.ImageProbeArgv(), "rename=1\nflock=1\nbinary=1\nplugin=1\n", 0, StateObserved},
	} {
		t.Run(string(tc.contract)+"/"+string(tc.want), func(t *testing.T) {
			command := func(_ context.Context, argv []string) (supervised.Report, error) {
				if !slices.Equal(argv, tc.argv) {
					t.Fatalf("probe is not the operation command: %v", argv)
				}
				return supervised.Report{ExitCode: tc.code, Stdout: []byte(tc.output)}, nil
			}
			run := command
			if tc.contract == ImageContractImmutableObjectCache {
				run = func(_ context.Context, argv []string) (supervised.Report, error) {
					if !slices.Equal(argv, []string{"python3", "-I", "-c", "pass"}) {
						t.Fatalf("cache did not share the native-command supervisor probe: %v", argv)
					}
					return supervised.Report{}, nil
				}
			}
			ctr := &testContainer{id: "owned", exec: command, run: run, missingSandbox: true}
			p := &testProbes{starts: []testStart{{ctr: ctr}}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "caller/image:tag", Contract: tc.contract}})
			if err != nil || report.Images[0].Verdict() != tc.want {
				t.Fatalf("image verdict: %+v, %v", report, err)
			}
			for _, check := range report.Images[0].Checks {
				if check.State == StateUnavailable && check.Kind != KindImage {
					t.Fatalf("image refusal has kind %s", check.Kind)
				}
			}
			if ctr.terminated != 1 || !ctr.terminateCtxLive || !report.Helpers[0].Released {
				t.Fatalf("probe resource not released: %+v", report.Helpers)
			}
		})
	}
}

func TestImageCacheReportsEveryRequirement(t *testing.T) {
	ctr := &testContainer{id: "owned", exec: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{Stdout: []byte("rename=0\nflock=1\nbinary=0\nplugin=1\n")}, nil
	}, run: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{}, nil
	}}
	p := &testProbes{starts: []testStart{{ctr: ctr}}}
	report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: ImageContractImmutableObjectCache}})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Images[0].Checks) != 5 {
		t.Fatalf("cache requirements missing: %+v", report.Images[0])
	}
	for i, want := range []State{StateObserved, StateUnavailable, StateObserved, StateUnavailable, StateObserved} {
		if report.Images[0].Checks[i].State != want {
			t.Fatalf("cache requirements collapsed: %+v", report.Images[0])
		}
	}
}

func TestImageStartRequiresConclusiveEntrypointEvidence(t *testing.T) {
	missing := errors.New(`OCI runtime create failed: exec: "sleep": executable file not found in $PATH`)
	for _, tc := range []struct {
		name string
		err  error
		want State
	}{
		{"missing entrypoint", missing, StateUnavailable},
		{"registry text", &pullError{err: missing}, StateUnknown},
		{"inspection text", &imageEngineError{err: missing}, StateUnknown},
		{"registry denied", errors.New("registry denied the pull"), StateUnknown},
		{"engine denied", errors.New("authorization denied a privileged container"), StateUnknown},
		{"unrelated missing path", errors.New("mount source: no such file or directory"), StateUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &testProbes{starts: []testStart{{err: tc.err}}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: ImageContractBlockIO}})
			if report.Images[0].Verdict() != tc.want || (err == nil) != (tc.want == StateUnavailable) {
				t.Fatalf("start evidence: %+v, %v", report, err)
			}
			if !report.Helpers[0].Released {
				t.Fatal("an uncreated resource was left unaccounted")
			}
		})
	}
}

func TestImageDeadlineIdentifiesProvisioningBeforeStart(t *testing.T) {
	for _, tc := range []struct {
		stage string
		err   error
		op    string
	}{
		{"engine", &imageEngineError{context.DeadlineExceeded}, "access the probe image"},
		{"pull", &pullError{context.DeadlineExceeded}, "pull the probe image"},
		{"start", context.DeadlineExceeded, "start the image probe"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			p := &testProbes{starts: []testStart{{err: tc.err}}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "control", Contract: ImageContractRGWMetadata}})
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), tc.op) {
				t.Fatalf("want deadline during %s, got %v", tc.stage, err)
			}
			check := report.Images[0].Checks[0]
			if check.State != StateUnknown || check.Source != SourceHelperStart || !strings.Contains(check.Reason, tc.op) {
				t.Fatalf("deadline during %s misreported: %+v", tc.stage, check)
			}
			if report.Helpers[0].Started || !report.Helpers[0].Released {
				t.Fatalf("deadline misreported as image evidence or outstanding work: %+v", report)
			}
		})
	}
}

func TestImageFailuresRetainCleanupAndHideRawOutput(t *testing.T) {
	private := "private-runtime-detail /sensitive/path secret-token"
	for _, mode := range []string{"partial-start", "probe-error", "malformed", "truncated", "timeout", "cancel", "cleanup-error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctr := &testContainer{id: "owned", exec: func(context.Context, []string) (supervised.Report, error) {
				switch mode {
				case "probe-error":
					return supervised.Report{}, errors.New(private)
				case "cancel":
					cancel()
					return supervised.Report{}, ctx.Err()
				case "truncated":
					return supervised.Report{StdoutTruncated: true, Stdout: []byte(private)}, nil
				case "timeout":
					return supervised.Report{TimedOut: true}, nil
				case "cleanup-error":
					return supervised.Report{Stdout: []byte(`{"key":"tools","state":"observed"}`)}, nil
				default:
					return supervised.Report{Stdout: []byte(private)}, nil
				}
			}}
			start := testStart{ctr: ctr}
			if mode == "partial-start" {
				start.err = errors.New(private)
			}
			if mode == "cleanup-error" {
				ctr.terminateErr = errors.New(private)
			}
			p := &testProbes{starts: []testStart{start}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(ctx, []ImageRequest{{Image: "image", Contract: ImageContractBlockIO}})
			if err == nil || ctr.terminated != 1 || !ctr.terminateCtxLive {
				t.Fatalf("failure lost cleanup: err=%v ctr=%+v", err, ctr)
			}
			data, marshalErr := json.Marshal(report)
			if marshalErr != nil || strings.Contains(string(data), private) || strings.Contains(err.Error(), private) {
				t.Fatalf("raw error/output leaked: %s, %v", data, err)
			}
			if report.Helpers[0].Released != (mode != "cleanup-error") {
				t.Fatalf("unconfirmed cleanup counted as released: %+v", report.Helpers)
			}
			if mode != "cleanup-error" && report.Images[0].Verdict() != StateUnknown {
				t.Fatalf("inconclusive failure judged the image: %+v", report.Images)
			}
		})
	}
}

func TestImageHelperInconclusiveResultsStayUnknown(t *testing.T) {
	for _, contract := range []ImageContract{ImageContractCapture, ImageContractNetem} {
		valid := `{"missing":[],"broken":[]}`
		if contract == ImageContractCapture {
			valid = `{"uid":1000,"euid":1000,"missing":[],"version":[0,"tcpdump version 4.99.5",""],"filter":[0,"compiled",""]}`
		}
		for _, tc := range []struct {
			name string
			run  supervised.Report
		}{
			{"killed", supervised.Report{ExitCode: 137}},
			{"killed after output", supervised.Report{ExitCode: 137, Stdout: []byte(valid)}},
			{"script failure", supervised.Report{ExitCode: 1}},
			{"malformed", supervised.Report{Stdout: []byte("private probe diagnostic")}},
			{"incomplete object", supervised.Report{Stdout: []byte(`{}`)}},
			{"null", supervised.Report{Stdout: []byte(`null`)}},
			{"truncated stdout", supervised.Report{Stdout: []byte(valid), StdoutTruncated: true}},
			{"truncated stderr", supervised.Report{Stdout: []byte(valid), StderrTruncated: true}},
			{"timeout", supervised.Report{TimedOut: true}},
		} {
			t.Run(string(contract)+"/"+tc.name, func(t *testing.T) {
				command := func(context.Context, []string) (supervised.Report, error) { return tc.run, nil }
				ctr := &testContainer{id: "owned", exec: command, run: command}
				p := &testProbes{starts: []testStart{{ctr: ctr}}}
				report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: contract}})
				if err == nil || report.Images[0].Verdict() != StateUnknown || report.Images[0].Checks[0].Kind != "" {
					t.Fatalf("inconclusive result judged the image: report=%+v err=%v", report.Images[0], err)
				}
				if ctr.terminated != 1 || !ctr.terminateCtxLive || !report.Helpers[0].Released {
					t.Fatalf("inconclusive probe lost cleanup: %+v", report.Helpers)
				}
				data, marshalErr := json.Marshal(report)
				if marshalErr != nil || strings.Contains(string(data), "private probe diagnostic") || strings.Contains(err.Error(), "private probe diagnostic") {
					t.Fatal("probe diagnostic escaped the report boundary")
				}
			})
		}
	}
}

// A conclusive supervisor refusal must not be erased by successful raw cache
// lookups, and a failed raw lookup must not erase a completed supervisor check.
func TestImageCacheKeepsSupervisorAndLookupResultsIndependent(t *testing.T) {
	valid := "rename=1\nflock=1\nbinary=1\nplugin=1\n"
	for _, tc := range []struct {
		name                        string
		supervisorErr               error
		raw                         supervised.Report
		wantSupervisor, wantLookups State
		wantErr                     bool
	}{
		{"missing process API", &supervised.ExitError{Code: supervised.PythonCapabilityExit}, supervised.Report{Stdout: []byte(valid)}, StateUnavailable, StateObserved, false},
		{"unknown supervisor", errors.New("private supervisor diagnostic"), supervised.Report{Stdout: []byte(valid)}, StateUnknown, StateObserved, true},
		{"missing process API and malformed lookup", &supervised.ExitError{Code: supervised.PythonCapabilityExit}, supervised.Report{Stdout: []byte("private invalid lookup")}, StateUnavailable, StateUnknown, true},
		{"working supervisor and malformed lookup", nil, supervised.Report{Stdout: []byte("private invalid lookup")}, StateObserved, StateUnknown, true},
		{"working supervisor and timed-out lookup", nil, supervised.Report{TimedOut: true}, StateObserved, StateUnknown, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runCalls, rawCalls := 0, 0
			ctr := &testContainer{id: "owned", run: func(_ context.Context, argv []string) (supervised.Report, error) {
				runCalls++
				if !slices.Equal(argv, []string{"python3", "-I", "-c", "pass"}) {
					t.Fatalf("not the shared supervisor probe: %v", argv)
				}
				return supervised.Report{}, tc.supervisorErr
			}, exec: func(_ context.Context, argv []string) (supervised.Report, error) {
				rawCalls++
				if !slices.Equal(argv, rbdcache.ImageProbeArgv()) {
					t.Fatalf("not the shared cache lookup: %v", argv)
				}
				return tc.raw, nil
			}}
			p := &testProbes{starts: []testStart{{ctr: ctr}}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: ImageContractImmutableObjectCache}})
			if (err != nil) != tc.wantErr || runCalls != 1 || rawCalls != 1 {
				t.Fatalf("independent probes: run=%d exec=%d err=%v", runCalls, rawCalls, err)
			}
			if len(report.Images[0].Checks) != 5 {
				t.Fatalf("cache requirements missing: %+v", report.Images[0])
			}
			for i, check := range report.Images[0].Checks {
				want := tc.wantLookups
				if i == 0 {
					if check.Key != CheckKeyImagePython {
						t.Fatalf("first cache check is %s", check.Key)
					}
					want = tc.wantSupervisor
				}
				if check.State != want || want == StateUnavailable && check.Kind != KindImage {
					t.Fatalf("check %s state=%s kind=%s want=%s", check.Key, check.State, check.Kind, want)
				}
			}
			if ctr.terminated != 1 || !report.Helpers[0].Released {
				t.Fatal("probe cleanup was lost")
			}
			data, marshalErr := json.Marshal(report)
			if marshalErr != nil || strings.Contains(string(data), "private") || err != nil && strings.Contains(err.Error(), "private") {
				t.Fatal("raw diagnostic escaped image report")
			}
		})
	}
}

func TestImageCacheRawCancellationKeepsSupervisorResult(t *testing.T) {
	ctr := &testContainer{id: "owned", run: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{}, nil
	}, exec: func(context.Context, []string) (supervised.Report, error) {
		return supervised.Report{}, context.Canceled
	}}
	p := &testProbes{starts: []testStart{{ctr: ctr}}}
	report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "image", Contract: ImageContractImmutableObjectCache}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("raw cancellation cause lost: %v", err)
	}
	for i, check := range report.Images[0].Checks {
		want := StateUnknown
		if i == 0 {
			want = StateObserved
		}
		if check.State != want {
			t.Fatalf("cancellation overwrote completed check: %+v", check)
		}
	}
	if ctr.terminated != 1 || !ctr.terminateCtxLive || !report.Helpers[0].Released {
		t.Fatal("canceled lookup lost cleanup")
	}
}

func TestOfflineImageRequirements(t *testing.T) {
	for _, tc := range []struct {
		contract ImageContract
		tools    []string
	}{
		{ImageContractMonitorValidation, []string{"ceph-kvstore-tool", "ceph-monstore-tool", "sh", "cat"}},
		{ImageContractObjectstoreTool, []string{"ceph-objectstore-tool"}},
		{ImageContractBluestoreTool, []string{"ceph-bluestore-tool"}},
		{ImageContractMonstoreTool, []string{"ceph-monstore-tool"}},
		{ImageContractKVStoreTool, []string{"ceph-kvstore-tool"}},
	} {
		for output, want := range map[string]State{"found\n": StateObserved, "missing\n": StateUnavailable, "": StateUnknown} {
			t.Run(string(tc.contract)+"/"+string(want), func(t *testing.T) {
				var seen []string
				ctr := &testContainer{id: "owned", exec: func(_ context.Context, argv []string) (supervised.Report, error) {
					if len(argv) != 5 || !slices.Equal(argv[:4], []string{"python3", "-I", "-c", offlineLookup}) {
						t.Fatalf("unexpected lookup %v", argv)
					}
					seen = append(seen, argv[4])
					return supervised.Report{Stdout: []byte(output)}, nil
				}, run: func(_ context.Context, argv []string) (supervised.Report, error) {
					if !slices.Equal(argv, []string{"python3", "-I", "-c", "pass"}) {
						t.Fatal(argv)
					}
					return supervised.Report{}, nil
				}}
				p := &testProbes{starts: []testStart{{ctr: ctr}}}
				report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "caller/toolkit", Contract: tc.contract}})
				result := report.Images[0]
				if !slices.Equal(seen, tc.tools) || result.Verdict() != want || result.Checks[0].State != StateObserved || (err != nil) != (want == StateUnknown) || ctr.terminated != 1 || !report.Helpers[0].Released {
					t.Fatalf("tools %v report %+v error %v", seen, report, err)
				}
				for _, check := range result.Checks[1:] {
					if check.State != want || want == StateUnavailable && check.Kind != KindImage {
						t.Fatal(check)
					}
				}
			})
		}
	}
}

func TestOfflineLookupNeedsPython(t *testing.T) {
	ctr := &testContainer{id: "owned", run: reply("", 127, ""), exec: func(context.Context, []string) (supervised.Report, error) {
		t.Fatal("ran lookup without Python")
		return supervised.Report{}, nil
	}}
	p := &testProbes{starts: []testStart{{ctr: ctr}}}
	report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "toolkit", Contract: ImageContractMonitorValidation}})
	if err != nil || report.Images[0].Verdict() != StateUnavailable || ctr.terminated != 1 {
		t.Fatalf("%+v %v", report, err)
	}
	for _, check := range report.Images[0].Checks {
		if check.Key != CheckKeyImagePython && (check.State != StateNotRun || check.Source != SourceHelperProbe || !strings.Contains(check.Reason, "python3") || check.Guidance == "") {
			t.Fatalf("dependent check: %+v", check)
		}
	}
}

func TestImageStartCategories(t *testing.T) {
	for _, contract := range []ImageContract{ImageContractBlockIO, ImageContractZoneBoundary} {
		for _, tc := range []struct{ failure, want, other error }{
			{&pullError{errors.New("registry denied")}, ceph.ErrImageCapability, ceph.ErrEnvironmentUnavailable},
			{errors.New("start failed"), ceph.ErrEnvironmentUnavailable, ceph.ErrImageCapability},
			{&imageEngineError{errors.New("inspect failed")}, ceph.ErrEnvironmentUnavailable, ceph.ErrImageCapability},
		} {
			p := &testProbes{starts: []testStart{{err: tc.failure}, {err: tc.failure}}}
			_, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "probe", Contract: contract}})
			if !errors.Is(err, tc.want) || errors.Is(err, tc.other) || errors.Is(err, ceph.ErrNativeFailure) {
				t.Errorf("%s %v: %v", contract, tc.failure, err)
			}
		}
	}
}

// Every contract has checks and exactly one way to run them: a probe with its
// container options, or an observation of its own.
func TestImageContractsAreComplete(t *testing.T) {
	for name, contract := range imageContracts {
		if len(contract.checks) == 0 {
			t.Errorf("%s has no checks", name)
		}
		if (contract.probe == nil) == (contract.observe == nil) {
			t.Errorf("%s needs either a probe or an observation", name)
		}
		if (contract.probe == nil) != (contract.options == nil) {
			t.Errorf("%s needs container options exactly with a probe", name)
		}
	}
}

// A start failure names the stage that failed for a contract with one
// container and for the zone contract with two.
func TestImageStartFailureNamesItsStage(t *testing.T) {
	for _, contract := range []ImageContract{ImageContractBlockIO, ImageContractZoneBoundary} {
		for want, failure := range map[string]error{
			"the engine could not pull the probe image":   &pullError{errors.New("registry denied")},
			"the engine could not access the probe image": &imageEngineError{errors.New("inspect failed")},
			"the engine could not start the image probe":  errors.New("start failed"),
		} {
			p := &testProbes{starts: []testStart{{err: failure}, {err: failure}}}
			report, err := (checker{probes: func() prober { return p }}).checkImages(t.Context(), []ImageRequest{{Image: "probe", Contract: contract}})
			check := report.Images[0].Checks[0]
			if err == nil || check.State != StateUnknown || check.Source != SourceHelperStart || check.Reason != want {
				t.Errorf("%s: %+v, %v, want %q", contract, check, err, want)
			}
		}
	}
}
