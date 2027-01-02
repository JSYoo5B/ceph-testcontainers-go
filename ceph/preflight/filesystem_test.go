package preflight

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/krbdconfig"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

func TestFilesystemInvalidBeforeStart(t *testing.T) {
	type unrecognized struct{ krbd.Ext4 }
	for _, value := range []krbd.Filesystem{
		(*krbd.Ext4)(nil), (*krbd.XFS)(nil), krbd.XFS{SizeMiB: 512, Source: &krbd.SnapshotSource{}},
		unrecognized{},
		krbd.Ext4{SizeMiB: 64},
		krbd.Ext4{FormatImage: "registry.example/private-formatter:v1", Source: &krbd.SnapshotSource{Pool: "pool", Image: "base", Snapshot: "snap"}},
	} {
		request := kernelRequest()
		request.Filesystem = value
		probes := &testProbes{starts: []testStart{{ctr: &testContainer{}}}}
		report, err := probeChecker(linuxEngine(), probes, cephRun()).check(t.Context(), request)
		if !errors.Is(err, ceph.ErrInvalidRequest) || report != nil || probes.started != 0 {
			t.Fatalf("%T: %v %v starts %d", value, report, err, probes.started)
		}
	}
}

func TestFilesystemInspectLevel(t *testing.T) {
	request := Request{Filesystem: krbd.Ext4{SizeMiB: 64, FormatImage: "registry.example/private-formatter:v1"}}
	probes := &testProbes{}
	checker := probeChecker(linuxEngine(), probes, cephRun())
	if report, err := checker.check(t.Context(), request); !errors.Is(err, ceph.ErrInvalidRequest) || report != nil {
		t.Fatalf("filesystem without RBD: %v %v", report, err)
	}
	request.Capabilities = []Capability{CapabilityKernelRBD}
	report, err := checker.check(t.Context(), request)
	if err != nil || len(report.Helpers) != 0 || report.state(CheckKeyKernelRBDFilesystem) != StateNotRun || report.state(CheckKeyKernelRBDFormatter) != StateNotRun || report.Verdict(CapabilityKernelRBD) != StateUnknown {
		t.Fatalf("inspect: %v %v", report, err)
	}
	decoded, _ := roundTripReport(t, report)
	op := Operation{Capability: CapabilityKernelRBD, RBD: RBDProbe{Mode: "fresh", Filesystem: "ext4"}}
	got := decoded.Coverage(op)
	if decoded.RBD != op.RBD || got.Complete || got.Verdict != StateUnknown || len(got.CollectionFailures) != 0 ||
		!slices.Contains(got.Gaps, CoverageGap{CheckKeyKernelRBDFormatter, "inspect-only"}) {
		t.Fatalf("inspect: %+v", got)
	}
}

func TestFilesystemChecks(t *testing.T) {
	btrfs := krbd.Btrfs{SizeMiB: 512, FormatImage: "registry.example/private-formatter:v1"}
	xfs := krbd.XFS{SizeMiB: 512, FormatImage: "registry.example/private-formatter:v1"}
	fresh := krbd.Ext4{SizeMiB: 64, FormatImage: "registry.example/private-formatter:v1"}
	clone := krbd.Ext4{Source: &krbd.SnapshotSource{Pool: "pool", Image: "private-seed", Snapshot: "private-base"}}
	for name, tc := range map[string]struct {
		value              krbd.Filesystem
		registration       string
		readExit, toolExit int
		cancel             bool
		fs, tool, verdict  State
		failure            error
	}{
		"btrfs":                {value: btrfs, registration: "btrfs", fs: StateObserved, tool: StateObserved, verdict: StateObserved},
		"btrfs clone":          {value: krbd.Btrfs{Source: clone.Source}, registration: "btrfs", fs: StateObserved, verdict: StateObserved},
		"no temporary FSIDs":   {value: krbd.Btrfs{Source: clone.Source}, fs: StateUnavailable, verdict: StateUnavailable},
		"btrfs missing tool":   {value: btrfs, registration: "btrfs", fs: StateObserved, toolExit: krbdconfig.FormatterMissing, tool: StateUnavailable, verdict: StateUnavailable},
		"xfs":                  {value: xfs, registration: "xfs", fs: StateObserved, tool: StateObserved, verdict: StateObserved},
		"xfs missing":          {value: xfs, registration: "ext4", fs: StateUnavailable, tool: StateObserved, verdict: StateUnavailable},
		"xfs failed read":      {value: xfs, registration: "xfs", readExit: 1, fs: StateUnknown, tool: StateObserved, verdict: StateUnknown, failure: ceph.ErrNativeFailure},
		"xfs clone":            {value: krbd.XFS{Source: clone.Source}, registration: "xfs", fs: StateObserved, verdict: StateObserved},
		"raw":                  {verdict: StateObserved},
		"clone":                {value: &clone, registration: "ext4", fs: StateObserved, verdict: StateObserved},
		"fresh":                {value: fresh, registration: "nodev\tproc\n\text4\n", fs: StateObserved, tool: StateObserved, verdict: StateObserved},
		"unregistered":         {value: fresh, registration: "ext4dev", fs: StateUnavailable, tool: StateObserved, verdict: StateUnavailable},
		"failed with match":    {value: fresh, registration: "ext4", readExit: 1, fs: StateUnknown, tool: StateObserved, verdict: StateUnknown, failure: ceph.ErrNativeFailure},
		"failed without match": {value: fresh, readExit: 1, fs: StateUnknown, tool: StateObserved, verdict: StateUnknown, failure: ceph.ErrNativeFailure},
		"incompatible helper":  {value: krbd.Ext4{SizeMiB: 64, FormatImage: fresh.FormatImage, FormatterMode: krbd.FormatterFailAfter}, registration: "ext4", toolExit: krbdconfig.FormatterMissing, fs: StateObserved, tool: StateUnavailable, verdict: StateUnavailable},
		"missing tool":         {value: fresh, registration: "ext4", toolExit: krbdconfig.FormatterMissing, fs: StateObserved, tool: StateUnavailable, verdict: StateUnavailable},
		"lookup failed":        {value: fresh, registration: "ext4", toolExit: 127, fs: StateObserved, tool: StateUnknown, verdict: StateUnknown, failure: ceph.ErrNativeFailure},
		"lookup cancelled":     {value: fresh, registration: "ext4", cancel: true, fs: StateObserved, tool: StateUnknown, verdict: StateUnknown, failure: context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			request := kernelRequest()
			request.Filesystem = tc.value
			client := &testContainer{id: "mapping", run: func(_ context.Context, argv []string) (supervised.Report, error) {
				if slices.Equal(argv, kernelclient.ProbeCommand(kernelclient.RBD)) {
					return supervised.Report{Stdout: []byte(kernelOutput(kernelclient.RBD, nil))}, nil
				}
				expected := []string{"cat", "/proc/filesystems"}
				if b, ok := tc.value.(krbd.Btrfs); ok && b.Source != nil {
					expected = []string{"sh", "-c", "if test -r /sys/fs/btrfs/features/temp_fsid; then cat /proc/filesystems; fi"}
				}
				if !slices.Equal(argv, expected) || tc.fs == "" {
					t.Fatalf("unexpected command: %v", argv)
				}
				return supervised.Report{Stdout: []byte(tc.registration), ExitCode: tc.readExit}, nil
			}}
			probes := &testProbes{starts: []testStart{{ctr: client}}}
			if tc.tool != "" {
				formatter := &testContainer{id: "formatter", exec: func(_ context.Context, argv []string) (supervised.Report, error) {
					tool := "mkfs.ext4"
					if _, ok := tc.value.(krbd.Btrfs); ok {
						tool = "mkfs.btrfs"
					}
					if _, ok := tc.value.(krbd.XFS); ok {
						tool = "mkfs.xfs && command -v dd && dd if=/dev/null of=/dev/null bs=1M conv=sparse"
					}
					if f, ok := tc.value.(krbd.Ext4); ok && f.FormatterMode != krbd.FormatterNormal {
						tool = "fs-format && command -v mkfs.ext4 && fs-format --help | grep -qw -e '" + string(f.FormatterMode) + "'"
					}
					if !slices.Equal(argv, []string{"sh", "-c", "command -v " + tool + " || exit 42"}) {
						t.Fatalf("unexpected command: %v", argv)
					}
					if tc.cancel {
						cancel()
					}
					return supervised.Report{ExitCode: tc.toolExit}, nil
				}}
				probes.starts = append(probes.starts, testStart{ctr: formatter})
			}
			if tc.cancel {
				request.Capabilities = []Capability{CapabilityKernelRBD}
			} else {
				probes.starts = append(probes.starts, testStart{ctr: kernelHelper("tree", map[kernelclient.Client]string{kernelclient.CephFS: kernelOutput(kernelclient.CephFS, nil)})})
			}
			report, err := probeChecker(linuxEngine(), probes, cephRun()).check(ctx, request)
			if !errors.Is(err, tc.failure) || report == nil || report.Verdict(CapabilityKernelRBD) != tc.verdict || (!tc.cancel && report.Verdict(CapabilityKernelCephFS) != StateObserved) {
				t.Fatalf("verdict: %v %v", report, err)
			}
			requireShareable(t, report, err)
			decoded, data := roundTripReport(t, report)
			for _, secret := range []string{"registry.example/private-formatter", "ceph:v1", "private-seed", "private-base"} {
				if strings.Contains(data, secret) || strings.Contains(decoded.String(), secret) {
					t.Fatalf("report contains caller input %q", secret)
				}
			}
			checkFilesystemCoverage(t, decoded, tc.value, tc.tool, tc.verdict)
			for key, want := range map[CheckKey]State{CheckKeyKernelRBDFilesystem: tc.fs, CheckKeyKernelRBDFormatter: tc.tool, CheckKeyKernelRBDDriver: StateObserved} {
				got, ok := decoded.Lookup(key)
				if ok != (want != "") || got.State != want || (want == StateUnavailable && ((key == CheckKeyKernelRBDFormatter) != (got.Kind == KindImage))) {
					t.Fatalf("%s: %+v want %s", key, got, want)
				}
			}
			if len(report.Helpers) != len(probes.starts) {
				t.Fatalf("helpers %+v", report.Helpers)
			}
			for _, start := range probes.starts {
				if start.ctr.terminated != 1 || !start.ctr.terminateCtxLive {
					t.Fatalf("helper cleanup: %+v", start.ctr)
				}
			}
		})
	}
}

// Compare against the fixture inputs, including probes with identical keys.
func checkFilesystemCoverage(t *testing.T, r *Report, fs krbd.Filesystem, tool, verdict State) {
	t.Helper()
	want := RBDProbe{Mode: "raw"}
	switch fs.(type) {
	case krbd.Ext4, *krbd.Ext4:
		want.Filesystem = "ext4"
	case krbd.XFS:
		want.Filesystem = "xfs"
	case krbd.Btrfs:
		want.Filesystem = "btrfs"
	}
	if fs != nil {
		want.Mode = "clone"
		if tool != "" {
			want.Mode = "fresh"
		}
	}
	if r.RBD != want || !strings.Contains(r.String(), strings.TrimSpace("kernel RBD probe: "+want.Mode+" "+want.Filesystem)) {
		t.Fatalf("want %+v, got %s", want, r)
	}
	for _, probe := range []RBDProbe{
		{Mode: "raw"}, {Mode: "clone", Filesystem: "ext4"}, {Mode: "fresh", Filesystem: "ext4"},
		{Mode: "clone", Filesystem: "xfs"}, {Mode: "fresh", Filesystem: "xfs"},
		{Mode: "clone", Filesystem: "btrfs"}, {Mode: "fresh", Filesystem: "btrfs"},
	} {
		got := r.Coverage(Operation{Capability: CapabilityKernelRBD, RBD: probe})
		if probe == want {
			if !got.Complete || got.Verdict != verdict {
				t.Fatalf("matching probe: %+v", got)
			}
			continue
		}
		if got.Complete || got.Verdict != StateUnknown || !slices.Contains(got.Gaps, CoverageGap{CheckKeyKernelRBDFilesystem, "different-rbd-probe"}) {
			t.Fatalf("requested %+v after %+v: %+v", probe, want, got)
		}
		if probe.Mode == "fresh" && want.Mode != "fresh" && !slices.Contains(got.Gaps, CoverageGap{CheckKeyKernelRBDFormatter, "missing"}) {
			t.Fatalf("missing formatter: %+v", got)
		}
	}
	older := *r
	older.RBD = RBDProbe{}
	decoded, _ := roundTripReport(t, &older)
	got := decoded.Coverage(Operation{Capability: CapabilityKernelRBD, RBD: want})
	if decoded.Verdict(CapabilityKernelRBD) != verdict || got.Complete || !slices.Contains(got.Gaps, CoverageGap{CheckKeyKernelRBDFilesystem, "missing-rbd-probe"}) {
		t.Fatalf("inferred probe from old report: %+v", got)
	}
	if cephfs := decoded.Coverage(Operation{Capability: CapabilityKernelCephFS}); cephfs.Requested && (!cephfs.Complete || cephfs.Verdict != StateObserved) {
		t.Fatalf("lost CephFS evidence: %+v", cephfs)
	}
}
