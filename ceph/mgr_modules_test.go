package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestMGRModulesReportMembershipAndNativeDependencies(t *testing.T) {
	ctr := newMGRModuleFixture()
	ctr.canRun["mirroring"] = false
	modules, err := readMGRModules(t.Context(), mgrModuleCluster(ctr).conn().ceph)
	if err != nil {
		t.Fatal(err)
	}
	rbd, ok := findMGRModule(modules, "rbd_support")
	if !ok || !rbd.Enabled || !rbd.AlwaysOn || !rbd.Available || !rbd.CanRun {
		t.Fatalf("always-on membership/dependencies lost: %+v", rbd)
	}
	mirror, ok := findMGRModule(modules, "mirroring")
	if !ok || mirror.Enabled || mirror.AlwaysOn || !mirror.Available || mirror.CanRun || mirror.ErrorString == "" {
		t.Fatalf("cannot-run metadata lost: %+v", mirror)
	}
	if modules[0].Name != "mirroring" {
		t.Fatal("module listing is not sorted")
	}
}

// A force-disabled module stays always on and is not enabled.
func TestMGRModulesReportForceDisabledModules(t *testing.T) {
	ctr := newMGRModuleFixture()
	ctr.forceDisabled["rbd_support"] = true
	modules, err := readMGRModules(t.Context(), mgrModuleCluster(ctr).conn().ceph)
	if err != nil {
		t.Fatal(err)
	}
	if rbd, ok := findMGRModule(modules, "rbd_support"); !ok || rbd.Enabled || !rbd.AlwaysOn || !rbd.ForceDisabled {
		t.Fatalf("force-disabled module: %+v", rbd)
	}
	if volumes, ok := findMGRModule(modules, "volumes"); !ok || !volumes.Enabled || !volumes.AlwaysOn || volumes.ForceDisabled {
		t.Fatalf("another always-on module: %+v", volumes)
	}
}

func TestWaitMGRModuleReadyProbesCommandsAndStopsOnClosedOrCanceled(t *testing.T) {
	ctr := newMGRModuleFixture()
	c := mgrModuleCluster(ctr)
	if err := observeWaitCluster(c).WaitMGRModuleReady(t.Context(), "rbd_support"); err != nil || ctr.probes != 2 {
		t.Fatal("readiness skipped actual commands", err)
	}
	if err := observeWaitCluster(c).WaitMGRModuleReady(t.Context(), "volumes"); err != nil || ctr.probes != 3 {
		t.Fatal("volumes readiness skipped command", err)
	}
	if err := observeWaitCluster(c).WaitMGRModuleReady(t.Context(), "mirroring"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("a module without a probe was not refused", err)
	}
	c.closed = true
	before := len(ctr.calls)
	if err := observeWaitCluster(c).WaitMGRModuleReady(t.Context(), "rbd_support"); err == nil || len(ctr.calls) != before {
		t.Fatal("terminated cluster was polled")
	}
	c.closed = false
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := observeWaitCluster(c).WaitMGRModuleReady(ctx, "rbd_support"); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled readiness succeeded", err)
	}
}

func mgrModuleCluster(ctr testcontainers.Container) *Container {
	return &Container{Container: ctr, settings: options{startupTimeout: time.Second}}
}

type mgrModuleFixture struct {
	testcontainers.Container
	enabled, always, forceDisabled map[string]bool
	canRun                         map[string]bool
	calls                          [][]string
	rawDump                        string
	probes                         int
}

func newMGRModuleFixture() *mgrModuleFixture {
	return &mgrModuleFixture{enabled: map[string]bool{"mirroring": false, "rbd_support": true, "volumes": true}, always: map[string]bool{"rbd_support": true, "volumes": true}, forceDisabled: map[string]bool{}, canRun: map[string]bool{"mirroring": true, "rbd_support": true, "volumes": true}}
}

// Exec answers the read-only commands of the module observation and of
// WaitMGRModuleReady. The module override tests live in package override.
func (ctr *mgrModuleFixture) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	args = slices.Clone(args[3:])
	ctr.calls = append(ctr.calls, args)
	var result any
	if slices.Equal(args, []string{"mgr", "module", "ls", "--format", "json"}) {
		enabled, always, force := []string{}, []string{}, []string{}
		disabled := []map[string]any{}
		for name, on := range ctr.enabled {
			if ctr.always[name] {
				always = append(always, name)
			} else if on {
				enabled = append(enabled, name)
			} else {
				disabled = append(disabled, map[string]any{"name": name})
			}
			if ctr.forceDisabled[name] {
				force = append(force, name)
			}
		}
		result = map[string]any{"enabled_modules": enabled, "always_on_modules": always, "force_disabled_modules": force, "disabled_modules": disabled}
	} else if slices.Equal(args, []string{"mgr", "dump", "--format", "json"}) {
		enabled := []string{}
		metadata := []map[string]any{}
		for name, on := range ctr.enabled {
			if on && !ctr.always[name] {
				enabled = append(enabled, name)
			}
		}
		for name, runnable := range ctr.canRun {
			diagnostic := ""
			if !runnable {
				diagnostic = "missing native dependency"
			}
			metadata = append(metadata, map[string]any{"name": name, "can_run": runnable, "error_string": diagnostic})
		}
		result = map[string]any{"available": true, "modules": enabled, "available_modules": metadata}
		if ctr.rawDump != "" {
			result = json.RawMessage(ctr.rawDump)
		}
	} else if slices.Equal(args, []string{"rbd", "task", "list", "--format", "json"}) || slices.Equal(args, []string{"fs", "volume", "ls", "--format", "json"}) {
		ctr.probes++
		result = []any{}
	} else if slices.Equal(args, []string{"rbd", "mirror", "snapshot", "schedule", "list", "--format", "json"}) {
		ctr.probes++
		result = map[string]any{}
	} else {
		return 0, nil, fmt.Errorf("unexpected MGR fixture command: %v", args)
	}
	output, err := json.Marshal(result)
	if err != nil {
		return 0, nil, err
	}
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	binary.BigEndian.PutUint32(header[4:], uint32(len(output)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.Write(output)
	return 0, &stream, nil
}

func TestReadMGRModulesCommandOrderAndMerge(t *testing.T) {
	cli := &fakeCLI{replies: map[string][]byte{mgrModuleLsCmd: []byte(mgrModuleLsBody), mgrDumpCmd: []byte(mgrDumpBody)}}
	got, err := readMGRModules(context.Background(), cli.run)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cli.calls, []string{mgrModuleLsCmd, mgrDumpCmd}) {
		t.Fatalf("calls = %q", cli.calls)
	}
	want := []MGRModuleState{
		{Name: "balancer", Enabled: true, AlwaysOn: true, Available: true, CanRun: true},
		{Name: "dashboard", Enabled: true, Available: true, CanRun: true},
		{Name: "zabbix", Available: true, ErrorString: "missing"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("modules = %+v", got)
	}
}

// The override wait tells a respawned active MGR from the replaced one by the
// gid of the same dump that its module membership was combined with.
func TestReadMGRModuleSnapshotReportsTheActiveGIDOfItsDump(t *testing.T) {
	withGID := strings.Replace(mgrDumpBody, `{"available":true,`, `{"available":true,"active_gid":4127,`, 1)
	cli := &fakeCLI{replies: map[string][]byte{mgrModuleLsCmd: []byte(mgrModuleLsBody), mgrDumpCmd: []byte(withGID)}}
	snapshot, err := readMGRModuleSnapshot(context.Background(), cli.run)
	if err != nil || snapshot.activeGID != 4127 || len(snapshot.modules) != 3 {
		t.Fatalf("snapshot = %+v, %v", snapshot, err)
	}
	cli = &fakeCLI{replies: map[string][]byte{mgrModuleLsCmd: []byte(mgrModuleLsBody), mgrDumpCmd: []byte(mgrDumpBody)}}
	if snapshot, err := readMGRModuleSnapshot(context.Background(), cli.run); err != nil || snapshot.activeGID != 0 {
		t.Fatalf("a dump without active_gid = %+v, %v", snapshot, err)
	}
}

func TestReadMGRModulesFailureAttribution(t *testing.T) {
	boom := errors.New("boom")
	cli := &fakeCLI{errs: map[string]error{mgrModuleLsCmd: boom}, replies: map[string][]byte{mgrDumpCmd: []byte(mgrDumpBody)}}
	if got, err := readMGRModules(context.Background(), cli.run); got != nil || err != boom || len(cli.calls) != 1 {
		t.Fatalf("module ls error = %v, %v, calls %q", got, err, cli.calls)
	}
	cli = &fakeCLI{errs: map[string]error{mgrDumpCmd: boom}, replies: map[string][]byte{mgrModuleLsCmd: []byte(mgrModuleLsBody)}}
	if got, err := readMGRModules(context.Background(), cli.run); got != nil || err != boom || len(cli.calls) != 2 {
		t.Fatalf("mgr dump error = %v, %v, calls %q", got, err, cli.calls)
	}
}

func TestReadMGRModulesRejectsIncompleteEvidence(t *testing.T) {
	const (
		listing    = "decode MGR module membership"
		badName    = "invalid native MGR module name"
		repeated   = "duplicate native MGR module membership"
		badForce   = "invalid force-disabled MGR module membership"
		dump       = "decode active MGR module metadata"
		metadata   = "invalid or duplicate advertised MGR module metadata"
		unexpected = "differs from configured membership"
		changed    = "membership changed while reading"
	)
	for name, c := range map[string]struct{ want, ls, dump string }{
		"ls null":                         {listing, `null`, mgrDumpBody},
		"ls empty":                        {listing, `{}`, mgrDumpBody},
		"ls missing enabled":              {listing, `{"always_on_modules":[],"disabled_modules":[]}`, mgrDumpBody},
		"ls missing always_on":            {listing, `{"enabled_modules":[],"disabled_modules":[]}`, mgrDumpBody},
		"ls missing disabled":             {listing, `{"enabled_modules":[],"always_on_modules":[]}`, mgrDumpBody},
		"ls null enabled":                 {listing, `{"enabled_modules":null,"always_on_modules":[],"disabled_modules":[]}`, mgrDumpBody},
		"ls malformed":                    {listing, `{`, mgrDumpBody},
		"ls bad enabled name":             {badName, `{"enabled_modules":["Bad Name"],"always_on_modules":[],"disabled_modules":[]}`, mgrDumpBody},
		"ls bad disabled name":            {badName, `{"enabled_modules":[],"always_on_modules":[],"disabled_modules":[{"name":"bad name"}]}`, mgrDumpBody},
		"ls enabled and always on":        {repeated, `{"enabled_modules":["balancer"],"always_on_modules":["balancer"],"disabled_modules":[]}`, mgrDumpBody},
		"ls force-disabled not always on": {badForce, `{"enabled_modules":["dashboard"],"always_on_modules":["balancer"],"force_disabled_modules":["dashboard"],"disabled_modules":[]}`, mgrDumpBody},
		"ls force-disabled twice":         {badForce, `{"enabled_modules":["dashboard"],"always_on_modules":["balancer"],"force_disabled_modules":["balancer","balancer"],"disabled_modules":[]}`, mgrDumpBody},
		"dump null":                       {dump, mgrModuleLsBody, `null`},
		"dump missing available":          {dump, mgrModuleLsBody, `{"modules":[],"available_modules":[]}`},
		"dump missing modules":            {dump, mgrModuleLsBody, `{"available":true,"available_modules":[]}`},
		"dump missing available_modules":  {dump, mgrModuleLsBody, `{"available":true,"modules":[]}`},
		"dump unavailable":                {"active MGR is not available", mgrModuleLsBody, `{"available":false,"modules":[],"available_modules":[]}`},
		"dump missing can_run":            {metadata, mgrModuleLsBody, `{"available":true,"modules":["dashboard"],"available_modules":[{"name":"dashboard"}]}`},
		"dump module advertised twice":    {metadata, mgrModuleLsBody, `{"available":true,"modules":["dashboard"],"available_modules":[{"name":"dashboard","can_run":true},{"name":"dashboard","can_run":true}]}`},
		"dump unknown module":             {unexpected, mgrModuleLsBody, `{"available":true,"modules":["dashboard"],"available_modules":[{"name":"other","can_run":true}]}`},
		"dump unknown loaded module":      {changed, mgrModuleLsBody, `{"available":true,"modules":["dashboard","other"],"available_modules":[]}`},
		"dump enabled not loaded":         {changed, mgrModuleLsBody, `{"available":true,"modules":[],"available_modules":[]}`},
	} {
		t.Run(name, func(t *testing.T) {
			cli := &fakeCLI{replies: map[string][]byte{mgrModuleLsCmd: []byte(c.ls), mgrDumpCmd: []byte(c.dump)}}
			if got, err := readMGRModules(t.Context(), cli.run); got != nil || err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %+v, %v; want an error with %q", got, err, c.want)
			}
		})
	}
}
