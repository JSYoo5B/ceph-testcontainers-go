package cephfs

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

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

type stoppedMDSControl struct {
	testcontainers.Container
	native, quorum map[string]any
	pools          []any
	calls          []string
	raw, fail      string
	hook           func(string)
	terminated     int
}

func (n *stoppedMDSControl) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	call := strings.Join(clustertest.ModuleArgs(args), " ")
	n.calls = append(n.calls, call)
	var output string
	switch {
	case call == "mds fail 11", strings.HasPrefix(call, "auth del mds.target-"):
	case call == "quorum_status --format json":
		output = coldMDSTestJSON(n.quorum)
	case call == "fs dump --format json":
		output = coldMDSTestJSON(n.native)
		if n.raw != "" {
			output = n.raw
		}
	case call == "osd pool ls detail --format json":
		output = coldMDSTestJSON(n.pools)
	case call == "auth ls --format json":
		output = `{"auth_dump":[]}`
	case strings.HasPrefix(call, "auth get-or-create mds."):
		output = "key = never-log-stopped-mds-auth\n"
	case strings.HasPrefix(call, "fs set target standby_count_wanted "):
		var value int
		if _, err := fmt.Sscanf(strings.TrimPrefix(call, "fs set target standby_count_wanted "), "%d", &value); err != nil {
			return 0, nil, fmt.Errorf("parse standby_count_wanted: %w", err)
		}
		n.target()["standby_count_wanted"] = value
	default:
		return 0, nil, fmt.Errorf("unexpected stopped-MDS fixture command: %s", call)
	}
	if n.hook != nil {
		n.hook(call)
	}
	code := 0
	if n.fail == call {
		code, output = 1, "never-log-stopped-mds-native-secret"
	}
	if clustertest.Quorum(args) {
		return clustertest.Reply(args, code, []byte(output))
	}
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	if code != 0 {
		header[0] = byte(stdcopy.Stderr)
	}
	binary.BigEndian.PutUint32(header[4:], uint32(len(output)))
	return code, bytes.NewReader(append(header[:], []byte(output)...)), nil
}

func (n *stoppedMDSControl) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	n.terminated++
	return nil
}

func (n *stoppedMDSControl) target() map[string]any {
	return n.native["filesystems"].([]any)[0].(map[string]any)["mdsmap"].(map[string]any)
}

func (n *stoppedMDSControl) readsOnly(t *testing.T) {
	t.Helper()
	for _, call := range n.calls {
		if !slices.Contains([]string{"quorum_status --format json", "fs dump --format json", "osd pool ls detail --format json"}, call) {
			t.Fatal("retirement sent a native mutation or auth command", call)
		}
	}
}

type stoppedMDSDaemon struct {
	testcontainers.Container
	cid, returnedCID    string
	state               container.State
	inspectErr, termErr error
	missing, nilInfo    bool
	removeOnError       bool
	inspects, removes   int
	inspectHook         func(int)
	termHook            func()
}

func (d *stoppedMDSDaemon) GetContainerID() string { return d.cid }

func (d *stoppedMDSDaemon) State(ctx context.Context) (*container.State, error) {
	info, err := d.Inspect(ctx)
	if err != nil || info == nil {
		return nil, err
	}
	return info.State, nil
}

func (d *stoppedMDSDaemon) Inspect(ctx context.Context) (*container.InspectResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.inspects++
	if d.inspectHook != nil {
		d.inspectHook(d.inspects)
	}
	if d.inspectErr != nil {
		return nil, d.inspectErr
	}
	if d.missing {
		return nil, errdefs.ErrNotFound
	}
	if d.nilInfo {
		return nil, nil
	}
	state, cid := d.state, d.cid
	if d.returnedCID != "" {
		cid = d.returnedCID
	}
	return &container.InspectResponse{ID: cid, State: &state}, nil
}

func (d *stoppedMDSDaemon) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.removes++
	if d.termErr == nil || d.removeOnError {
		d.missing = true
	}
	if d.termHook != nil {
		d.termHook()
	}
	return d.termErr
}

// Native pool identity is captured by the real helper and both daemons are
// published by the real starter. The callback supplies only a fake Run result
// and the same service registry publication that startService owns in Docker.
func stoppedMDSFixture(t *testing.T) (*Filesystem, *stoppedMDSControl, *MDS, *stoppedMDSDaemon, *stoppedMDSDaemon) {
	t.Helper()
	n := &stoppedMDSControl{native: map[string]any{"standbys": []any{}, "filesystems": []any{map[string]any{"id": 7, "mdsmap": coldMDSTestMap("target", 0, 1)}}}, quorum: map[string]any{"quorum_names": []string{"a"}, "monmap": map[string]any{"fsid": coldMDSFixtureFSID, "mons": []any{map[string]any{"name": "a", "public_addrs": map[string]any{"addrvec": []any{map[string]any{"type": "v2", "addr": "127.0.0.1:3300/0"}}}}}}}}
	for id, name := range []string{"target-metadata", "target-data", "extra"} {
		n.pools = append(n.pools, map[string]any{"pool_id": id, "pool_name": name, "type": 1, "size": 2, "min_size": 1, "pg_num": 8, "crush_rule": 0, "pg_autoscale_mode": "off", "erasure_code_profile": "", "flags_names": "", "quota_max_bytes": 0, "quota_max_objects": 0})
	}
	c := poolFixtureCluster(n, 2)
	setServices(c, map[string]testcontainers.Container{})
	testhelper.TestSetStartupTimeout(c, time.Second)
	testhelper.TestSetConfig(c, []byte("[global]\nfsid = "+coldMDSFixtureFSID+"\nmon_host = [v2:127.0.0.1:3300]\n"))
	testhelper.TestSetKeyring(c, []byte("private-confirmed-keyring"))
	config, err := normalizeCephFSConfig(Config{Name: "target", StandbyMDS: 1})
	if err != nil {
		t.Fatal(err)
	}
	fs := newFilesystem(c, config, nil)
	filesystems(c).byName = map[string]*Filesystem{"target": fs}
	if err := fs.base().CaptureNativePools(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := &stoppedMDSDaemon{cid: strings.Repeat("a", 64), state: container.State{Status: "exited"}}
	second := &stoppedMDSDaemon{cid: strings.Repeat("b", 64), state: container.State{Status: "running", Running: true, Pid: 9}}
	stoppedMDSPublish(t, fs, first, nil)
	stoppedMDSPublish(t, fs, second, nil)
	m := n.target()
	m["standby_count_wanted"] = 1
	m["info"] = map[string]any{"gid_12": coldMDSTestRow("target-1", "up:active", 12, 0, 7)}
	m["up"], m["in"] = map[string]any{"mds_0": uint64(12)}, []int{0}
	n.calls = nil
	return fs, n, fs.mds.roster.daemons[0], first, second
}

// A starter that fails before any container exists may return a typed nil
// with its error. The MDS start must return that error without publishing a
// daemon, and leave the topology lock free for cleanup.
func TestFailedMDSCreationReturnsTheStarterErrorWithoutPublishing(t *testing.T) {
	fs, _, _, _, _ := stoppedMDSFixture(t)
	published := len(fs.mds.roster.daemons)
	cause := errors.New("create failed before a container exists")
	var returned error
	var panicValue any
	func() {
		defer func() { panicValue = recover() }()
		returned = fs.fleet().startMDSWithService(t.Context(), func(context.Context, string, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
			var missing *testcontainers.DockerContainer
			return missing, cause
		})
	}()
	if panicValue != nil {
		t.Fatalf("MDS start panicked: %v", panicValue)
	}
	if !errors.Is(returned, cause) {
		t.Fatalf("starter error lost: %v", returned)
	}
	if len(fs.mds.roster.daemons) != published {
		t.Fatalf("a daemon without a container was published: %d -> %d", published, len(fs.mds.roster.daemons))
	}
	// The start has returned, so the topology lock is free now or never. Check
	// it directly instead of giving cleanup a wall-clock deadline that a slow
	// (race-instrumented) teardown of the fake cluster can use up.
	if !testhelper.TestState(fs.base().Cluster()).Mutex.TryLock() {
		t.Fatal("MDS start left the topology lock held")
	}
	servicehook.Unlock(fs.base().Cluster())
	if err := fs.base().Cluster().Terminate(t.Context()); err != nil {
		t.Fatalf("cleanup could not run: %v", err)
	}
}

func stoppedMDSPublish(t *testing.T, fs *Filesystem, daemon *stoppedMDSDaemon, startErr error) {
	t.Helper()
	err := fs.fleet().startMDSWithService(t.Context(), func(ctx context.Context, name, _ string, _ ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		if daemon != nil {
			if err := servicehook.LockTopology(ctx, fs.base().Cluster()); err != nil {
				return nil, err
			}
			testhelper.TestRecordService(fs.base().Cluster(), name, daemon)
			servicehook.Unlock(fs.base().Cluster())
		}
		return daemon, startErr
	})
	if !errors.Is(err, startErr) || (startErr == nil && err != nil) {
		t.Fatalf("real MDS publication changed starter receipt: %v", err)
	}
}

func TestStoppedMDSPublicationRetainsOriginalAndPartialIdentity(t *testing.T) {
	for _, kind := range []string{"success", "partial", "invalid-cid", "unconfirmed-bootstrap"} {
		t.Run(kind, func(t *testing.T) {
			fs, _, _, _, _ := stoppedMDSFixture(t)
			cid := strings.Repeat("c", 64)
			var cause error
			if kind == "partial" {
				cause = errors.New("starter failed")
			}
			if kind == "invalid-cid" {
				cid = "short-cid"
			}
			if kind == "unconfirmed-bootstrap" {
				testhelper.TestSetConfig(fs.base().Cluster(), nil)
			}
			d := &stoppedMDSDaemon{cid: cid}
			stoppedMDSPublish(t, fs, d, cause)
			owned := fs.mds.roster.daemons[2]
			i := owned.identity
			if i == nil || i.descriptor != owned || i.container != d || i.cid != cid || i.name != "target-2" || i.native != fs.base().Native() || i.fleet.core != fsbase.Of(fs) || i.confirmed != (kind == "success") || servicehook.Service(fs.base().Cluster(), "mds.target-2") != d || fs.mds.roster.nextIndex != 3 {
				t.Fatal("actual publication lost original or partial ownership")
			}
		})
	}
}

func TestStoppedMDSNilAndCanceledPublicationPreservesOldReceipt(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", canceled), func(t *testing.T) {
			fs, _, _, _, _ := stoppedMDSFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			daemon := &stoppedMDSDaemon{cid: strings.Repeat("c", 64)}
			err := fs.fleet().startMDSWithService(ctx, func(context.Context, string, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
				if !canceled {
					return nil, nil
				}
				testhelper.TestRecordService(fs.base().Cluster(), "mds.target-2", daemon)
				cancel()
				return daemon, nil
			})
			if err != nil || fs.mds.roster.nextIndex != 3 {
				t.Fatalf("additive metadata changed old starter receipt: %v", err)
			}
			if !canceled && len(fs.mds.roster.daemons) != 2 {
				t.Fatal("nil starter gained descriptor")
			}
			if canceled && (len(fs.mds.roster.daemons) != 3 || fs.mds.roster.daemons[2].Container != daemon || fs.mds.roster.daemons[2].identity.confirmed || servicehook.Service(fs.base().Cluster(), "mds.target-2") != daemon) {
				t.Fatal("canceled metadata capture lost partial owned handle or adopted authority")
			}
		})
	}
}

func TestStoppedMDSRemovalPreservesPolicyAuthAndOriginalSurvivor(t *testing.T) {
	fs, native, handle, old, survivor := stoppedMDSFixture(t)
	before := coldMDSTestJSON(native.native)
	desired, identity, next := fs.config, fs.base().Native(), fs.mds.roster.nextIndex
	copy := *handle
	if err := (&copy).RemoveStopped(t.Context()); err != nil {
		t.Fatal(err)
	}
	if old.removes != 1 || !old.missing || survivor.removes != 0 || handle.identity != copy.identity || !handle.identity.removed || !handle.identity.removalAttempted || len(fs.MDSs()) != 1 || fs.mds.roster.daemons[0].Container != survivor || fs.Container != survivor || servicehook.Service(fs.base().Cluster(), "mds.target-0") != nil || servicehook.Service(fs.base().Cluster(), "mds.target-1") != survivor || !reflect.DeepEqual(fs.config, desired) || fs.base().Native() != identity || fs.mds.roster.nextIndex != next || before != coldMDSTestJSON(native.native) {
		t.Fatal("retirement changed policy/native auth/survivor or lost exact ownership")
	}
	native.readsOnly(t)
	if err := handle.RemoveStopped(t.Context()); err != nil || old.removes != 1 {
		t.Fatalf("completed original handle repeated removal: %v", err)
	}
	// Existing Scale accepts the healthy retained active while explicitly
	// reducing desired standby to zero; no new Run or fake Scale seam is used.
	if err := fs.ScaleMDS(t.Context(), 1, 0); err != nil || fs.config.StandbyMDS != 0 {
		t.Fatalf("existing ordinary Scale could not use remaining active: %v", err)
	}
}

func TestStoppedMDSRemovalPreservesEveryDesiredActiveRank(t *testing.T) {
	fs, native, target, old, first := stoppedMDSFixture(t)
	second := &stoppedMDSDaemon{cid: strings.Repeat("c", 64), state: container.State{Status: "running", Running: true, Pid: 10}}
	stoppedMDSPublish(t, fs, second, nil)
	fs.config.ActiveMDS = 2
	m := native.target()
	m["max_mds"] = 2
	m["info"].(map[string]any)["gid_13"] = coldMDSTestRow("target-2", "up:active", 13, 1, 7)
	m["up"], m["in"] = map[string]any{"mds_0": uint64(12), "mds_1": uint64(13)}, []int{0, 1}
	native.calls = nil
	before, desired, identity, next := coldMDSTestJSON(native.native), fs.config, fs.base().Native(), fs.mds.roster.nextIndex
	if err := target.RemoveStopped(t.Context()); err != nil {
		t.Fatal(err)
	}
	if old.removes != 1 || !old.missing || first.removes != 0 || second.removes != 0 || first.inspects == 0 || second.inspects == 0 || len(fs.MDSs()) != 2 || fs.mds.roster.daemons[0].Container != first || fs.mds.roster.daemons[1].Container != second || fs.Container != first || servicehook.Service(fs.base().Cluster(), "mds.target-0") != nil || servicehook.Service(fs.base().Cluster(), "mds.target-1") != first || servicehook.Service(fs.base().Cluster(), "mds.target-2") != second || !reflect.DeepEqual(fs.config, desired) || fs.base().Native() != identity || fs.mds.roster.nextIndex != next || before != coldMDSTestJSON(native.native) {
		t.Fatal("retirement changed desired ranks, original survivors or native policy")
	}
	native.readsOnly(t)
}

func TestStoppedMDSOwnerGuardsCannotRedirectRemoval(t *testing.T) {
	for _, fault := range []string{"name", "filesystem", "container", "canonical-name", "cid", "service", "filesystem-owner", "native-identity", "embed", "metadata-description", "data-description", "closed", "duplicate-target", "unconfirmed"} {
		t.Run(fault, func(t *testing.T) {
			fs, native, target, old, _ := stoppedMDSFixture(t)
			copy := *target
			switch fault {
			case "name":
				copy.ID = "foreign"
			case "filesystem":
				copy.FilesystemName = "foreign"
			case "container":
				copy.Container = &stoppedMDSDaemon{cid: old.cid}
			case "canonical-name":
				target.ID = "foreign"
			case "cid":
				old.cid = strings.Repeat("c", 64)
			case "service":
				testhelper.TestRecordService(fs.base().Cluster(), "mds.target-0", &stoppedMDSDaemon{cid: old.cid})
			case "filesystem-owner":
				filesystems(fs.base().Cluster()).byName["target"] = &Filesystem{}
			case "native-identity":
				fs.base().ReplaceNative(&fsbase.NativeIdentity{})
			case "embed":
				fs.Container = &stoppedMDSDaemon{cid: strings.Repeat("d", 64)}
			case "metadata-description":
				fs.MetadataPool = "foreign"
			case "data-description":
				fs.DataPool = "foreign"
			case "closed":
				testhelper.TestSetClosed(fs.base().Cluster(), true)
			case "duplicate-target":
				fs.mds.roster.daemons = append(fs.mds.roster.daemons, target)
			case "unconfirmed":
				target.identity.confirmed = false
			}
			if err := (&copy).RemoveStopped(t.Context()); err == nil || old.removes != 0 || target.identity.removalAttempted || len(native.calls) != 0 {
				t.Fatalf("bad owner reached read/mutation: %s %v", fault, err)
			} else if !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("bad owner is not an invalid request: %s %v", fault, err)
			}
		})
	}
}

func TestStoppedMDSRequiresPositiveStoppedOriginalCID(t *testing.T) {
	for _, fault := range []string{"running", "restarting", "paused", "dead", "positive-pid", "created", "nil-info", "wrong-inspect-id", "missing", "inspect-error"} {
		t.Run(fault, func(t *testing.T) {
			_, native, target, old, _ := stoppedMDSFixture(t)
			switch fault {
			case "running":
				old.state.Running = true
			case "restarting":
				old.state.Restarting = true
			case "paused":
				old.state.Paused = true
			case "dead":
				old.state.Dead = true
			case "positive-pid":
				old.state.Pid = 8
			case "created":
				old.state.Status = "created"
			case "nil-info":
				old.nilInfo = true
			case "wrong-inspect-id":
				old.returnedCID = strings.Repeat("d", 64)
			case "missing":
				old.missing = true
			case "inspect-error":
				old.inspectErr = errors.Join(context.DeadlineExceeded, errors.New("never-log-stopped-mds-docker-secret"))
			}
			err := target.RemoveStopped(t.Context())
			if err == nil || old.removes != 0 || target.identity.removalAttempted || strings.Contains(err.Error(), "never-log") {
				t.Fatalf("stopped proof adopted/changed/leaked: %s %v", fault, err)
			}
			if fault == "inspect-error" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("canonical inspection deadline lost", err)
			}
			native.readsOnly(t)
		})
	}
}

func TestStoppedMDSNativeNameAndHealthySurvivorGuards(t *testing.T) {
	for _, fault := range []string{"registered-target", "global-standby-target", "sibling-target", "sibling-up-without-info", "sibling-bad-up-key", "target-up-without-info", "active-gap", "foreign-active", "unregistered-survivor", "laggy", "null-laggy", "survivor-stopped", "survivor-restarting", "survivor-paused", "survivor-dead", "survivor-zero-pid", "survivor-error", "survivor-wrong-cid", "last-member"} {
		t.Run(fault, func(t *testing.T) {
			fs, native, target, old, survivor := stoppedMDSFixture(t)
			m := native.target()
			row := m["info"].(map[string]any)["gid_12"].(map[string]any)
			switch fault {
			case "registered-target":
				m["info"].(map[string]any)["gid_11"] = coldMDSTestRow(target.ID, "up:standby-replay", 11, 0, 7)
			case "global-standby-target":
				native.native["standbys"] = []any{coldMDSTestRow(target.ID, "up:standby", 11, -1, 7)}
			case "sibling-target", "sibling-up-without-info", "sibling-bad-up-key":
				sibling := coldMDSTestMap("sibling", 9, 10)
				sibling["up"] = map[string]any{"mds_0": uint64(11)}
				sibling["info"] = map[string]any{"gid_11": coldMDSTestRow(target.ID, "up:active", 11, 0, 8)}
				if fault == "sibling-up-without-info" {
					sibling["info"] = map[string]any{}
				}
				if fault == "sibling-bad-up-key" {
					sibling["up"] = map[string]any{"mds_00": uint64(11)}
					sibling["info"].(map[string]any)["gid_11"].(map[string]any)["name"] = "sibling-0"
				}
				native.native["filesystems"] = append(native.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": sibling})
			case "target-up-without-info":
				m["up"] = map[string]any{"mds_0": uint64(999)}
			case "active-gap":
				m["up"], m["info"] = map[string]any{}, map[string]any{}
			case "foreign-active":
				row["name"] = "foreign-0"
			case "unregistered-survivor":
				m["info"], m["up"] = map[string]any{"gid_13": coldMDSTestRow("foreign-0", "up:active", 13, 0, 7)}, map[string]any{"mds_0": uint64(13)}
			case "laggy":
				row["laggy_since"] = "2026-10-08T01:00:00Z"
			case "null-laggy":
				row["laggy_since"] = nil
			case "survivor-stopped":
				survivor.state.Running = false
			case "survivor-restarting":
				survivor.state.Restarting = true
			case "survivor-paused":
				survivor.state.Paused = true
			case "survivor-dead":
				survivor.state.Dead = true
			case "survivor-zero-pid":
				survivor.state.Pid = 0
			case "survivor-error":
				survivor.state.Error = "never-log-survivor-state-error"
			case "survivor-wrong-cid":
				survivor.returnedCID = strings.Repeat("c", 64)
			case "last-member":
				fs.mds.roster.daemons = fs.mds.roster.daemons[:1]
			}
			err := target.RemoveStopped(t.Context())
			if err == nil || old.removes != 0 || target.identity.removalAttempted || strings.Contains(err.Error(), "never-log") {
				t.Fatalf("bad global/survivor proof reached removal: %s %v", fault, err)
			}
			// The rest is a complete reply, or a fixture state, that forbids the step.
			if plain := slices.Contains([]string{"sibling-up-without-info", "sibling-bad-up-key", "target-up-without-info", "null-laggy"}, fault); errors.Is(err, ceph.ErrInvalidRequest) == plain {
				t.Fatalf("%s: category of %v", fault, err)
			}
			native.readsOnly(t)
		})
	}
}

func TestStoppedMDSRejectsMalformedGlobalMaps(t *testing.T) {
	for _, fault := range []string{"null", "trailing", "duplicate", "standbys-missing", "standbys-null", "info-null", "up-null", "info-key", "row-gid-null", "row-name-null", "row-state", "row-rank-null", "row-join-null", "up-rank", "in-null", "flags-null", "standby-count-drift"} {
		t.Run(fault, func(t *testing.T) {
			_, native, target, old, _ := stoppedMDSFixture(t)
			m := native.target()
			row := m["info"].(map[string]any)["gid_12"].(map[string]any)
			switch fault {
			case "null":
				native.raw = "null"
			case "trailing":
				native.raw = coldMDSTestJSON(native.native) + " {}"
			case "duplicate":
				native.raw = strings.Replace(coldMDSTestJSON(native.native), `"standbys":[]`, `"standbys":[],"standbys":[]`, 1)
			case "standbys-missing":
				delete(native.native, "standbys")
			case "standbys-null":
				native.native["standbys"] = nil
			case "info-null":
				m["info"] = nil
			case "up-null":
				m["up"] = nil
			case "info-key":
				m["info"] = map[string]any{"gid_012": row}
			case "row-gid-null":
				row["gid"] = nil
			case "row-name-null":
				row["name"] = nil
			case "row-state":
				row["state"] = "up:unknown"
			case "row-rank-null":
				row["rank"] = nil
			case "row-join-null":
				row["join_fscid"] = nil
			case "up-rank":
				m["up"] = map[string]any{"mds_1": uint64(12)}
			case "in-null":
				m["in"] = nil
			case "flags-null":
				m["flags_state"] = nil
			case "standby-count-drift":
				m["standby_count_wanted"] = 0
			}
			if err := target.RemoveStopped(t.Context()); err == nil || old.removes != 0 || target.identity.removalAttempted {
				t.Fatalf("malformed map authorized removal: %s %v", fault, err)
			}
		})
	}
}

func TestStoppedMDSOriginalClusterAndPoolsCannotBeAdopted(t *testing.T) {
	for _, fault := range []string{"native-fsid", "bootstrap-fsid", "quorum-missing", "filesystem-id", "metadata-id", "default-id", "pool-rename", "native-error"} {
		t.Run(fault, func(t *testing.T) {
			fs, native, target, old, _ := stoppedMDSFixture(t)
			switch fault {
			case "native-fsid":
				native.quorum["monmap"].(map[string]any)["fsid"] = "b011602b-37aa-496b-a8b5-b3e7a5d13ff3"
			case "bootstrap-fsid":
				testhelper.TestSetConfig(fs.base().Cluster(), []byte("[global]\nfsid = b011602b-37aa-496b-a8b5-b3e7a5d13ff3\n"))
			case "quorum-missing":
				native.quorum["quorum_names"] = nil
			case "filesystem-id":
				native.native["filesystems"].([]any)[0].(map[string]any)["id"] = 99
			case "metadata-id":
				native.target()["metadata_pool"] = 2
			case "default-id":
				native.target()["data_pools"] = []int64{2}
			case "pool-rename":
				native.pools[0].(map[string]any)["pool_name"] = "foreign-metadata"
			case "native-error":
				native.fail = "fs dump --format json"
			}
			err := target.RemoveStopped(t.Context())
			if err == nil || old.removes != 0 || target.identity.removalAttempted || strings.Contains(err.Error(), "never-log") {
				t.Fatalf("replacement native authority adopted/leaked: %s %v", fault, err)
			}
			// The rest is a complete reply, or a fixture state, that forbids the step.
			if plain := slices.Contains([]string{"quorum-missing", "native-error"}, fault); errors.Is(err, ceph.ErrInvalidRequest) == plain {
				t.Fatalf("%s: category of %v", fault, err)
			}
		})
	}
}

func TestStoppedMDSAllowsIndependentSiblingAndCurrentAttachments(t *testing.T) {
	_, native, target, old, _ := stoppedMDSFixture(t)
	native.target()["data_pools"] = []int64{1, 2}
	sibling := coldMDSTestMap("sibling", 9, 10)
	row := coldMDSTestRow("sibling-0", "up:replay", 90, 0, 8)
	row["laggy_since"] = "2026-10-08T01:00:00Z"
	sibling["info"], sibling["up"] = map[string]any{"gid_90": row}, map[string]any{"mds_0": uint64(90)}
	native.native["filesystems"] = append(native.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": sibling})
	native.native["standbys"] = []any{coldMDSTestRow("independent-standby", "up:standby", 91, -1, 8)}
	before := coldMDSTestJSON(native.native)
	if err := target.RemoveStopped(t.Context()); err != nil || old.removes != 1 || coldMDSTestJSON(native.native) != before || !slices.Equal(target.identity.scope.DataPools, []int64{1, 2}) || !slices.Equal(target.identity.scope.PoolNames, []string{"target-data", "extra"}) {
		t.Fatalf("independent sibling/current attachment was destroyed or overconstrained: %v", err)
	}
	native.readsOnly(t)
}

func TestStoppedMDSRealAdmissionDeadlinesAndCancellation(t *testing.T) {
	for _, gate := range []string{"setup", "owner", "control", "config"} {
		t.Run(gate, func(t *testing.T) {
			fs, native, target, old, survivor := stoppedMDSFixture(t)
			c := fs.base().Cluster()
			lock, unlock := testhelper.TestState(c).Mutex.Lock, testhelper.TestState(c).Mutex.Unlock
			switch gate {
			case "setup":
				lock, unlock = filesystems(c).setupMu.Lock, filesystems(c).setupMu.Unlock
			case "control":
				lock, unlock = testhelper.TestState(c).ControlMutex.Lock, testhelper.TestState(c).ControlMutex.Unlock
			case "config":
				lock, unlock = testhelper.TestState(c).ConfigMutex.Lock, testhelper.TestState(c).ConfigMutex.Unlock
			}
			coldMDSTestGate(t, lock, unlock, func(ctx context.Context) error { return target.RemoveStopped(ctx) })
			if old.removes != 0 || old.inspects != 0 || survivor.inspects != 0 || len(native.calls) != 0 || target.identity.removalAttempted {
				t.Fatal("held admission performed native/Docker work or consumed attempt")
			}
			if err := target.RemoveStopped(t.Context()); err != nil {
				t.Fatal("fresh context could not use released owner", err)
			}
		})
	}
	_, native, target, old, _ := stoppedMDSFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := target.RemoveStopped(ctx); err == nil || !errors.Is(err, context.Canceled) || len(native.calls) != 0 || old.inspects != 0 || old.removes != 0 || target.identity.removalAttempted {
		t.Fatalf("canceled admission consumed or lost canonical cause: %v", err)
	}
}

func TestStoppedMDSAmbiguousTerminationRetainsExactRetryAuthority(t *testing.T) {
	for _, outcome := range []string{"failed-retained", "lost-reply-removed", "joined-notfound-hook-error"} {
		t.Run(outcome, func(t *testing.T) {
			fs, native, target, old, survivor := stoppedMDSFixture(t)
			old.termErr = errors.Join(context.DeadlineExceeded, errors.New("never-log-stopped-mds-transport"))
			if outcome == "lost-reply-removed" {
				old.removeOnError = true
			}
			if outcome == "joined-notfound-hook-error" {
				old.termErr = errors.Join(errdefs.ErrNotFound, errors.New("never-log-stopped-mds-hook"))
			}
			err := target.RemoveStopped(t.Context())
			if err == nil || strings.Contains(err.Error(), "never-log") || !target.identity.removalAttempted || target.identity.removed || old.removes != 1 || len(fs.mds.roster.daemons) != 2 || fs.Container != old || servicehook.Service(fs.base().Cluster(), "mds.target-0") != old {
				t.Fatalf("ambiguous receipt discarded authority or leaked: %v", err)
			}
			if outcome != "joined-notfound-hook-error" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("termination lost canonical deadline", err)
			}
			old.termErr = nil
			copy := *target
			if err := (&copy).RemoveStopped(t.Context()); err != nil || !target.identity.removed || fs.Container != survivor || len(fs.mds.roster.daemons) != 1 || old.removes != map[bool]int{true: 1, false: 2}[outcome == "lost-reply-removed"] {
				t.Fatalf("explicit exact-CID retry failed: %v", err)
			}
			native.readsOnly(t)
		})
	}
}

func TestStoppedMDSLatenessPreservesPendingOwnership(t *testing.T) {
	for _, when := range []string{"preflight-canceled", "preflight-native-name", "after-terminate-canceled", "after-terminate-native-name", "after-terminate-registry", "after-terminate-attachments"} {
		t.Run(when, func(t *testing.T) {
			fs, native, target, old, _ := stoppedMDSFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			name := func() { native.native["standbys"] = []any{coldMDSTestRow("target-0", "up:standby", 111, -1, 7)} }
			if strings.HasPrefix(when, "preflight") {
				queries := 0
				native.hook = func(call string) {
					if call == "fs dump --format json" {
						queries++
						if queries == 3 {
							if when == "preflight-canceled" {
								cancel()
							} else {
								name()
							}
						}
					}
				}
			} else {
				old.termHook = func() {
					switch when {
					case "after-terminate-canceled":
						cancel()
					case "after-terminate-native-name":
						name()
					case "after-terminate-registry":
						testhelper.TestRecordService(fs.base().Cluster(), "mds.target-0", &stoppedMDSDaemon{cid: old.cid})
					case "after-terminate-attachments":
						native.target()["data_pools"] = []int64{1, 2}
					}
				}
			}
			err := target.RemoveStopped(ctx)
			wantAttempt := !strings.HasPrefix(when, "preflight")
			if err == nil || target.identity.removed || target.identity.removalAttempted != wantAttempt || old.removes != map[bool]int{true: 1, false: 0}[wantAttempt] || len(fs.mds.roster.daemons) != 2 || fs.Container != old {
				t.Fatalf("late change lost original/pending ownership: %s %v", when, err)
			}
			if strings.Contains(when, "canceled") && !errors.Is(err, context.Canceled) {
				t.Fatal("late canonical cancellation lost", err)
			}
		})
	}
}

func TestStoppedMDSReplacementPublicationAndCompletedHandleRemainSeparate(t *testing.T) {
	fs, native, target, old, _ := stoppedMDSFixture(t)
	if err := target.RemoveStopped(t.Context()); err != nil {
		t.Fatal(err)
	}
	replacement := &stoppedMDSDaemon{cid: strings.Repeat("c", 64), state: container.State{Status: "running", Running: true, Pid: 10}}
	stoppedMDSPublish(t, fs, replacement, nil)
	native.native["standbys"] = []any{coldMDSTestRow("target-2", "up:standby", 14, -1, 7)}
	native.calls = nil
	if err := target.RemoveStopped(t.Context()); err != nil || old.removes != 1 || replacement.removes != 0 || len(fs.mds.roster.daemons) != 2 || fs.mds.roster.daemons[1].ID != "target-2" || fs.mds.roster.daemons[1].identity.cid == target.identity.cid || servicehook.Service(fs.base().Cluster(), "mds.target-2") != replacement {
		t.Fatalf("old completed identity adopted or removed replacement: %v", err)
	}
	native.readsOnly(t)
	native.quorum["monmap"].(map[string]any)["fsid"] = "b011602b-37aa-496b-a8b5-b3e7a5d13ff3"
	if err := target.RemoveStopped(t.Context()); err == nil || old.removes != 1 {
		t.Fatal("completed handle rebased original cluster")
	}
}

func TestStoppedMDSWholeClusterCleanupRetainsPartialAndAmbiguousHandles(t *testing.T) {
	fs, _, target, old, survivor := stoppedMDSFixture(t)
	partial := &stoppedMDSDaemon{cid: strings.Repeat("c", 64), state: container.State{Status: "exited"}}
	stoppedMDSPublish(t, fs, partial, errors.New("partial startup"))
	if err := fs.mds.roster.daemons[2].RemoveStopped(t.Context()); err == nil || partial.removes != 0 {
		t.Fatal("partial startup adopted removal authority")
	}
	old.termErr = errors.New("response unavailable")
	// Remove the partial from this temporary topology solely to exercise a
	// real pending attempt; it remains independently in the cleanup registry.
	fs.mds.roster.daemons = fs.mds.roster.daemons[:2]
	if err := target.RemoveStopped(t.Context()); err == nil || !target.identity.removalAttempted {
		t.Fatal("missing pending attempt")
	}
	old.termErr = nil
	testhelper.TestReplaceOSDs(fs.base().Cluster(), map[int]*ceph.OSDContainer{})
	if err := fs.base().Cluster().Terminate(t.Context()); err != nil || old.removes != 2 || survivor.removes != 1 || partial.removes != 1 || len(testhelper.TestServices(fs.base().Cluster())) != 0 || !servicehook.Closed(fs.base().Cluster()) {
		t.Fatalf("whole cleanup lost a retained owned handle: %v", err)
	}
}

func TestStoppedMDSDecoderDoesNotPanicOnMissingNativeRow(t *testing.T) {
	_, native, target, old, _ := stoppedMDSFixture(t)
	data, _ := json.Marshal(native.native)
	var copy map[string]any
	if err := json.Unmarshal(data, &copy); err != nil {
		t.Fatal(err)
	}
	copy["filesystems"].([]any)[0].(map[string]any)["mdsmap"].(map[string]any)["up"] = map[string]any{"mds_0": uint64(111)}
	native.raw = coldMDSTestJSON(copy)
	if err := target.RemoveStopped(t.Context()); err == nil || old.removes != 0 {
		t.Fatal("missing assigned row was admitted")
	}
}

func TestMDSHandleOperationsNeedTheirFilesystem(t *testing.T) {
	for name, mds := range map[string]*MDS{
		"nil":                           nil,
		"without an identity":           {},
		"identity without a filesystem": {identity: &cephFSMDSIdentity{}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := mds.RemoveStopped(t.Context()); err == nil {
				t.Fatal("RemoveStopped accepted a handle without a filesystem")
			}
			if replacement, err := mds.AddReplacement(t.Context()); err == nil || replacement != nil {
				t.Fatalf("AddReplacement accepted a handle without a filesystem: %v %v", replacement, err)
			}
		})
	}
}
