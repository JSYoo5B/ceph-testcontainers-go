package ceph

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const (
	retainedClusterFSID = "6f0c66a8-3f2d-4f55-9b47-0a6d8e6a1c41"
	retainedKey         = "AQDretainedsyntheticosdkey00000000000000=="
	retainedStoreDir    = osdVolumeHelperPath + "/ceph-3"
)

// retainedControl adds the cluster FSID and the MON key of osd.3 to the
// lifecycle control.
type retainedControl struct {
	*osdLifecycleControl
	fsid, key string
	keyReads  int
	// served, when set, receives every ceph command line.
	served func(command string)
}

func (control *retainedControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if len(args) >= 4 && args[0] == "ceph" {
		line := strings.Join(args[3:], " ")
		if control.served != nil {
			control.served(line)
		}
		switch line {
		case "fsid":
			return 0, noInitialOSDStream(control.fsid + "\n"), nil
		case "auth get-key osd.3":
			control.keyReads++
			return 0, noInitialOSDStream(control.key), nil
		}
	}
	return control.osdLifecycleControl.Exec(ctx, args, opts...)
}

// retainedHelper is the volume helper over a store in a local directory: it
// runs the production read script there with the local python3. It records
// every command, so that a test can count the reads and prove that nothing was
// written.
type retainedHelper struct {
	osdMemoryContainerFake
	t     *testing.T
	store string
}

func (h *retainedHelper) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	h.commands = append(h.commands, slices.Clone(args))
	if !isStoreRead(args) {
		return 0, nil, errors.New("unexpected retained-store command " + strings.Join(args, " "))
	}
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	var stdout, stderr bytes.Buffer
	run := exec.CommandContext(ctx, args[0], append(slices.Clone(args[1:len(args)-1]), h.store)...)
	run.Stdout, run.Stderr = &stdout, &stderr
	err := run.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return 0, nil, err
	}
	return run.ProcessState.ExitCode(), io.MultiReader(multiplexed(stdcopy.Stdout, stdout.String()), multiplexed(stdcopy.Stderr, stderr.String())), nil
}

// isStoreRead reports whether args is the one command that reads the store.
func isStoreRead(args []string) bool {
	return slices.Equal(args, []string{"python3", "-I", "-c", osdRetainedStoreScript, retainedStoreDir})
}

func (h *retainedHelper) path(name string) string { return filepath.Join(h.store, name) }

func (h *retainedHelper) write(name, content string) {
	h.t.Helper()
	if err := os.WriteFile(h.path(name), []byte(content), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// hide moves one file of the store away and returns a function that puts the
// same inode back. Another file that is created meanwhile has another inode.
func (h *retainedHelper) hide(name string) (restore func()) {
	h.t.Helper()
	hidden := h.store + "." + name
	if err := os.Rename(h.path(name), hidden); err != nil {
		h.t.Fatal(err)
	}
	return func() {
		h.t.Helper()
		if err := errors.Join(os.RemoveAll(h.path(name)), os.Rename(hidden, h.path(name))); err != nil {
			h.t.Fatal(err)
		}
	}
}

// retainedCandidate is a reopened OSD container: its start brings osd.3 up.
type retainedCandidate struct {
	osdLifecycleDaemon
}

func (c *retainedCandidate) GetContainerID() string { return "osd-reopened-3" }

type retainedFixture struct {
	cluster *Container
	control *retainedControl
	daemon  *osdLifecycleDaemon
	helper  *retainedHelper
	runs    int
	runErr  error
	request testcontainers.GenericContainerRequest
}

func newRetainedFixture(t *testing.T) *retainedFixture {
	t.Helper()
	cluster, lifecycle, daemon := newOSDLifecycleFixture()
	control := &retainedControl{osdLifecycleControl: lifecycle, fsid: retainedClusterFSID, key: retainedKey}
	cluster.Container = control
	cluster.settings.startupTimeout = 5 * time.Second
	cluster.settings.osdVolumeStorage = true
	storage, _, _ := osdVolumeFixture()
	helper := &retainedHelper{osdMemoryContainerFake: osdMemoryContainerFake{running: true, startedAt: "synthetic-start"}, t: t, store: filepath.Join(t.TempDir(), "ceph-3")}
	if err := os.Mkdir(helper.store, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"ready": "", "whoami": "3\n", "fsid": osdLifecycleUUID + "\n", "ceph_fsid": retainedClusterFSID + "\n",
		"keyring": "[osd.3]\n\tkey = " + retainedKey + "\n", "block": "synthetic block",
	} {
		helper.write(name, content)
	}
	storage.helper, storage.helperStarted = helper, helper.startedAt
	cluster.fleet.stores.volume = storage
	f := &retainedFixture{cluster: cluster, control: control, daemon: daemon, helper: helper}
	cluster.fleet.stores.runner = func(_ context.Context, _ string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		f.runs++
		f.request = testcontainers.GenericContainerRequest{}
		for _, opt := range opts {
			if err := opt.Customize(&f.request); err != nil {
				return nil, err
			}
		}
		state := lifecycle.native[3]
		state.Up = f.runErr == nil
		lifecycle.native[3] = state
		return &retainedCandidate{osdLifecycleDaemon{id: 3, control: lifecycle}}, f.runErr
	}
	return f
}

// helperWrites lists every helper command that is not a read.
func (f *retainedFixture) helperWrites() [][]string {
	var writes [][]string
	for _, args := range f.helper.commands {
		if !isStoreRead(args) {
			writes = append(writes, args)
		}
	}
	return writes
}

func TestDetachRefusesAdmittedRemovalAfterOSDOut(t *testing.T) {
	f := newRetainedFixture(t)
	osd := osdHandle(t, t.Context(), f.cluster, 3)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.control.afterAction = func(action string) {
		if action == "osd out 3" {
			cancel()
		}
	}
	if err := osd.Remove(ctx); !errors.Is(err, context.Canceled) || f.control.native[3].In {
		t.Fatalf("interrupted removal returned %v, OSD %+v", err, f.control.native[3])
	}
	if detached, err := osd.Detach(t.Context()); detached != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("detach after admitted removal returned %v, %v", detached, err)
	}
	if f.daemon.stops != 0 || f.daemon.terminations != 0 || len(f.helper.commands) != 0 || osd.detaching {
		t.Fatal("detach changed the container or retained store after removal began")
	}
}

func TestDetachedOSDReopensInANewContainerWithTheSameIdentity(t *testing.T) {
	f := newRetainedFixture(t)
	old := f.cluster.fleet.osdHandles.get(3)
	detached, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if detached.ID() != 3 || detached.UUID() != osdLifecycleUUID || detached.ClusterFSID() != retainedClusterFSID || detached.Placement() != old.placement {
		t.Fatalf("detached identity %+v", detached)
	}
	if f.cluster.fleet.osdHandles.get(3) != nil || f.cluster.fleet.osdHandles.detachedOf(3) != detached || f.daemon.stops != 1 || f.daemon.terminations != 1 || !f.cluster.native.calls.fenced["osd-lifecycle-3"] {
		t.Fatalf("detach state osds=%v detached=%v stops=%d terminations=%d", f.cluster.fleet.osdHandles.owned, f.cluster.fleet.osdHandles.detached, f.daemon.stops, f.daemon.terminations)
	}
	// Detach keeps the registration: no reweight, out, drain or purge.
	if len(f.control.actions) != 0 || f.control.native[3].UUID != osdLifecycleUUID || f.control.native[3].Up {
		t.Fatalf("detach mutated the registration: %v %+v", f.control.actions, f.control.native[3])
	}
	if names := osdIDs(f.cluster.fleet.osdHandles.sorted()); !slices.Equal(names, []int{4}) {
		t.Fatalf("OSDs after detach %v", names)
	}
	reopened, err := detached.Reopen(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if reopened == old || reopened.ID != 3 || reopened.nativeUUID != osdLifecycleUUID || reopened.GetContainerID() != "osd-reopened-3" || old.GetContainerID() != "osd-lifecycle-3" {
		t.Fatalf("reopened handle %+v old %+v", reopened, old)
	}
	if f.cluster.fleet.osdHandles.get(3) != reopened || f.cluster.fleet.osdHandles.detachedOf(3) != nil || f.runs != 1 || f.control.keyReads != 1 || len(f.helperWrites()) != 0 {
		t.Fatalf("reopen state runs=%d keys=%d writes=%v", f.runs, f.control.keyReads, f.helperWrites())
	}
	env := f.request.Env
	if env["CEPH_OSD_ID"] != "3" || env["CEPH_OSD_UUID"] != osdLifecycleUUID || !slices.ContainsFunc(f.request.Files, func(file testcontainers.ContainerFile) bool {
		return file.ContainerFilePath == "/etc/ceph/osd.keyring"
	}) || len(f.request.Mounts) != 1 || f.request.Mounts[0].Target != "/var/lib/ceph/osd" {
		t.Fatalf("reopen request env=%v mounts=%v", env, f.request.Mounts)
	}
	if _, err := detached.Reopen(t.Context()); err == nil || !strings.Contains(err.Error(), "already reopened") || f.runs != 1 {
		t.Fatalf("second reopen: %v runs=%d", err, f.runs)
	}
}

func osdIDs(osds []*OSDContainer) []int {
	var ids []int
	for _, osd := range osds {
		ids = append(ids, osd.ID)
	}
	return ids
}

// Every reopen precondition is checked before any write, and a refusal
// leaves the OSD detached for another attempt.
func TestReopenRefusesChangedStoreOrRegistrationBeforeAnyWrite(t *testing.T) {
	for _, scenario := range []string{"keyring", "osd uuid", "whoami", "cluster fsid", "block", "symlink", "ready", "registration missing", "registration foreign", "registration up", "mon key", "cluster fsid served", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRetainedFixture(t)
			detached, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			native := f.control.native
			savedState, savedKey, savedFSID := native[3], f.control.key, f.control.fsid
			restoreStore := func() {}
			replace := func(name, content string) {
				restoreStore = f.helper.hide(name)
				f.helper.write(name, content)
			}
			names := ""
			ctx := t.Context()
			switch scenario {
			case "keyring":
				names = "store changed since it was detached: keyring"
				replace("keyring", "[osd.3]\n\tkey = AQDother==\n")
			case "osd uuid":
				names = "store changed since it was detached: fsid"
				replace("fsid", osdLifecycleForeignUUID)
			case "whoami":
				names = "store changed since it was detached: whoami"
				replace("whoami", "9")
			case "cluster fsid":
				names = "store changed since it was detached: ceph_fsid"
				replace("ceph_fsid", osdLifecycleForeignUUID)
			case "block":
				// The same bytes in another inode.
				names = "store changed since it was detached: block"
				replace("block", "synthetic block")
			case "symlink":
				restoreStore, names = f.helper.hide("block"), "store lacks a regular block"
				if err := os.Symlink(f.helper.store+".block", f.helper.path("block")); err != nil {
					t.Fatal(err)
				}
			case "ready":
				restoreStore, names = f.helper.hide("ready"), "store lacks a regular ready"
			case "registration missing":
				delete(native, 3)
			case "registration foreign":
				state := native[3]
				state.UUID = osdLifecycleForeignUUID
				native[3] = state
			case "registration up":
				state := native[3]
				state.Up = true
				native[3] = state
			case "mon key":
				f.control.key = "AQDrotated=="
			case "cluster fsid served":
				f.control.fsid = osdLifecycleForeignUUID
			case "canceled":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}
			if osd, err := detached.Reopen(ctx); err == nil || osd != nil || !strings.Contains(err.Error(), names) {
				t.Fatalf("reopen with a changed %s: %v, %v", scenario, osd, err)
			}
			if f.runs != 0 || f.cluster.fleet.osdHandles.get(3) != nil || f.cluster.fleet.osdHandles.detachedOf(3) != detached || detached.reopened || len(f.helperWrites()) != 0 {
				t.Fatalf("refusal changed state: runs=%d writes=%v", f.runs, f.helperWrites())
			}
			restoreStore()
			f.control.native[3], f.control.key, f.control.fsid = savedState, savedKey, savedFSID
			if _, err := detached.Reopen(t.Context()); err != nil {
				t.Fatal("reopen after the refusal was resolved:", err)
			}
		})
	}
}

func TestDetachRefusesBeforeStoppingTheOSD(t *testing.T) {
	for _, scenario := range []string{"without volume storage", "unowned", "foreign registration", "network delay", "container pause", "removal pending", "no container"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRetainedFixture(t)
			id := 3
			switch scenario {
			case "without volume storage":
				f.cluster.settings.osdVolumeStorage = false
			case "unowned":
				id = 7
			case "foreign registration":
				state := f.control.native[3]
				state.UUID = osdLifecycleForeignUUID
				f.control.native[3] = state
			case "network delay":
				f.cluster.faults.entries = map[faultID]*faultEntry{{kind: faultNetworkProfile, key: "public/osd-lifecycle-3"}: {handle: struct{}{}}}
			case "container pause":
				f.cluster.faults.entries = map[faultID]*faultEntry{{kind: faultContainerPause, key: "osd-lifecycle-3"}: {handle: struct{}{}}}
			case "removal pending":
				f.cluster.fleet.osdHandles.get(3).purgeIssued = true
			case "no container":
				f.cluster.fleet.osdHandles.get(3).Container = nil
			}
			detached, err := osdHandle(t, t.Context(), f.cluster, id).Detach(t.Context())
			if err == nil || detached != nil {
				t.Fatal("detach admitted", scenario)
			}
			if scenario == "container pause" && !strings.Contains(err.Error(), "container pause or crash fault") {
				t.Fatalf("ambiguous fault: %v", err)
			}
			if (scenario == "without volume storage" || scenario == "network delay" || scenario == "container pause") && !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("%s: expected an invalid request, got %v", scenario, err)
			}
			if f.daemon.stops != 0 || f.daemon.terminations != 0 || f.cluster.native.calls.fenced["osd-lifecycle-3"] || f.cluster.fleet.osdHandles.get(3) == nil || f.cluster.fleet.osdHandles.get(3).detaching {
				t.Fatalf("refusal stopped, fenced or released osd.3: %v", err)
			}
		})
	}
	// A completed delay lease no longer targets the container.
	f := newRetainedFixture(t)
	f.cluster.faults.entries = map[faultID]*faultEntry{{kind: faultNetworkProfile, key: "public/osd-lifecycle-3"}: {handle: struct{}{},
		complete: func(context.Context) (bool, error) { return true, nil }}}
	if _, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); err != nil {
		t.Fatal("completed delay refused detach:", err)
	}
}

// A detach that fails after the fence keeps the OSD owned and fenced;
// RemoveOSD refuses it, and DetachOSD resumes where it stopped.
func TestPartialDetachStaysOwnedAndResumes(t *testing.T) {
	t.Run("removal failed", func(t *testing.T) {
		f := newRetainedFixture(t)
		f.daemon.terminateErr = errors.New("synthetic removal failure")
		if _, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); err == nil {
			t.Fatal("failed removal released the store")
		}
		osd := f.cluster.fleet.osdHandles.get(3)
		if osd == nil || !osd.detaching || osd.detachRemoved || f.cluster.fleet.osdHandles.detachedOf(3) != nil || !f.cluster.native.calls.fenced["osd-lifecycle-3"] {
			t.Fatalf("partial detach state %+v", osd)
		}
		if err := osdHandle(t, t.Context(), f.cluster, 3).Remove(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "being detached") || len(f.control.actions) != 0 {
			t.Fatal("RemoveOSD purged a detaching OSD:", err)
		}
		f.daemon.terminateErr = nil
		if _, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); err != nil {
			t.Fatal(err)
		}
		if f.daemon.terminations != 2 {
			t.Fatalf("terminations %d", f.daemon.terminations)
		}
	})
	t.Run("store unreadable after removal", func(t *testing.T) {
		f := newRetainedFixture(t)
		f.helper.write("whoami", "9")
		if _, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); err == nil || !strings.Contains(err.Error(), "holds osd.9") {
			t.Fatal("foreign store detached:", err)
		}
		if osd := f.cluster.fleet.osdHandles.get(3); osd == nil || !osd.detachRemoved || f.cluster.fleet.osdHandles.detachedOf(3) != nil {
			t.Fatal("removed container's OSD was not kept for retry")
		}
		f.helper.write("whoami", "3")
		if _, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); err != nil {
			t.Fatal(err)
		}
		if f.daemon.stops != 1 || f.daemon.terminations != 1 {
			t.Fatalf("resumed detach stopped or removed again: %d %d", f.daemon.stops, f.daemon.terminations)
		}
	})
}

func TestDetachedOSDHandleBelongsToOneCluster(t *testing.T) {
	f := newRetainedFixture(t)
	detached, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); err == nil || !strings.Contains(err.Error(), "already detached") {
		t.Fatal("second detach:", err)
	}
	if err := osdHandle(t, t.Context(), f.cluster, 3).Remove(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "reopen it") {
		t.Fatal("RemoveOSD of a detached OSD:", err)
	}
	// A detached OSD acts on the cluster that detached it, never on another
	// cluster, even one that is asked to adopt its store.
	other := newRetainedFixture(t)
	foreign := *detached
	foreign.cluster = other.cluster
	if _, err := foreign.Reopen(t.Context()); !errors.Is(err, ErrInvalidRequest) || other.runs != 0 || f.runs != 0 {
		t.Fatal("another cluster reopened the store:", err)
	}
	if _, err := (*DetachedOSD)(nil).Reopen(t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("nil detached OSD:", err)
	}
	if _, err := (&DetachedOSD{cluster: f.cluster, id: 3}).Reopen(t.Context()); err == nil || f.runs != 0 {
		t.Fatal("a forged detached OSD was reopened:", err)
	}
}

// Once the new container is requested the detached OSD is consumed: a
// failed start returns the new handle, which the cluster owns.
func TestFailedReopenKeepsTheCandidateOwned(t *testing.T) {
	f := newRetainedFixture(t)
	detached, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f.runErr = errors.New("synthetic readiness failure")
	osd, err := detached.Reopen(t.Context())
	if err == nil || osd == nil || osd.GetContainerID() != "osd-reopened-3" || f.cluster.fleet.osdHandles.get(3) != osd || !detached.reopened || f.cluster.fleet.osdHandles.detachedOf(3) != nil {
		t.Fatalf("failed reopen: %v %+v", err, osd)
	}
	if _, err := detached.Reopen(t.Context()); err == nil || f.runs != 1 {
		t.Fatal("a consumed detached OSD was replayed:", err)
	}
}

// The script refuses everything but a directory of regular files, and its
// error names the file. Values reach the caller byte for byte.
func TestRetainedStoreReadsOnlyRegularFiles(t *testing.T) {
	f := newRetainedFixture(t)
	read := func() (osdStoreIdentity, error) { return f.cluster.fleet.stores.retainedStore(t.Context(), 3) }
	refused := func(what, want string) {
		t.Helper()
		store, err := read()
		if !errors.Is(err, ErrNativeFailure) || !strings.Contains(err.Error(), want) || store != (osdStoreIdentity{}) {
			t.Fatalf("%s: %v", what, err)
		}
	}
	for _, name := range []string{"ready", "whoami", "fsid", "ceph_fsid", "keyring", "block"} {
		want := "store lacks a regular " + name
		restore := f.helper.hide(name)
		refused("missing "+name, want)
		if err := os.Symlink(f.helper.store+"."+name, f.helper.path(name)); err != nil {
			t.Fatal(err)
		}
		refused("symbolic link "+name, want)
		if err := errors.Join(os.Remove(f.helper.path(name)), os.Mkdir(f.helper.path(name), 0o700)); err != nil {
			t.Fatal(err)
		}
		refused("directory "+name, want)
		restore()
	}
	keyring := "# \xff\xfe\r\n[osd.3]\n\tkey = " + retainedKey + "\n"
	f.helper.write("keyring", keyring)
	store, err := read()
	if err != nil || store.whoami != "3\n" || store.osdUUID != osdLifecycleUUID+"\n" || store.clusterFSID != retainedClusterFSID+"\n" || store.keyring != keyring {
		t.Fatalf("store values changed: %v", err)
	}
	if inode, size, _ := strings.Cut(store.block, ":"); inode == "" || size != "15" {
		t.Fatalf("block identity %q", store.block)
	}
	moved := f.helper.store + ".moved"
	if err := os.Rename(f.helper.store, moved); err != nil {
		t.Fatal(err)
	}
	refused("missing directory", "directory is missing or a symbolic link")
	if err := os.Symlink(moved, f.helper.store); err != nil {
		t.Fatal(err)
	}
	refused("linked directory", "directory is missing or a symbolic link")
}

// growingTool is an offline tool container that runs GrowBlock's command on
// the local store, because its script names the mounted path /store.
type growingTool struct {
	osdMemoryContainerFake
	t     *testing.T
	block string
}

func (*growingTool) GetContainerID() string { return "offline-tool" }

func (g *growingTool) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	size, err := strconv.ParseInt(args[len(args)-1], 10, 64)
	if err != nil {
		g.t.Fatalf("unexpected tool command %q", args)
	}
	if err := os.Truncate(g.block, size); err != nil {
		g.t.Fatal(err)
	}
	return envelope(true, "", "", 0)
}

// Every operation reads the store only where a step may have changed it, and
// each read is one command in the helper.
func TestRetainedStoreOperationsReadTheStoreOnce(t *testing.T) {
	f := newRetainedFixture(t)
	f.cluster.fleet.stores.volume.helper = &checkpointHelper{retainedHelper: f.helper, restore: func() (int, error) { return 0, nil }}
	served := map[string]int{}
	f.control.served = func(command string) { served[command]++ }
	var d *DetachedOSD
	var p *OSDCheckpoint
	step := func(name string, reads, registrations int, run func() error) {
		t.Helper()
		f.helper.commands = nil
		clear(served)
		if err := run(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := len(f.helper.commands); got != reads || len(f.helperWrites()) != 0 {
			t.Errorf("%s ran %d helper commands, want %d store reads", name, got, reads)
		}
		if registrations < 0 {
			return
		}
		for _, command := range []string{"fsid", "osd dump --format json", "auth get-key osd.3"} {
			if served[command] != registrations {
				t.Errorf("%s ran %q %d times, want %d", name, command, served[command], registrations)
			}
		}
	}
	// Detach and Reopen also wait for osd.3, which takes more OSD map reads.
	step("Detach", 1, -1, func() (err error) { d, err = osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context()); return err })
	step("Checkpoint", 1, 1, func() (err error) { p, err = d.Checkpoint(t.Context(), 1<<30); return err })
	step("Restore", 2, 2, func() error { return p.Restore(t.Context()) })
	if err := p.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	tool := &OSDOfflineTool{detached: d, tool: newOfflineStoreTool()}
	tool.tool.cluster, tool.tool.started, tool.tool.ready = f.cluster, "tool-start", true
	tool.tool.container = &growingTool{osdMemoryContainerFake: osdMemoryContainerFake{running: true, startedAt: "tool-start"}, t: t, block: f.helper.path("block")}
	d.offlineTool = tool
	step("GrowBlock", 2, 1, func() error { return tool.GrowBlock(t.Context(), 4096) })
	if !strings.HasSuffix(d.store.block, ":4096") {
		t.Fatalf("block after growth %q", d.store.block)
	}
	d.offlineTool = nil
	step("Reopen", 1, -1, func() error { _, err := d.Reopen(t.Context()); return err })
}

// A checkpoint saves only the store that was detached, but a restore accepts
// a block file that an offline tool replaced after the checkpoint.
func TestCheckpointRefusesAChangedBlockThatRestoreAccepts(t *testing.T) {
	f := newRetainedFixture(t)
	f.cluster.fleet.stores.volume.helper = &checkpointHelper{retainedHelper: f.helper, restore: func() (int, error) { return 0, nil }}
	d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	restore := f.helper.hide("block")
	f.helper.write("block", "synthetic block")
	if p, err := d.Checkpoint(t.Context(), 1<<30); p != nil || err == nil || !strings.Contains(err.Error(), "store changed since it was detached: block") {
		t.Fatalf("checkpoint of a changed block = %v, %v", p, err)
	}
	restore()
	p, err := d.Checkpoint(t.Context(), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	f.helper.hide("block")
	f.helper.write("block", "replaced block")
	if err := p.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(d.store.block, ":14") {
		t.Fatalf("restore kept the old block identity %q", d.store.block)
	}
}
