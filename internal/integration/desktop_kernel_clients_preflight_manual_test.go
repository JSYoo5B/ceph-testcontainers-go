package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// kernelPreflightNoPython is an image without python3, which cannot run the
// kernel client probe.
const kernelPreflightNoPython = harness.BusyboxImage

// kernelClientState is the engine kernel's registration of the clients, its
// modules and its RBD mappings, read from an observer container.
type kernelClientState struct {
	Release        string   `json:"release"`
	Machine        string   `json:"machine"`
	RBDBus         bool     `json:"rbd_bus"`
	Ext4           bool     `json:"ext4"`
	MkfsExt4       bool     `json:"mkfs_ext4"`
	CephFilesystem bool     `json:"ceph_filesystem"`
	Modules        []string `json:"modules"`
	Mappings       []string `json:"mappings"`
}

const kernelStateScript = `import json, os, shutil
def lines(path):
    try:
        with open(path) as f:
            return f.read().splitlines()
    except OSError:
        return []
devices = "/sys/bus/rbd/devices"
mappings = sorted(d + " " + "".join(lines(os.path.join(devices, d, "client_id"))) for d in os.listdir(devices)) if os.path.isdir(devices) else []
print(json.dumps({"release": os.uname().release, "machine": os.uname().machine, "rbd_bus": os.path.isdir("/sys/bus/rbd"),
    "ext4": any(l.split()[-1:] == ["ext4"] for l in lines("/proc/filesystems")),
    "mkfs_ext4": shutil.which("mkfs.ext4") is not None,
    "ceph_filesystem": any(l.split()[-1:] == ["ceph"] for l in lines("/proc/filesystems")),
    "modules": sorted(l.split()[0] for l in lines("/proc/modules") if l), "mappings": mappings}))`

// kernelProbe reads the kernelClientState in ctr.
func kernelProbe(t *testing.T, ctx context.Context, ctr testcontainers.Container, out *kernelClientState) {
	t.Helper()
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, ctr, "python3", "-I", "-c", kernelStateScript)), out); err != nil {
		t.Fatal(err)
	}
}

var kernelPreflightClients = []preflight.Capability{preflight.CapabilityKernelRBD, preflight.CapabilityKernelCephFS}

func logKernelPreflight(t *testing.T, name string, report *preflight.Report) {
	t.Helper()
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s preflight:\n%s%s", name, report, data)
}

// requireKernelVerdict checks that the helper level check of key agrees with
// the registration that the kernel client tests read: observed when it is
// registered, unavailable as the environment's when it is not.
func requireKernelVerdict(t *testing.T, report *preflight.Report, key preflight.CheckKey, registered bool) {
	t.Helper()
	check, ok := report.Lookup(key)
	want := preflight.StateUnavailable
	if registered {
		want = preflight.StateObserved
	}
	if !ok || check.State != want || (want == preflight.StateUnavailable && check.Kind != preflight.KindEnvironment) {
		t.Fatalf("%s is %+v; the kernel client state says registered=%t", key, check, registered)
	}
}

// TestPreflightKernelClientsMatchRegistration compares the kernel client
// preflight with the registration that the tests of this batch read before
// they map or mount: the RBD bus and the ceph filesystem type, from a
// privileged client container with the engine's /dev. Inspection changes
// nothing on the engine; the helper level starts only its owned helpers,
// removes them, and leaves the engine's client modules, RBD bus, ceph
// filesystem type and RBD mappings as they were. An image without python3 is
// the image's failure and judges no kernel check. It is manual because what it
// compares depends on the rbd and ceph modules that the engine host has loaded.
func TestPreflightKernelClientsMatchRegistration(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	image := harness.NativeClientImage(t, harness.EssentialImage(t))

	observer, err := testcontainers.Run(ctx, image, ceph.WithIdleEntrypoint(),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.Privileged = true
			host.Binds = append(host.Binds, "/dev:/dev")
		}))
	testcontainers.CleanupContainer(t, observer)
	if err != nil {
		t.Fatal(err)
	}
	var before kernelClientState
	kernelProbe(t, ctx, observer, &before)
	t.Logf("KERNEL_CLIENT_STATE kernel=%s machine=%s modules=%v rbd_bus=%t ceph_filesystem=%t mappings=%d image=%s",
		before.Release, before.Machine, before.Modules, before.RBDBus, before.CephFilesystem, len(before.Mappings), image)

	// Inspection starts, pulls and removes nothing.
	beforeContainers, beforeImages := engineInventory(ctx, t, docker)
	inspected, err := preflight.Observe(ctx, preflight.Request{Capabilities: kernelPreflightClients})
	if err != nil {
		t.Fatal(err)
	}
	logKernelPreflight(t, "inspect", inspected)
	afterContainers, afterImages := engineInventory(ctx, t, docker)
	if !slices.Equal(beforeContainers, afterContainers) || !slices.Equal(beforeImages, afterImages) {
		t.Fatalf("inspect changed the engine: containers %v -> %v, images %v -> %v", beforeContainers, afterContainers, beforeImages, afterImages)
	}
	if len(inspected.Helpers) != 0 || inspected.Verdict(preflight.CapabilityKernelRBD) != preflight.StateUnknown || inspected.Verdict(preflight.CapabilityKernelCephFS) != preflight.StateUnknown {
		t.Fatalf("inspect verdicts:\n%s", inspected)
	}

	// The helper level agrees with the registration on this engine. On a
	// Linux engine the probe is conclusive.
	report, err := preflight.Observe(ctx, preflight.Request{Capabilities: kernelPreflightClients, Level: preflight.LevelHelper, Images: preflight.Images{Ceph: image}})
	logKernelPreflight(t, "helper", report)
	if err != nil {
		t.Fatal(err)
	}
	requireKernelVerdict(t, report, preflight.CheckKeyKernelRBDDriver, before.RBDBus)
	requireKernelVerdict(t, report, preflight.CheckKeyKernelCephFSFilesystem, before.CephFilesystem)
	for _, check := range report.Checks {
		if check.State == preflight.StateUnknown {
			t.Fatalf("the helper probe of a Linux engine left %s unknown:\n%s", check.Key, report)
		}
	}
	if len(report.Helpers) != 2 {
		t.Fatalf("helpers %+v", report.Helpers)
	}
	for _, helper := range report.Helpers {
		if !helper.Started || !helper.Released {
			t.Fatalf("helper %+v", helper)
		}
	}
	checkSavedRBDProbe(t, ctx, image, before)
	owned, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: make(mobycl.Filters).Add("label", "org.testcontainers.ceph.preflight-owner")})
	if err != nil {
		t.Fatal(err)
	}
	if len(owned.Items) != 0 {
		t.Fatalf("preflight left %d helpers", len(owned.Items))
	}
	var after kernelClientState
	kernelProbe(t, ctx, observer, &after)
	if after.RBDBus != before.RBDBus || after.CephFilesystem != before.CephFilesystem || !slices.Equal(after.Modules, before.Modules) || !slices.Equal(after.Mappings, before.Mappings) {
		t.Fatalf("preflight changed the engine kernel: %+v -> %+v", before, after)
	}

	// An image that cannot run the probe is the image's failure: the kernel
	// checks stay unknown and the helper still goes.
	negative, err := preflight.Observe(ctx, preflight.Request{Capabilities: kernelPreflightClients, Level: preflight.LevelHelper, Images: preflight.Images{Ceph: kernelPreflightNoPython}})
	logKernelPreflight(t, "image without python3", negative)
	if !errors.Is(err, ceph.ErrImageCapability) {
		t.Fatalf("error %v, want ceph.ErrImageCapability", err)
	}
	for _, key := range []preflight.CheckKey{preflight.CheckKeyKernelRBDDriver, preflight.CheckKeyKernelCephFSFilesystem} {
		if check, _ := negative.Lookup(key); check.State != preflight.StateUnknown {
			t.Fatalf("%s of an image without python3: %+v", key, check)
		}
	}
	if negative.Verdict(preflight.CapabilityKernelRBD) != preflight.StateUnknown || negative.Verdict(preflight.CapabilityKernelCephFS) != preflight.StateUnknown {
		t.Fatalf("image without python3:\n%s", negative)
	}
	for _, helper := range negative.Helpers {
		if !helper.Started || !helper.Released {
			t.Fatalf("helper %+v", helper)
		}
	}
}

// Compare a fresh volume report with the observer's independent filesystem
// and executable lookups. Both containers use the same client image.
func checkSavedRBDProbe(t *testing.T, ctx context.Context, image string, before kernelClientState) {
	t.Helper()
	report, err := preflight.Observe(ctx, preflight.Request{
		Capabilities: []preflight.Capability{preflight.CapabilityKernelRBD},
		Level:        preflight.LevelHelper, Images: preflight.Images{Ceph: image},
		Filesystem: krbd.Ext4{SizeMiB: 64, FormatImage: image},
	})
	if err != nil {
		t.Fatalf("fresh ext4: %v, %v", err, report)
	}
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	var decoded preflight.Report
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	requireKernelVerdict(t, &decoded, preflight.CheckKeyKernelRBDFilesystem, before.Ext4)
	formatter, ok := decoded.Lookup(preflight.CheckKeyKernelRBDFormatter)
	want := preflight.StateObserved
	if !before.MkfsExt4 {
		want = preflight.StateUnavailable
	}
	if !ok || formatter.State != want || (!before.MkfsExt4 && formatter.Kind != preflight.KindImage) {
		t.Fatalf("formatter %+v, observer found mkfs.ext4=%t", formatter, before.MkfsExt4)
	}
	op := preflight.Operation{Capability: preflight.CapabilityKernelRBD, RBD: preflight.RBDProbe{Mode: "fresh", Filesystem: "ext4"}}
	got := decoded.Coverage(op)
	if !got.Complete || got.Verdict != report.Verdict(op.Capability) || len(got.CollectionFailures) != 0 ||
		len(decoded.Helpers) != 2 || len(got.CleanupFailures) != 0 {
		t.Fatalf("saved ext4: %+v, %s", got, &decoded)
	}
	t.Logf("saved fresh ext4: registered=%t mkfs.ext4=%t coverage=%+v", before.Ext4, before.MkfsExt4, got)
}
