package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// wiringCluster is a Docker-free cluster whose container runner records every
// creation request and answers with the given outcome.
type wiringCluster struct {
	*Container
	mon       *initialOSDMon
	creations []testcontainers.GenericContainerRequest
}

func newWiringCluster(t *testing.T, settings options, outcome func(id int) (testcontainers.Container, error)) *wiringCluster {
	t.Helper()
	settings.essentialImage = "synthetic-osd-image"
	c, mon, _ := newInitialOSDCluster(settings)
	c.bootstrap.config, c.bootstrap.keyring = []byte("[global]\nfsid = synthetic-cluster\n"), []byte("synthetic-admin-keyring")
	w := &wiringCluster{Container: c, mon: mon}
	c.fleet.stores.runner = func(_ context.Context, _ string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		var req testcontainers.GenericContainerRequest
		for _, opt := range opts {
			if err := opt.Customize(&req); err != nil {
				t.Fatal(err)
			}
		}
		w.creations = append(w.creations, req)
		return outcome(len(w.creations) - 1)
	}
	return w
}

// wire runs the wiring step the way its one caller must: with the topology
// lock held.
func (w *wiringCluster) wire(t *testing.T, device osdBlockDevice, lease string) (osdLaunch, error) {
	t.Helper()
	if err := w.lockTopology(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer w.mu.Unlock()
	return w.osdFleet().registerBlockDeviceOSD(t.Context(), OSDConfig{Root: "default", Host: "synthetic-host"}, w.settings.essentialImage, device, lease)
}

func nopOutcome(int) (testcontainers.Container, error) { return &osdMemoryContainerFake{}, nil }

func TestRegisterBlockDeviceOSDHandsBackAMappedUnstartedLaunchWithItsClaim(t *testing.T) {
	w := newWiringCluster(t, options{}, nopOutcome)
	launch, err := w.wire(t, claimDevice("a", 1), "lease-a")
	if err != nil {
		t.Fatal(err)
	}
	info, held := w.fleet.deviceClaims.claimOf(launch.osd.ID)
	if !held || info.lease != "lease-a" || info.device != claimDevice("a", 1) || info.attempted || w.fleet.deviceClaims.count() != 1 {
		t.Fatalf("claim %+v held %v, count %d", info, held, w.fleet.deviceClaims.count())
	}
	if launch.recipe.started.Load() || len(w.creations) != 0 || w.fleet.osdHandles.get(launch.osd.ID) != launch.osd {
		t.Fatal("the wiring step started or lost the launch")
	}
	if err := w.osdFleet().startOSD(t.Context(), launch); err != nil {
		t.Fatal(err)
	}
	req := w.creations[0]
	host := &container.HostConfig{}
	req.HostConfigModifier(host)
	if len(w.creations) != 1 || len(host.Devices) != 1 || host.Devices[0].PathOnHost != "/dev/mapper/a" ||
		req.Env["CEPH_OSD_BLOCK_DEVICE_ID"] != "253:1" {
		t.Fatalf("creations %d, devices %v, env %v", len(w.creations), host.Devices, req.Env)
	}
	if info, _ := w.fleet.deviceClaims.claimOf(launch.osd.ID); !info.attempted || info.lease != "lease-a" {
		t.Fatalf("claim after start %+v", info)
	}
}

// A refusal before registration publishes nothing at all: no OSD in the MON, no
// handle, no claim.
func TestRegisterBlockDeviceOSDRefusesBadInputsBeforeRegistering(t *testing.T) {
	for name, tc := range map[string]struct {
		device osdBlockDevice
		lease  string
	}{
		"raw device":      {osdBlockDevice{hostPath: "/dev/sda", major: 8, sizeBytes: 1 << 30}, "lease-a"},
		"empty lease":     {claimDevice("a", 1), ""},
		"spaced lease":    {claimDevice("a", 1), "lease a"},
		"overlong lease":  {claimDevice("a", 1), strings.Repeat("x", 129)},
		"newline lease":   {claimDevice("a", 1), "lease-a\n"},
		"zero major":      {osdBlockDevice{hostPath: "/dev/mapper/a", sizeBytes: 128 << 20}, "lease-a"},
		"unaligned bytes": {osdBlockDevice{hostPath: "/dev/mapper/a", major: 253, sizeBytes: 128<<20 + 1}, "lease-a"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWiringCluster(t, options{}, nopOutcome)
			launch, err := w.wire(t, tc.device, tc.lease)
			if err == nil || launch.osd != nil || launch.recipe != nil {
				t.Fatalf("launch %+v, err %v", launch, err)
			}
			if w.fleet.osdHandles.count() != 0 || len(w.mon.uuids) != 0 || w.fleet.deviceClaims.count() != 0 {
				t.Fatalf("handles %d, MON registrations %d, claims %d", w.fleet.osdHandles.count(), len(w.mon.uuids), w.fleet.deviceClaims.count())
			}
		})
	}
	t.Run("cancelled context", func(t *testing.T) {
		w := newWiringCluster(t, options{}, nopOutcome)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := w.osdFleet().registerBlockDeviceOSD(ctx, OSDConfig{Root: "default"}, "img", claimDevice("a", 1), "lease-a")
		if !errors.Is(err, context.Canceled) || w.fleet.osdHandles.count() != 0 || w.fleet.deviceClaims.count() != 0 {
			t.Fatalf("err %v, handles %d, claims %d", err, w.fleet.osdHandles.count(), w.fleet.deviceClaims.count())
		}
	})
}

// requireSealed checks that the returned launch cannot start: no container is
// created and the ordinary "do not replay" error is reported.
func requireSealed(t *testing.T, w *wiringCluster, launch osdLaunch) {
	t.Helper()
	if launch.osd == nil || launch.recipe == nil || !launch.recipe.started.Load() {
		t.Fatalf("launch %+v is not a registered, sealed launch", launch)
	}
	before := len(w.creations)
	err := w.osdFleet().startOSD(t.Context(), launch)
	if err == nil || !strings.Contains(err.Error(), "do not replay") || len(w.creations) != before || launch.osd.Container != nil {
		t.Fatalf("sealed launch started: %v, creations %d", err, len(w.creations)-before)
	}
}

func TestRegisterBlockDeviceOSDSealsTheRecipeWhenTheAttachIsRefused(t *testing.T) {
	w := newWiringCluster(t, options{osdObjectStore: OSDMemStore}, nopOutcome)
	launch, err := w.wire(t, claimDevice("a", 1), "lease-a")
	if err == nil {
		t.Fatal("attach admitted for a MemStore OSD")
	}
	requireSealed(t, w, launch)
	if w.fleet.deviceClaims.count() != 0 || launch.recipe.blockDevice.Load() != nil {
		t.Fatalf("claims %d, device %v", w.fleet.deviceClaims.count(), launch.recipe.blockDevice.Load())
	}
	if w.fleet.osdHandles.get(launch.osd.ID) != launch.osd {
		t.Fatal("the registered OSD is not owned for Terminate")
	}
}

func TestRegisterBlockDeviceOSDRefusedClaimChangesNothingAndSealsTheRecipe(t *testing.T) {
	for name, second := range map[string]struct {
		device osdBlockDevice
		lease  string
	}{
		"same lease token":   {claimDevice("b", 2), "lease-a"},
		"same node":          {claimDevice("a", 3), "lease-b"},
		"same major:minor":   {claimDevice("b", 1), "lease-b"},
		"fully repeated ask": {claimDevice("a", 1), "lease-a"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWiringCluster(t, options{}, nopOutcome)
			first, err := w.wire(t, claimDevice("a", 1), "lease-a")
			if err != nil {
				t.Fatal(err)
			}
			held, _ := w.fleet.deviceClaims.claimOf(first.osd.ID)
			launch, err := w.wire(t, second.device, second.lease)
			if err == nil {
				t.Fatal("conflicting claim admitted")
			}
			requireSealed(t, w, launch)
			if again, _ := w.fleet.deviceClaims.claimOf(first.osd.ID); again != held || w.fleet.deviceClaims.count() != 1 {
				t.Fatalf("the first claim changed: %+v -> %+v, count %d", held, again, w.fleet.deviceClaims.count())
			}
			if _, claimed := w.fleet.deviceClaims.claimOf(launch.osd.ID); claimed {
				t.Fatal("a refused claim was published")
			}
			// The first launch is unaffected.
			if err := w.osdFleet().startOSD(t.Context(), first); err != nil {
				t.Fatalf("first launch: %v", err)
			}
		})
	}
}

// After a successful wiring the claim obeys the table's own rules and nothing
// else drops it, whatever the lease owner does.
func TestRegisterBlockDeviceOSDClaimFollowsTheTablesRulesThroughUncertainStartup(t *testing.T) {
	t.Run("unattempted launch is released by sealing", func(t *testing.T) {
		w := newWiringCluster(t, options{}, nopOutcome)
		launch, err := w.wire(t, claimDevice("a", 1), "lease-a")
		if err != nil {
			t.Fatal(err)
		}
		if !w.fleet.deviceClaims.release(launch.osd.ID, false) || w.fleet.deviceClaims.count() != 0 {
			t.Fatal("never-attempted claim kept")
		}
		requireSealed(t, w, launch)
	})
	for name, outcome := range map[string]func(int) (testcontainers.Container, error){
		"lost create reply": func(int) (testcontainers.Container, error) { return nil, errors.New("create reply lost") },
		"readiness failure": func(int) (testcontainers.Container, error) { return &osdMemoryContainerFake{}, errors.New("not ready") },
		"mkfs failure after create": func(int) (testcontainers.Container, error) {
			return &osdMemoryContainerFake{}, errors.New("mkfs exited 1")
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWiringCluster(t, options{}, outcome)
			launch, err := w.wire(t, claimDevice("a", 1), "lease-a")
			if err != nil {
				t.Fatal(err)
			}
			if err := w.osdFleet().startOSD(t.Context(), launch); err == nil {
				t.Fatal("start failure hidden")
			}
			// The caller's lease token is still on the claim, and neither a
			// release without container evidence nor a failed scan drops it.
			if w.fleet.deviceClaims.release(launch.osd.ID, false) || w.fleet.deviceClaims.count() != 1 {
				t.Fatal("an attempted launch lost its claim without a confirmed container removal")
			}
			err = w.fleet.deviceClaims.settle(false)
			if err == nil || !strings.Contains(err.Error(), "lease lease-a") || !strings.Contains(err.Error(), "keep the lease chain") {
				t.Fatalf("settle without a scan = %v", err)
			}
			if info, _ := w.fleet.deviceClaims.claimOf(launch.osd.ID); !info.attempted || info.lease != "lease-a" {
				t.Fatalf("claim %+v", info)
			}
			// The same launch can never be replayed to retry the device.
			if err := w.osdFleet().startOSD(t.Context(), launch); err == nil || !strings.Contains(err.Error(), "do not replay") || len(w.creations) != 1 {
				t.Fatalf("replay: %v, creations %d", err, len(w.creations))
			}
			// Only the table's confirmation drops it.
			if err := w.fleet.deviceClaims.settle(true); err != nil || w.fleet.deviceClaims.count() != 0 {
				t.Fatalf("settle after the labeled removal = %v, claims %d", err, w.fleet.deviceClaims.count())
			}
		})
	}
}

func TestRegisterBlockDeviceOSDTwoOSDsNeverShareADevice(t *testing.T) {
	w := newWiringCluster(t, options{}, nopOutcome)
	a, err := w.wire(t, claimDevice("a", 1), "lease-a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := w.wire(t, claimDevice("b", 2), "lease-b")
	if err != nil {
		t.Fatal(err)
	}
	if a.osd.ID == b.osd.ID || w.fleet.deviceClaims.count() != 2 {
		t.Fatalf("osd.%d and osd.%d, claims %d", a.osd.ID, b.osd.ID, w.fleet.deviceClaims.count())
	}
}
