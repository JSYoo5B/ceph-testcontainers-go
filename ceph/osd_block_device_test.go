package ceph

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

func syntheticBlockDevice() osdBlockDevice {
	return osdBlockDevice{hostPath: "/dev/mapper/tc-scratch-0", major: 253, minor: 4, sizeBytes: 128 << 20}
}

func TestOSDBlockDeviceValidation(t *testing.T) {
	if err := syntheticBlockDevice().validate(); err != nil {
		t.Fatalf("valid device refused: %v", err)
	}
	for name, mutate := range map[string]func(*osdBlockDevice){
		"empty-path":       func(d *osdBlockDevice) { d.hostPath = "" },
		"raw-device":       func(d *osdBlockDevice) { d.hostPath = "/dev/sda" },
		"loop-device":      func(d *osdBlockDevice) { d.hostPath = "/dev/loop3" },
		"dm-alias":         func(d *osdBlockDevice) { d.hostPath = "/dev/dm-4" },
		"by-id-alias":      func(d *osdBlockDevice) { d.hostPath = "/dev/disk/by-id/x" },
		"mapper-control":   func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/control" },
		"mapper-root":      func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/" },
		"mapper-subdir":    func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/a/b" },
		"traversal":        func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/../sda" },
		"relative":         func(d *osdBlockDevice) { d.hostPath = "dev/mapper/x" },
		"docker-spec":      func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/x:/dev/sda:rw" },
		"whitespace":       func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/x y" },
		"trailing-newline": func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/x\n" },
		"leading-dot":      func(d *osdBlockDevice) { d.hostPath = "/dev/mapper/.x" },
		"zero-major":       func(d *osdBlockDevice) { d.major = 0 },
		"zero-size":        func(d *osdBlockDevice) { d.sizeBytes = 0 },
		"negative-size":    func(d *osdBlockDevice) { d.sizeBytes = -512 },
		"below-floor":      func(d *osdBlockDevice) { d.sizeBytes = 64<<20 - 512 },
		"unaligned-size":   func(d *osdBlockDevice) { d.sizeBytes = 128<<20 + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			d := syntheticBlockDevice()
			mutate(&d)
			if err := d.validate(); err == nil {
				t.Fatalf("%+v admitted", d)
			}
		})
	}
}

func blockDeviceRecipe() *osdLaunchRecipe {
	return &osdLaunchRecipe{image: "synthetic-osd-image", config: "[global]\nfsid = synthetic\n", adminKeyring: "k", osdKeyring: "k",
		id: 7, uuid: "synthetic-uuid", publicNetwork: "synthetic-public", owner: "synthetic-owner"}
}

func TestOSDLaunchRecipeMapsTheBlockDeviceIntoEachRequestOnly(t *testing.T) {
	r := blockDeviceRecipe()
	var plain testcontainers.GenericContainerRequest
	if err := r.Customize(&plain); err != nil {
		t.Fatal(err)
	}
	for key := range plain.Env {
		if strings.HasPrefix(key, "CEPH_OSD_BLOCK_DEVICE") {
			t.Fatalf("a recipe without a device sets %s", key)
		}
	}
	host := &container.HostConfig{}
	if plain.HostConfigModifier != nil {
		plain.HostConfigModifier(host)
	}
	if len(host.Devices) != 0 {
		t.Fatalf("a recipe without a device maps %v", host.Devices)
	}

	device := syntheticBlockDevice()
	if err := r.attachBlockDevice(device); err != nil {
		t.Fatal(err)
	}
	device.hostPath = "/dev/mapper/changed-by-caller"
	for range 2 {
		var req testcontainers.GenericContainerRequest
		if err := r.Customize(&req); err != nil {
			t.Fatal(err)
		}
		host := &container.HostConfig{Resources: container.Resources{Devices: []container.DeviceMapping{{PathOnHost: "/dev/synthetic", PathInContainer: "/dev/synthetic", CgroupPermissions: "r"}}}}
		req.HostConfigModifier(host)
		want := []container.DeviceMapping{
			{PathOnHost: "/dev/synthetic", PathInContainer: "/dev/synthetic", CgroupPermissions: "r"},
			{PathOnHost: "/dev/mapper/tc-scratch-0", PathInContainer: "/dev/tc-osd-block", CgroupPermissions: "rw"},
		}
		if !slices.Equal(host.Devices, want) {
			t.Fatalf("devices = %+v", host.Devices)
		}
		if req.Env["CEPH_OSD_BLOCK_DEVICE"] != "/dev/tc-osd-block" || req.Env["CEPH_OSD_BLOCK_DEVICE_ID"] != "253:4" || req.Env["CEPH_OSD_BLOCK_DEVICE_BYTES"] != "134217728" {
			t.Fatalf("device environment = %v", req.Env)
		}
		if host.Privileged || len(host.CapAdd) != 0 {
			t.Fatal("the device mapping must not add privilege or capabilities")
		}
	}
}

func TestOSDLaunchRecipeKeepsHostModeModifierWithABlockDevice(t *testing.T) {
	r := blockDeviceRecipe()
	r.hostNetwork, r.publicAddress = true, "192.0.2.7"
	if err := r.attachBlockDevice(syntheticBlockDevice()); err != nil {
		t.Fatal(err)
	}
	var req testcontainers.GenericContainerRequest
	if err := r.Customize(&req); err != nil {
		t.Fatal(err)
	}
	host := &container.HostConfig{}
	req.HostConfigModifier(host)
	if host.NetworkMode != "host" || len(host.Devices) != 1 {
		t.Fatalf("host mode %q, devices %v", host.NetworkMode, host.Devices)
	}
}

func TestOSDLaunchRecipeRefusesABlockDeviceItCannotUseAndStaysUnchanged(t *testing.T) {
	for name, setup := range map[string]func(*osdLaunchRecipe){
		"memstore":     func(r *osdLaunchRecipe) { r.memstore = true },
		"store volume": func(r *osdLaunchRecipe) { r.storeVolume = "synthetic-store" },
		"started":      func(r *osdLaunchRecipe) { r.started.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			r := blockDeviceRecipe()
			setup(r)
			if err := r.attachBlockDevice(syntheticBlockDevice()); err == nil {
				t.Fatal("unusable combination admitted")
			}
			if r.blockDevice.Load() != nil {
				t.Fatal("a refused attachment left a device behind")
			}
		})
	}
	t.Run("invalid", func(t *testing.T) {
		r := blockDeviceRecipe()
		if err := r.attachBlockDevice(osdBlockDevice{hostPath: "/dev/sda", major: 8, sizeBytes: 1 << 30}); err == nil || r.blockDevice.Load() != nil {
			t.Fatal("invalid device admitted")
		}
	})
	t.Run("second", func(t *testing.T) {
		r := blockDeviceRecipe()
		if err := r.attachBlockDevice(syntheticBlockDevice()); err != nil {
			t.Fatal(err)
		}
		other := syntheticBlockDevice()
		other.hostPath = "/dev/mapper/tc-scratch-1"
		if err := r.attachBlockDevice(other); err == nil || r.blockDevice.Load().hostPath != "/dev/mapper/tc-scratch-0" {
			t.Fatal("a second device replaced the first")
		}
	})
}

func TestOSDLaunchStartsOneContainerWithTheMappedBlockDevice(t *testing.T) {
	c, launch := preparedOSDLaunch(t)
	if err := launch.recipe.attachBlockDevice(syntheticBlockDevice()); err != nil {
		t.Fatal(err)
	}
	var calls int
	var host container.HostConfig
	created := &initialOSDDaemon{id: launch.osd.ID}
	c.fleet.stores.runner = func(_ context.Context, _ string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		calls++
		var req testcontainers.GenericContainerRequest
		for _, opt := range opts {
			if err := opt.Customize(&req); err != nil {
				t.Fatal(err)
			}
		}
		req.HostConfigModifier(&host)
		return created, nil
	}
	if err := c.osdFleet().startOSD(t.Context(), launch); err != nil || calls != 1 {
		t.Fatalf("start: %v after %d creations", err, calls)
	}
	if len(host.Devices) != 1 || host.Devices[0].PathOnHost != "/dev/mapper/tc-scratch-0" {
		t.Fatalf("started container devices = %+v", host.Devices)
	}
	if err := launch.recipe.attachBlockDevice(syntheticBlockDevice()); err == nil {
		t.Fatal("a consumed launch accepted a device")
	}
	if err := c.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
}
