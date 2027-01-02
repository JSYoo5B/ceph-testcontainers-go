package ceph

import (
	"cmp"
	"fmt"
	"maps"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// osdLaunchRecipe captures values, not file Readers or a mutable Container.
// Customize can build independent requests; this does not authorize another
// container creation. startOSD consumes started once, including uncertain errors.
// Storage names are mounts only, not retained-store descriptors or leases.
type osdLaunchRecipe struct {
	image, config, adminKeyring, osdKeyring string
	id                                      int
	uuid                                    string
	placement                               OSDConfig
	hostNetwork                             bool
	publicAddress, publicNetwork            string
	clusterNetwork, runVolume               string
	// storeVolume holds the OSD store in memory, in a volume or in a bounded
	// volume, which exclude each other. It is empty for a container-local store.
	storeVolume     string
	owner           string
	timeout         time.Duration
	memstore        bool
	benchmark       OSDBenchmarkPolicy
	quincyCandidate bool
	// zone enrolls the OSD in its zone of a cluster with zones.
	zone testcontainers.CustomizeRequestOption
	// blockDevice is set by attachBlockDevice before the recipe is started and
	// read by Customize; see osd_block_device.go.
	blockDevice atomic.Pointer[osdBlockDevice]
	started     atomic.Bool
}

// The caller holds c.mu. Strings own snapshots of the source slices; each
// request receives fresh file Readers, maps, wait strategy and mount options.
func (c *Container) newOSDLaunchRecipe(osd *OSDContainer, keyring []byte) *osdLaunchRecipe {
	config, admin := c.bootstrap.launchStrings()
	image := osd.image
	if image == "" {
		image = c.settings.essentialImage
	}
	r := &osdLaunchRecipe{image: image, config: config, adminKeyring: admin, osdKeyring: string(keyring),
		id: osd.ID, uuid: osd.nativeUUID, placement: osd.placement,
		hostNetwork: c.settings.hostNetwork, publicAddress: c.settings.publicAddress, publicNetwork: c.staticFacts().NetworkName,
		owner: c.startup.ownerID(), timeout: c.settings.startupTimeout,
		memstore: c.settings.objectStore() == OSDMemStore, benchmark: c.settings.osdBenchmark,
		zone: c.zoneMember(osd.placement.Zone, fmt.Sprintf("osd.%d", osd.ID))}
	r.quincyCandidate = c.settings.objectStore() == OSDBlueStore && len(c.settings.osdRocksDB(osd.ID)) == 0 && (image != c.settings.essentialImage || isQuincy(c.staticFacts().CephVersion))
	if c.nets.cluster != nil {
		r.clusterNetwork = c.nets.cluster.Name
	}
	r.runVolume = c.runDir.volumeName()
	memory, data := c.fleet.stores.launchVolumes()
	r.storeVolume = cmp.Or(memory, data, c.boundedStores.volume(fmt.Sprintf("osd.%d", osd.ID)))
	return r
}

func (r *osdLaunchRecipe) Customize(req *testcontainers.GenericContainerRequest) error {
	config, err := clientContainerConfig([]byte(r.config), nil)
	if err != nil {
		return err
	}
	attach := network.WithNetworkName(nil, r.publicNetwork)
	if r.hostNetwork {
		attach = hostContainerCustomizer(r.publicAddress)
	}
	opts := []testcontainers.ContainerCustomizer{
		attach,
		testcontainers.WithFiles(textFile("/etc/ceph/ceph.conf", config, 0o644),
			textFile("/etc/ceph/ceph.client.admin.keyring", []byte(r.adminKeyring), 0o600)),
		testcontainers.WithEntrypoint("/bin/sh", "/tc/osd.sh"), testcontainers.WithCmd(),
		testcontainers.WithEnv(map[string]string{
			"CEPH_OSD_ID": strconv.Itoa(r.id), "CEPH_OSD_UUID": r.uuid, "CEPH_OSD_HOST": r.placement.Host,
			"CEPH_OSD_ROOT": r.placement.Root, "CEPH_OSD_ZONE": r.placement.Zone, "CEPH_OSD_RACK": r.placement.Rack, "CEPH_OSD_DEVICE_CLASS": r.placement.DeviceClass,
			"CEPH_OSD_STARTUP_BENCHMARK": string(r.benchmark),
		}),
		testcontainers.WithFiles(scriptFile("osd"), textFile("/etc/ceph/osd.keyring", []byte(r.osdKeyring), 0o600)),
		clusterutil.WaitReady(r.timeout, wait.ForExec([]string{"test", "-S", adminSocketPath(fmt.Sprintf("osd.%d", r.id))})),
	}
	if r.quincyCandidate && r.blockDevice.Load() == nil {
		opts = append(opts, testcontainers.WithEnv(map[string]string{"CEPH_OSD_QUINCY_ANNEX": quincyAnnex}))
	}
	if r.storeVolume != "" {
		opts = append(opts, osdLaunchVolume(r.storeVolume, "/var/lib/ceph/osd", true))
	}
	if r.runVolume != "" {
		opts = append(opts, osdLaunchVolume(r.runVolume, adminSocketDir, false))
	}
	// attachBlockDevice refused a device with MemStore or volume storage,
	// fields that do not change after the recipe is built.
	if device := r.blockDevice.Load(); device != nil {
		opts = append(opts, device.customizer())
	}
	if r.clusterNetwork != "" {
		opts = append(opts, network.WithNetworkName(nil, r.clusterNetwork))
	}
	opts = append(opts, testcontainers.WithLabels(map[string]string{clusterOwnerLabel: r.owner}))
	if r.zone != nil {
		opts = append(opts, r.zone)
	}
	for _, opt := range opts {
		if err := opt.Customize(req); err != nil {
			return err
		}
	}
	return nil
}

func osdLaunchVolume(name, target string, noCopy bool) testcontainers.CustomizeRequestOption {
	return testcontainers.WithMounts(testcontainers.ContainerMount{
		Source: testcontainers.DockerVolumeMountSource{Name: name, VolumeOptions: &mount.VolumeOptions{
			NoCopy: noCopy, Labels: maps.Clone(testcontainers.GenericLabels()),
		}},
		Target: testcontainers.ContainerMountTarget(target),
	})
}
