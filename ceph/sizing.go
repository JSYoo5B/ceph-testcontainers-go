package ceph

import (
	"regexp"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
	"github.com/testcontainers/testcontainers-go"
)

func init() { fixturesize.Resolve = resolveDemand }

func resolveDemand(image string, opts []testcontainers.ContainerCustomizer) (fixturesize.Snapshot, string) {
	var s fixturesize.Snapshot
	for _, opt := range opts {
		switch v := opt.(type) {
		case Option:
			if v == nil {
				return s, "nil cluster option"
			}
		case topologyOption:
			if len(v.raw) != 0 {
				return s, "container customizers have unknown demand"
			}
		default:
			return s, "container customizers have unknown demand"
		}
	}
	o, err := resolveOptions(image, opts)
	if err != nil {
		return s, "invalid or conflicting startup settings or unreadable configuration"
	}
	s = fixturesize.Snapshot{Monitors: o.monitors,
		Managers: o.managers, OSDs: o.osds,
		Store: string(o.objectStore()), Benchmark: string(o.osdBenchmark),
		MonitorVolumes: o.monitorVolume, OSDVolume: o.osdVolumeStorage, Block: o.blockSize, Shared: o.osdMemorySize,
		PerOSD: o.osdCapacity, PerMonitor: o.monitorCapacity}
	if s.Benchmark == "" {
		s.Benchmark = string(OSDBenchmarkNative)
	}
	if o.managers > 0 && o.osds > 0 {
		s.PGs = 1 // .mgr
	}
	if o.poolReplicas != 2 || o.poolMinSize != 1 {
		return s, "unmeasured cluster replica policy"
	}
	for _, p := range o.pools {
		if !s.AddPool(p.PGNum, p.Replicas, p.MinSize, p.ErasureCode != nil) {
			return s, "unmeasured pool policy or PG count"
		}
	}
	for _, b := range o.services {
		if b.Kind() == "rbd" {
			continue // InitialPools already merged
		}
		service, ok := b.(interface {
			AddDemand(*fixturesize.Snapshot) bool
		})
		if !ok || !service.AddDemand(&s) {
			return s, "unmeasured service configuration"
		}
	}
	if p := o.messengerPolicy; o.messengerMode != MessengerDefault || len(p.Monitors)+len(p.Managers)+len(p.OSDs) > 0 {
		return s, "unmeasured Messenger mode or policy"
	}
	if o.hostNetwork || o.separateClusterNetwork || o.addressFamily != AddressIPv4 {
		return s, "unmeasured network layout or regional overhead"
	}
	if len(o.userConfig) > 0 || len(o.clock.monitors) > 0 {
		return s, "custom tuning or clock instrumentation has unknown demand"
	}
	s.Regional = o.zones.enabled()
	if s.Regional && !measuredBoundary(o) {
		return s, "unmeasured regional placement"
	}
	s.ZoneHelper = o.zones.helperImage
	if len(o.services) == 1 && o.services[0].Kind() == "rbd" && len(o.services[0].InitialPools()) == 1 && len(o.pools) == 1 {
		p := o.pools[0]
		s.RBDPool = p.Name == "rbd" && p.PGNum == 8 && p.FailureDomain == "osd" && p.DeviceClass == ""
	}
	s.Release = splitRelease(*o.imageSet)
	if s.Release == "" {
		return s, "expected the official split images of one release, ghcr.io/jsyoo5b/ceph-testcontainers-<role>:official-<release>"
	}
	return s, ""
}

var splitEssential = regexp.MustCompile(`^ghcr\.io/jsyoo5b/ceph-testcontainers-essential:official-([0-9]+\.[0-9]+\.[0-9]+)$`)

// splitRelease returns the release of a complete set of official split
// images, or "" for any other layout. Whether that release was measured is
// decided by preflight.
func splitRelease(images ImageSet) string {
	found := splitEssential.FindStringSubmatch(images.Essential)
	if found == nil || images.MGR != images.Essential {
		return ""
	}
	for role, img := range map[string]string{"client": images.Client, "cephfs": images.CephFS, "rgw": images.RGW, "rbd-aux": images.RBDAux} {
		if img != "" && img != "ghcr.io/jsyoo5b/ceph-testcontainers-"+role+":official-"+found[1] {
			return ""
		}
	}
	return found[1]
}

// measuredBoundary matches the two-zone sample: MON, MGR and one OSD
// at quorum, with the remaining OSDs across the boundary.
func measuredBoundary(o options) bool {
	z := o.zones
	if len(z.names) != 2 || len(z.monitors)+len(z.managers) != 0 {
		return false
	}
	local := 0
	for _, d := range o.initialOSDs {
		if d.Zone == z.quorum {
			local++
		}
	}
	return local == 1
}
