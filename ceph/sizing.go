package ceph

import (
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
	if o.hostNetwork || o.separateClusterNetwork || o.addressFamily != AddressIPv4 || o.zones.enabled() {
		return s, "unmeasured network layout or regional overhead"
	}
	if len(o.userConfig) > 0 || len(o.clock.monitors) > 0 {
		return s, "custom tuning or clock instrumentation has unknown demand"
	}
	s.Release = splitRelease(*o.imageSet)
	if s.Release == "" {
		return s, "expected a measured official split image layout"
	}
	return s, ""
}

func splitRelease(images ImageSet) string {
	for _, release := range []string{"19.2.7", "20.2.5"} {
		prefix := "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-" + release + "-"
		if images.Essential != prefix+"essential" || images.MGR != images.Essential {
			continue
		}
		match := true
		for role, img := range map[string]string{"client": images.Client, "cephfs": images.CephFS, "rgw": images.RGW, "rbd-aux": images.RBDAux} {
			if img != "" && img != prefix+role {
				match = false
			}
		}
		if match {
			return release
		}
	}
	return ""
}
