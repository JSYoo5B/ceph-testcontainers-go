package ceph

import "fmt"

const stretchRuleName = "tc-stretch"

func (z zoneSettings) monitorZone(name string) string {
	for _, p := range z.monitors {
		if p.Name == name {
			return p.Zone
		}
	}
	return z.quorum
}

func validateStretch(s options) error {
	z := s.zones
	if !z.stretch() {
		return nil
	}
	if len(z.names) != 3 || s.noInitialManagers || s.noInitialOSDs {
		return fmt.Errorf("stretch mode needs two data zones, a tiebreaker zone, initial managers and OSDs")
	}
	if s.poolDefaultsSet && (s.poolReplicas != 4 || s.poolMinSize != 2) {
		return fmt.Errorf("stretch mode requires pool defaults 4/2")
	}
	tie := z.monitorZone(z.tiebreaker)
	monitors := map[string]int{}
	found := false
	for i := range s.monitors {
		name := daemonName(i)
		found = found || name == z.tiebreaker
		monitors[z.monitorZone(name)]++
	}
	if !found || monitors[tie] != 1 || len(monitors) != 3 {
		return fmt.Errorf("stretch mode needs one initial tiebreaker MON %q alone in its zone and MONs in both data zones", z.tiebreaker)
	}
	counts := map[string]int{}
	hosts := map[string]map[string]bool{}
	for i, osd := range s.initialOSDs {
		if osd.Zone == tie || resolveOSDDefaults(s, osd).Root != clusterCRUSHRoot(s) {
			return fmt.Errorf("stretch mode requires OSD %d in a data zone under root %q", i, clusterCRUSHRoot(s))
		}
		host := osd.Host
		if host == "" {
			host = fmt.Sprintf("osd-%d", i)
		}
		if hosts[osd.Zone] == nil {
			hosts[osd.Zone] = map[string]bool{}
		}
		hosts[osd.Zone][host] = true
		counts[osd.Zone]++
	}
	// Initial OSDs share one size, so counts give the relative bucket weights.
	low, high := len(s.initialOSDs), 0
	for _, zone := range z.names {
		if zone == tie {
			continue
		}
		if len(hosts[zone]) < 2 {
			return fmt.Errorf("stretch mode needs two distinct OSD hosts in zone %q", zone)
		}
		low = min(low, counts[zone])
		high = max(high, counts[zone])
	}
	if 10*(high-low) > low {
		return fmt.Errorf("stretch mode site weights differ by more than 10%% (%d and %d OSDs)", low, high)
	}
	return nil
}

func checkStretchPool(s options, p PoolConfig) error {
	if s.zones.stretch() && (p.ErasureCode != nil || p.Replicas != 4 || p.MinSize != 2 || p.FailureDomain != "host" || p.DeviceClass != "" || p.CRUSHRoot != clusterCRUSHRoot(s)) {
		return invalidRequest("stretch mode requires replicated pool %q with size 4, min_size 2, host placement under %q and no device class", p.Name, clusterCRUSHRoot(s))
	}
	return nil
}
