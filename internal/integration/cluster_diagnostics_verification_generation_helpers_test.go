package integration_test

import "github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"

const restartEnvelope = `^(?:(?:cluster )?\S+ mon\.a \(mon\.\d+\) \d+ : cluster (?:\[WRN\]|3) |\S+ +[0-9a-f]+ +-?\d+ +log_channel\(cluster\) log \[WRN\] : )`

func restartNoDownWarning() finalize.LogExpectation {
	// Docker can deliver the MON's setup warning after activation and can
	// capture it twice. Permit only this message, in either Ceph log envelope.
	return finalize.LogExpectation{
		Name:    "restart-nodown-setup",
		Daemon:  "mon.a",
		Event:   finalize.LogClusterWarning,
		Pattern: restartEnvelope + `Health check failed: nodown flag\(s\) set \(OSDMAP_FLAGS\)$`,
	}
}

// Docker may deliver the pool setup warning after activation. Only the
// observers spanning the stop can also expect the single OSD and its
// enclosing host and root to be marked down.
func restartHealthWarnings(spansStop bool) []finalize.LogExpectation {
	rules := []finalize.LogExpectation{restartNoDownWarning(), {
		Name: "single-replica-pool", Daemon: "mon.a", Event: finalize.LogClusterWarning,
		Pattern: restartEnvelope + `Health check update: 2 pool\(s\) have no replicas configured \(POOL_NO_REDUNDANCY\)$`,
	}}
	if spansStop {
		rules = append(rules, finalize.LogExpectation{
			Name: "one-osd-stop", Daemon: "mon.a", Event: finalize.LogClusterWarning,
			Pattern: restartEnvelope + `Health check failed: 1 (?:osds down \(OSD_DOWN\)|host \(1 osds\) down \(OSD_HOST_DOWN\)|root \(1 osds\) down \(OSD_ROOT_DOWN\))$`,
		})
	}
	return rules
}
