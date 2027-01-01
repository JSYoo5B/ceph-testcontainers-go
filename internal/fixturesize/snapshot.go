// Package fixturesize connects preflight to the private Run preparation
// paths. Providers install their own functions once during initialization.
package fixturesize

import "github.com/testcontainers/testcontainers-go"

var (
	Resolve          func(string, []testcontainers.ContainerCustomizer) (Snapshot, string)
	RBD, CephFS, RGW func() testcontainers.ContainerCustomizer
)

// Snapshot carries only demand inputs. No credentials or raw options cross
// the boundary.
type Snapshot struct {
	Regional, RBDPool bool

	Monitors, Managers, OSDs, PGs     int
	Active, Replay, Standby, Gateways int
	Store, Benchmark, Release         string
	ZoneHelper                        string // of a regional cluster
	MonitorVolumes, OSDVolume         bool
	Block, Shared, PerOSD, PerMonitor int64
}

func (s *Snapshot) AddPool(pg, replicas, minSize int, ec bool) bool {
	if ec || replicas != 2 || minSize != 1 || pg < 1 || pg > 1<<20 {
		return false
	}
	s.PGs += pg
	return true
}
