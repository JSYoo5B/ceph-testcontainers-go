package cephfs

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
	"github.com/testcontainers/testcontainers-go"
)

func init() {
	fixturesize.CephFS = func() testcontainers.ContainerCustomizer { return defaultFilesystem() }
}

// AddDemand reads the normalized configs after Prepare.
func (b *cephFSBootstrap) AddDemand(s *fixturesize.Snapshot) bool {
	for _, c := range b.configs {
		if c.NoInitialMDS {
			return false
		}
		s.Active += c.ActiveMDS
		replay := 0
		if c.StandbyReplay {
			replay = min(c.ActiveMDS, c.StandbyMDS)
		}
		s.Replay += replay
		s.Standby += c.StandbyMDS - replay
		for _, p := range cephFSConfiguredPools(c) {
			if !s.AddPool(p.PGNum, p.Replicas, p.MinSize, p.ErasureCode != nil) {
				return false
			}
		}
	}
	return true
}
