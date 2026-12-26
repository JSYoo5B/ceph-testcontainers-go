package rgw

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
	"github.com/testcontainers/testcontainers-go"
)

func init() { fixturesize.RGW = func() testcontainers.ContainerCustomizer { return defaultGateway() } }

// AddDemand counts the default gateway's root, control, metadata and log
// pools. Other zones and provisioning policies need their own measurements.
func (b *rgwBootstrap) AddDemand(s *fixturesize.Snapshot) bool {
	for _, c := range b.configs {
		if c.Realm != "" || c.Zonegroup != "" || c.Zone != "" || c.SkipUserCreation || c.TLS != nil {
			return false
		}
		s.Gateways++
	}
	if s.Gateways > 0 {
		s.PGs += 4 * 8
	}
	return true
}
