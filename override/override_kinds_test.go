package override

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// restorer is the Restore of one override handle.
type restorer interface{ Restore(context.Context) error }

// overrideKind is one kind of override on a fresh fixture cluster.
type overrideKind struct {
	name string
	// protocol is zero for a messenger policy, whose handle only groups config
	// overrides.
	protocol protocol
	// setup returns the cluster, its control container and the override.
	setup func(*testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error))
	// applies and restores start the first native write of each operation.
	applies, restores []string
}

// overrideKinds are the kinds that hold the cluster mutex and write through
// the control container.
var overrideKinds = []overrideKind{
	{"config", configProtocol, func(*testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error)) {
		f := &configFixture{}
		c := newConfigFixture(f)
		return c, f, func(ctx context.Context) (restorer, error) {
			return SetConfig(ctx, c, ceph.ConfigSetting{Section: "osd", Name: "debug_osd", Value: "2"})
		}
	}, []string{"config", "set"}, []string{"config", "rm"}},
	{"messenger policy", protocol{}, func(*testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error)) {
		f := &configFixture{}
		c := newConfigFixture(f)
		return c, f, func(ctx context.Context) (restorer, error) {
			return SetMessengerPolicy(ctx, c, ceph.MessengerPolicy{OSDs: []ceph.MessengerConnectionMode{ceph.MessengerCRC}})
		}
	}, []string{"config", "set"}, []string{"config", "rm"}},
	{"blocklist", blocklistProtocol, func(t *testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error)) {
		c, f := newBlocklistFixture(t)
		return c, f, func(ctx context.Context) (restorer, error) {
			return AddBlocklist(ctx, c, blocklistTestAddress, time.Minute)
		}
	}, []string{"osd", "blocklist", "add"}, []string{"osd", "blocklist", "rm"}},
	{"OSD flag", osdFlagProtocol, func(t *testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error)) {
		c, f := newOSDFlagFixture(t)
		return c, f, func(ctx context.Context) (restorer, error) { return SetOSDFlag(ctx, c, ceph.OSDFlagNoOut, true) }
	}, []string{"osd", "set"}, []string{"osd", "unset"}},
	// Lowered ratios are written from the lowest and restored from the highest.
	{"full ratios", fullRatiosProtocol, func(t *testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error)) {
		c, f := newFullRatiosFixture(t)
		return c, f, func(ctx context.Context) (restorer, error) {
			return SetFullRatios(ctx, c, ceph.FullRatios{NearFull: .1, BackfillFull: .2, Full: .3})
		}
	}, []string{"osd", "set-nearfull-ratio"}, []string{"osd", "set-full-ratio"}},
	{"MGR module", mgrModuleProtocol, func(*testing.T) (*ceph.Container, testcontainers.Container, func(context.Context) (restorer, error)) {
		f := newMGRModuleFixture()
		c := mgrModuleCluster(f)
		return c, f, func(ctx context.Context) (restorer, error) { return SetMGRModule(ctx, c, "mirroring", true) }
	}, []string{"mgr", "module", "enable"}, []string{"mgr", "module", "disable"}},
}
