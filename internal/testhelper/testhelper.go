// Package testhelper gives unit tests of the ceph, rbd, cephfs, rgw, fault,
// override and internal packages the synthetic cluster constructor, the
// privileged state accessors and the registry snapshots they need. Only
// _test.go files import it: internal/tools/testsupportcheck fails when a
// non-test file does. The rest of the module has no Test* function or method
// and no test-config or test-state struct in a non-test file.
//
// The package reaches unexported cluster state through one registered seam,
// hookreg.Test, which package ceph sets to its unitAccess value (ceph/unit_access.go).
// That value is not one of the hook values that production packages assert, and
// no other code links the helper to production internals.
package testhelper

import (
	"context"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// unitHooks is the seam that package ceph registers in hookreg.Test.
type unitHooks interface {
	UnitCluster(control testcontainers.Container, startupTimeout time.Duration, closed, hostNetwork bool,
		publicAddress, networkName string, osds int, placement ceph.OSDConfig, memStore bool,
		mode ceph.MessengerMode, images *ceph.ImageSet, managers map[string]testcontainers.Container) *ceph.Container
	UnitState(c *ceph.Container) (mu *sync.Mutex, control, config *sync.RWMutex, portLeases int)
	UnitNativeCount(c *ceph.Container) int
	UnitCustomizeDaemon(c *ceph.Container, customize testcontainers.ContainerCustomizer)
	UnitSetClosed(c *ceph.Container, closed bool)
	UnitSetControlPlane(c *ceph.Container, control testcontainers.Container)
	UnitSwapFeatureClient(ctx context.Context, c *ceph.Container, current, next testcontainers.Container) (bool, error)
	UnitSetConfig(c *ceph.Container, config []byte)
	UnitSetKeyring(c *ceph.Container, keyring []byte)
	UnitSetCephVersion(c *ceph.Container, version string)
	UnitSetNetworkRemoved(c *ceph.Container, removed bool)
	UnitNetworkRemoved(c *ceph.Container) bool
	UnitSetInitialOSDs(c *ceph.Container, osds int)
	UnitSetPoolDefaults(c *ceph.Container, replicas, minSize int)
	UnitSetStartupTimeout(c *ceph.Container, timeout time.Duration)
	UnitSetCephFSImage(c *ceph.Container, image string)
	UnitReplaceOSDs(c *ceph.Container, osds map[int]*ceph.OSDContainer)
	UnitOSDCount(c *ceph.Container) int
	UnitIdentifyOSD(c *ceph.Container, id int, uuid string)
	UnitServices(c *ceph.Container) map[string]testcontainers.Container
	UnitRecordService(c *ceph.Container, name string, ctr testcontainers.Container)
	UnitClientState(client *ceph.ClientConfig) (owner *ceph.Container, created, ready, removed bool)
	UnitApply(opts ...ceph.Option) ([]servicehook.Bootstrap, error)
	UnitPrepare(osds int, noInitialOSDs bool, pools []ceph.PoolConfig, opts ...ceph.Option) ([]ceph.PoolConfig, []servicehook.Bootstrap, error)
	UnitFaults(c *ceph.Container, kind string) map[string]any
	UnitFaultKinds() []string
	UnitHeld(c *ceph.Container, kind string) map[string]any
	UnitArmClock(c *ceph.Container, names ...string)
}

func get() unitHooks {
	h, ok := hookreg.Test.(unitHooks)
	if !ok {
		panic("testhelper: package ceph did not register its unit-test access")
	}
	return h
}

// TestConfig selects the settings of a unit-test cluster value.
//
//testdouble:unit-seam-client
type TestConfig struct {
	StartupTimeout time.Duration
	Closed         bool
	HostNetwork    bool
	PublicAddress  string
	NetworkName    string
	// OSDs adds owned OSD descriptors 0..OSDs-1 whose container is control
	// and whose CRUSH location is OSDPlacement.
	OSDs         int
	OSDPlacement ceph.OSDConfig
	// Managers adds owned MGRs by name. Each container answers State; the
	// control container runs their admin socket commands.
	Managers map[string]testcontainers.Container
	// MemStore selects the OSDMemStore object store instead of BlueStore.
	MemStore bool
	// MessengerMode selects the bootstrap messenger mode.
	MessengerMode ceph.MessengerMode
	// Images selects the role images; nil means one aggregate image.
	Images *ceph.ImageSet
}

// TestStateView points at a cluster's locks for unit tests. PortLeases is a
// count taken when TestState is called. The closed flag, the control plane, the
// options, the bootstrap record and the bridge-removal flag are written through the TestSet* functions.
//
//testdouble:unit-seam-client
type TestStateView struct {
	Mutex        *sync.Mutex
	ControlMutex *sync.RWMutex
	ConfigMutex  *sync.RWMutex
	PortLeases   int
}

// TestCluster builds a cluster value for unit tests: control runs the CLI.
//
//testdouble:unit-seam-client
func TestCluster(control testcontainers.Container, c TestConfig) *ceph.Container {
	return get().UnitCluster(control, c.StartupTimeout, c.Closed, c.HostNetwork, c.PublicAddress, c.NetworkName,
		c.OSDs, c.OSDPlacement, c.MemStore, c.MessengerMode, c.Images, c.Managers)
}

// TestState exposes a cluster's lock identities to unit tests.
//
//testdouble:unit-seam-client
func TestState(c *ceph.Container) TestStateView {
	mu, control, config, leases := get().UnitState(c)
	return TestStateView{Mutex: mu, ControlMutex: control, ConfigMutex: config, PortLeases: leases}
}

// TestCustomizeDaemon adds a customizer to subsequent MON and MGR launches
// so an integration test can act between a port lease release and Start.
//
//testdouble:unit-seam-client
func TestCustomizeDaemon(c *ceph.Container, customize testcontainers.ContainerCustomizer) {
	mu := TestState(c).Mutex
	mu.Lock()
	defer mu.Unlock()
	get().UnitCustomizeDaemon(c, customize)
}

// TestNativeCount reports commands still registered for cleanup.
//
//testdouble:unit-seam-client
func TestNativeCount(c *ceph.Container) int { return get().UnitNativeCount(c) }

// TestReplaceOSDs swaps the owned OSD descriptors of a cluster value for osds.
// It takes no lock: use it on a cluster no other goroutine uses, or while
// holding the mutex that TestState exposes.
//
//testdouble:unit-seam-client
func TestReplaceOSDs(c *ceph.Container, osds map[int]*ceph.OSDContainer) {
	get().UnitReplaceOSDs(c, osds)
}

// TestIdentifyOSD registers uuid as the native identity of the owned OSD id. It
// takes no lock: use it on a cluster no other goroutine uses, or while holding
// the mutex that TestState exposes.
//
//testdouble:unit-seam-client
func TestIdentifyOSD(c *ceph.Container, id int, uuid string) { get().UnitIdentifyOSD(c, id, uuid) }

// TestOSDCount is the number of OSD descriptors the cluster value owns, read
// without a lock.
//
//testdouble:unit-seam-client
func TestOSDCount(c *ceph.Container) int { return get().UnitOSDCount(c) }

// TestServices returns a copy of the service containers the cluster value
// owns. It takes no lock: hold the mutex that TestState exposes, or use a
// cluster no other goroutine uses.
//
//testdouble:unit-seam-client
func TestServices(c *ceph.Container) map[string]testcontainers.Container {
	return get().UnitServices(c)
}

// TestRecordService records ctr as the named service container of the cluster
// value, which Terminate then stops, without the admission of a service
// start. It takes no lock: hold the mutex that TestState exposes, or use a
// cluster no other goroutine uses.
//
//testdouble:unit-seam-client
func TestRecordService(c *ceph.Container, name string, ctr testcontainers.Container) {
	get().UnitRecordService(c, name, ctr)
}

// TestSetClosed sets or clears a cluster's closed flag. It takes no lock: hold
// the mutex that TestState exposes, or use a cluster no other goroutine uses.
//
//testdouble:unit-seam-client
func TestSetClosed(c *ceph.Container, closed bool) { get().UnitSetClosed(c, closed) }

// TestSetControlPlane replaces a cluster's control-plane container. It takes no
// lock: hold ControlMutex, or use a cluster no other goroutine uses.
//
//testdouble:unit-seam-client
func TestSetControlPlane(c *ceph.Container, control testcontainers.Container) {
	get().UnitSetControlPlane(c, control)
}

// TestSwapFeatureClient publishes next as a cluster's started client
// container (the one ClientContainer returns for a separate client image)
// when current is still the published one, and reports whether it did. It
// takes the client's startup lock itself, so it may be used on a live
// cluster; it does nothing for an aggregate image, whose client is the
// control-plane container.
//
//testdouble:unit-seam-client
func TestSwapFeatureClient(ctx context.Context, c *ceph.Container, current, next testcontainers.Container) (bool, error) {
	return get().UnitSwapFeatureClient(ctx, c, current, next)
}

// TestSetConfig replaces a cluster's recorded bootstrap configuration. It takes
// no lock: hold ConfigMutex, or use a cluster no other goroutine uses.
//
//testdouble:unit-seam-client
func TestSetConfig(c *ceph.Container, config []byte) { get().UnitSetConfig(c, config) }

// TestSetKeyring replaces a cluster's recorded admin keyring. It takes no lock:
// hold ConfigMutex, or use a cluster no other goroutine uses.
//
//testdouble:unit-seam-client
func TestSetKeyring(c *ceph.Container, keyring []byte) { get().UnitSetKeyring(c, keyring) }

// TestSetCephVersion replaces a cluster's recorded Ceph version. It takes no
// lock: use a cluster no other goroutine uses, or hold the mutex that TestState
// exposes.
//
//testdouble:unit-seam-client
func TestSetCephVersion(c *ceph.Container, version string) { get().UnitSetCephVersion(c, version) }

// TestSetNetworkRemoved marks a cluster's public bridge as removed or not. It
// takes no lock: hold the mutex that TestState exposes, or use a cluster no
// other goroutine uses.
//
//testdouble:unit-seam-client
func TestSetNetworkRemoved(c *ceph.Container, removed bool) { get().UnitSetNetworkRemoved(c, removed) }

// TestNetworkRemoved reports whether a cluster's public bridge is marked
// removed, read without a lock.
//
//testdouble:unit-seam-client
func TestNetworkRemoved(c *ceph.Container) bool { return get().UnitNetworkRemoved(c) }

// TestSetInitialOSDs sets a cluster's initial OSD count. It takes no lock.
//
//testdouble:unit-seam-client
func TestSetInitialOSDs(c *ceph.Container, osds int) { get().UnitSetInitialOSDs(c, osds) }

// TestSetPoolDefaults sets the replica count and minimum size that pool
// defaults resolve to. It takes no lock.
//
//testdouble:unit-seam-client
func TestSetPoolDefaults(c *ceph.Container, replicas, minSize int) {
	get().UnitSetPoolDefaults(c, replicas, minSize)
}

// TestSetStartupTimeout sets a cluster's startup timeout. It takes no lock.
//
//testdouble:unit-seam-client
func TestSetStartupTimeout(c *ceph.Container, timeout time.Duration) {
	get().UnitSetStartupTimeout(c, timeout)
}

// TestSetCephFSImage selects the image of the CephFS role. It takes no lock.
//
//testdouble:unit-seam-client
func TestSetCephFSImage(c *ceph.Container, image string) { get().UnitSetCephFSImage(c, image) }

// TestClientState returns a client identity's owner and lifecycle flags.
//
//testdouble:unit-seam-client
func TestClientState(client *ceph.ClientConfig) (owner *ceph.Container, created, ready, removed bool) {
	return get().UnitClientState(client)
}

// TestApply applies options to empty settings and returns the service
// bootstraps they record.
//
//testdouble:unit-seam-client
func TestApply(opts ...ceph.Option) ([]servicehook.Bootstrap, error) { return get().UnitApply(opts...) }

// TestPrepare validates an initial composition of osds OSDs and pools with
// opts applied, as Run does, and returns the resulting initial pool list and
// the prepared service bootstraps.
//
//testdouble:unit-seam-client
func TestPrepare(osds int, noInitialOSDs bool, pools []ceph.PoolConfig, opts ...ceph.Option) ([]ceph.PoolConfig, []servicehook.Bootstrap, error) {
	return get().UnitPrepare(osds, noInitialOSDs, pools, opts...)
}

// TestFaults snapshots the fault registry for unit tests. Call with the cluster
// mutex held.
//
//testdouble:unit-seam-client
func TestFaults(c *ceph.Container, kind faulthook.Kind) map[string]any {
	return get().UnitFaults(c, string(kind))
}

// TestFaultKinds returns every kind of the fault registry, as package ceph
// declares them.
//
//testdouble:unit-seam-client
func TestFaultKinds() []faulthook.Kind {
	var kinds []faulthook.Kind
	for _, name := range get().UnitFaultKinds() {
		kinds = append(kinds, faulthook.Kind(name))
	}
	return kinds
}

// TestHeld snapshots the handles that one override kind holds, for unit tests.
// Call with the cluster mutex held.
//
//testdouble:unit-seam-client
func TestHeld(c *ceph.Container, kind overridehook.Kind) map[string]any {
	return get().UnitHeld(c, string(kind))
}

// TestArmClock arms the named MONs of a unit-test cluster for clock offsets,
// with a placeholder interposer. It takes no lock: use it on a cluster no other
// goroutine uses.
//
//testdouble:unit-seam-client
func TestArmClock(c *ceph.Container, names ...string) { get().UnitArmClock(c, names...) }
