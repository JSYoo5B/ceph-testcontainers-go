package cephfs

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// cephFSColdMDS is the identity of a filesystem that Start created without an
// MDS, recorded once its setup was confirmed. The first start of an MDS may be
// tried one time: attempted is set before the command that creates the key, so
// a start that fails or loses its reply is not tried again. The identity is
// read again before that start, because the setup gate does not stop changes
// made outside the fixture. A filesystem whose setup failed has no record.
type cephFSColdMDS struct {
	fsid      string
	identity  *fsbase.NativeIdentity
	pools     map[string]int64
	dataPools []int64
	attempted bool
}

// captureColdMDS records the identity of a filesystem that was created without
// an MDS. It reads the identity twice, around the check that the name of the
// first MDS has no key.
func (f mdsFleet) captureColdMDS(ctx context.Context, originalFSID string) error {
	fsid, err := readColdFSID(ctx, f.core.Volumes(), &cephFSColdMDS{fsid: originalFSID})
	if err != nil {
		return err
	}
	state, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return clusterutil.OperationError(ctx, "read cold filesystem pools", err)
	}
	cold := &cephFSColdMDS{fsid: fsid, identity: f.core.Native(), pools: make(map[string]int64), dataPools: slices.Clone(state.DataPools)}
	if cold.identity == nil || len(state.DataPools) != 1+len(f.config.AdditionalDataPools) {
		return errors.New("cold filesystem setup is incomplete")
	}
	for _, config := range cephFSConfiguredPools(*f.config) {
		pool, err := state.PoolByName(config.Name)
		if err != nil || pool.ID < 0 {
			return errors.New("cold filesystem pool identity is unavailable")
		}
		cold.pools[pool.Name] = pool.ID
	}
	if err := f.verifyColdMDS(ctx, cold); err != nil {
		return err
	}
	if err := f.checkColdMDSAuth(ctx); err != nil {
		return err
	}
	if err := f.verifyColdMDS(ctx, cold); err != nil {
		return err
	}
	if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
		return err
	}
	defer servicehook.Unlock(f.core.Cluster())
	if err := ctx.Err(); err != nil {
		return err
	}
	if !f.core.Registered() || f.core.Native() != cold.identity || *f.first != nil || f.mds.roster.count() != 0 {
		return servicehook.Invalid(errors.New("cold filesystem ownership changed before confirmation"))
	}
	f.mds.coldMDS = cold
	return nil
}

// scaleColdMDS is the first ScaleMDS of a filesystem without an MDS: it starts
// one active MDS under the rule of cephFSColdMDS and checks afterwards that
// the cluster and the pools are still the recorded ones. Later calls scale as
// usual. The caller holds the setup gate.
func (f mdsFleet) scaleColdMDS(parent context.Context, active, standby int, start func(context.Context) error) error {
	if active != 1 || standby != 0 {
		return servicehook.Invalid(errors.New("first cold MDS scale requires one active and zero standby"))
	}
	c := f.core.Cluster()
	ctx, cancel := context.WithTimeout(parent, servicehook.StartupTimeout(c))
	defer cancel()
	cold, err := f.unstartedColdMDS(ctx)
	if err != nil {
		return err
	}
	if err := f.verifyColdMDS(ctx, cold); err != nil {
		return err
	}
	if err := f.checkColdMDSAuth(ctx); err != nil {
		return err
	}
	// The key check took time; read the identity again before the start.
	if err := f.verifyColdMDS(ctx, cold); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := start(ctx); err != nil {
		return err
	}
	if err := f.waitReady(ctx); err != nil {
		return err
	}
	// A ready MDS does not show that an additional pool is still the original.
	if _, err := readColdFSID(ctx, f.core.Volumes(), cold); err != nil {
		return err
	}
	state, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return clusterutil.OperationError(ctx, "read initialized cold filesystem", err)
	}
	if !slices.Equal(state.DataPools, cold.dataPools) {
		return servicehook.Invalid(errors.New("original cold filesystem attachments changed"))
	}
	for name, id := range cold.pools {
		pool, err := state.PoolByName(name)
		if err != nil || pool.ID != id {
			return servicehook.Invalid(errors.New("original cold filesystem pool was replaced"))
		}
	}
	if _, err := readColdFSID(ctx, f.core.Volumes(), cold); err != nil {
		return err
	}
	return ctx.Err()
}

// unstartedColdMDS returns the cold record under the cluster mutex. It refuses
// a filesystem whose first start was tried and names the part that changed
// since the record was made: the registry, the record, the container or the
// roster.
func (f mdsFleet) unstartedColdMDS(ctx context.Context) (*cephFSColdMDS, error) {
	c := f.core.Cluster()
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return nil, err
	}
	defer servicehook.Unlock(c)
	cold := f.mds.coldMDS
	switch {
	case cold == nil:
		return nil, servicehook.Invalid(errors.New("cold filesystem has no record of a confirmed setup"))
	case cold.attempted:
		return nil, servicehook.Invalid(errors.New("the first MDS start of this cold filesystem was already attempted"))
	case !f.nameIntact():
		return nil, servicehook.Invalid(errors.New("cold filesystem registry entry changed, or its name was edited"))
	case cold.identity != f.core.Native():
		return nil, servicehook.Invalid(errors.New("cold filesystem record differs from its native identity"))
	case *f.first != nil:
		return nil, servicehook.Invalid(errors.New("cold filesystem already has an embedded MDS container"))
	case !f.rosterIs():
		return nil, servicehook.Invalid(errors.New("cold filesystem roster already has an MDS"))
	}
	return cold, nil
}

// verifyColdMDS checks that the cluster, the pools and the MDS map still match
// the recorded identity and that no MDS serves the filesystem.
func (f mdsFleet) verifyColdMDS(ctx context.Context, cold *cephFSColdMDS) error {
	if cold == nil || cold.identity == nil || cold.identity != f.core.Native() {
		return servicehook.Invalid(errors.New("cold filesystem identity is unavailable"))
	}
	if _, err := readColdFSID(ctx, f.core.Volumes(), cold); err != nil {
		return err
	}
	state, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return clusterutil.OperationError(ctx, "read original cold filesystem", err)
	}
	if !slices.Equal(state.DataPools, cold.dataPools) {
		return servicehook.Invalid(errors.New("cold filesystem data pool attachments changed"))
	}
	names, ids := map[string]bool{}, map[int64]bool{}
	for _, pool := range state.Pools {
		if pool.Name == "" || pool.ID < 0 || names[pool.Name] || ids[pool.ID] {
			return errors.New("cold native pool listing is incomplete or duplicated")
		}
		names[pool.Name], ids[pool.ID] = true, true
	}
	for name, id := range cold.pools {
		pool, err := state.PoolByName(name)
		if err != nil || pool.ID != id {
			return servicehook.Invalid(errors.New("original cold filesystem pool was replaced"))
		}
	}
	for index, config := range append([]ceph.PoolConfig{f.config.DataPool}, f.config.AdditionalDataPools...) {
		if index >= len(cold.dataPools) || cold.pools[config.Name] != cold.dataPools[index] {
			return servicehook.Invalid(errors.New("cold filesystem data pool mapping differs from configuration"))
		}
	}
	data, err := servicehook.AuthCommand(ctx, f.core.Cluster(), "read cold native MDS map", "fs", "dump", "--format", "json")
	if err != nil {
		return err
	}
	native, err := f.nativePolicy(ctx, cold.identity, data)
	if err != nil {
		return err
	}
	if err := mdsmap.DecodeCold(data, mdsmap.ColdExpectation{Filesystem: f.core.Name(), ReservedName: f.mds.roster.nextID(f.core.Name()),
		Native: native, DataPools: cold.dataPools}); err != nil {
		if mdsmap.IsRefusal(err) {
			return servicehook.Invalid(err)
		}
		return err
	}
	_, err = readColdFSID(ctx, f.core.Volumes(), cold)
	return err
}

// checkColdMDSAuth refuses a key that already has the name of the first MDS.
func (f mdsFleet) checkColdMDSAuth(ctx context.Context) error {
	data, err := servicehook.AuthCommand(ctx, f.core.Cluster(), "check initial MDS identity", "auth", "ls", "--format", "json")
	if err != nil {
		return err
	}
	return checkReservedMDSIdentity(ctx, data, f.mds.roster.nextID(f.core.Name()), "initial MDS identity already exists")
}

// checkReservedMDSIdentity refuses, with refusal as ceph.ErrInvalidRequest,
// an auth listing that already holds the reserved daemon name.
func checkReservedMDSIdentity(ctx context.Context, data []byte, name, refusal string) error {
	present, err := mdsmap.IdentityPresent(data, "mds."+name)
	if err != nil {
		return err
	}
	if present {
		return servicehook.Invalid(errors.New(refusal))
	}
	return ctx.Err()
}

// readColdFSID reads the cluster UUID and, when cold is set, requires the
// recorded one. The UUID stays the same when another control container runs the
// command.
func readColdFSID(ctx context.Context, v fsbase.VolumeCommands, cold *cephFSColdMDS) (string, error) {
	data, err := servicehook.AuthCommand(ctx, v.Cluster(), "read original cold cluster identity", "fsid")
	if err != nil {
		return "", err
	}
	want := ""
	if cold != nil {
		want = cold.fsid
	}
	return checkClusterFSID(ctx, data, want)
}

// errClusterIdentity is the text of every refused cluster UUID.
const errClusterIdentity = "original cluster identity is invalid or changed"

// checkClusterFSID returns the cluster UUID that one fsid reply reports. A
// reply that is not a canonical, non-nil UUID is a plain error. When want is
// not empty, another UUID is ceph.ErrInvalidRequest.
func checkClusterFSID(ctx context.Context, data []byte, want string) (string, error) {
	value := strings.TrimSpace(string(data))
	if !naming.ValidUUID(value, naming.CanonicalUUID) {
		return "", errors.New(errClusterIdentity + ": the reply is not a cluster UUID")
	}
	if want != "" && want != value {
		return "", servicehook.Invalid(errors.New(errClusterIdentity + ": the reply names another cluster"))
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return value, nil
}

// controlCeph is the argument list of a ceph command that runs in a
// selected control container, bounded by a monitor connection timeout.
func controlCeph(args ...string) []string {
	return append([]string{"ceph", "--connect-timeout", "5"}, args...)
}

// controlFSID checks the cluster UUID that the selected control reports
// against want, the cluster UUID an earlier read confirmed; what names the
// read in its error.
func controlFSID(ctx context.Context, control testcontainers.Container, want, what string) error {
	if want == "" {
		return servicehook.Invalid(errors.New(errClusterIdentity + ": no cluster UUID was recorded"))
	}
	data, err := servicehook.Command(ctx, control, controlCeph("fsid")...)
	if err != nil {
		return clusterutil.OperationError(ctx, what, err)
	}
	_, err = checkClusterFSID(ctx, data, want)
	return err
}

// checkColdSelectedControl requires the recorded cluster UUID from the control
// container that will create the key.
func (f mdsFleet) checkColdSelectedControl(ctx context.Context, control testcontainers.Container) error {
	return controlFSID(ctx, control, f.mds.coldMDS.fsid, "read selected initial MDS control identity")
}
