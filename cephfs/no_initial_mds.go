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

// A successful policy-only constructor confirms this authority. The first
// actual auth/start attempt consumes cold permission even if no handle returns.
// This does not turn a partial setup or failed ordinary MDS into a cold fixture.
type cephFSColdMDS struct {
	fsid      string
	identity  *fsbase.NativeIdentity
	pools     map[string]int64
	dataPools []int64
	attempted bool
}

func (f mdsFleet) captureColdMDS(ctx context.Context, originalFSID string) error {
	fsid, err := readColdFSID(ctx, f.core.Volumes(), &cephFSColdMDS{fsid: originalFSID})
	if err != nil {
		return err
	}
	state, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return clusterutil.OperationError(ctx, "read cold filesystem pools", err)
	}
	cap := &cephFSColdMDS{fsid: fsid, identity: f.core.Native(), pools: make(map[string]int64), dataPools: slices.Clone(state.DataPools)}
	if cap.identity == nil || len(state.DataPools) != 1+len(f.config.AdditionalDataPools) {
		return errors.New("cold filesystem setup is incomplete")
	}
	for _, config := range cephFSConfiguredPools(*f.config) {
		pool, err := state.PoolByName(config.Name)
		if err != nil || pool.ID < 0 {
			return errors.New("cold filesystem pool identity is unavailable")
		}
		cap.pools[pool.Name] = pool.ID
	}
	if err := f.verifyColdMDS(ctx, cap); err != nil {
		return err
	}
	if err := f.checkColdMDSAuth(ctx); err != nil {
		return err
	}
	if err := f.verifyColdMDS(ctx, cap); err != nil {
		return err
	}
	if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
		return err
	}
	defer servicehook.Unlock(f.core.Cluster())
	if err := ctx.Err(); err != nil {
		return err
	}
	if !f.core.Registered() || f.core.Native() != cap.identity || *f.first != nil || f.mds.roster.count() != 0 {
		return servicehook.Invalid(errors.New("cold filesystem ownership changed before confirmation"))
	}
	f.mds.coldMDS = cap
	return nil
}

// Repeat identity checks before consuming cold-start authority. The setup
// gate orders local operations but cannot prevent native changes during
// the intervening reads.
// Called with the original setup gate held. Only this additive branch accepts
// nil embedded Container; successful first startup then uses ordinary scaling.
func (f mdsFleet) scaleColdMDS(parent context.Context, active, standby int, start func(context.Context) error) error {
	if active != 1 || standby != 0 {
		return servicehook.Invalid(errors.New("first cold MDS scale requires one active and zero standby"))
	}
	c := f.core.Cluster()
	ctx, cancel := context.WithTimeout(parent, servicehook.StartupTimeout(c))
	defer cancel()
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	cap := f.mds.coldMDS
	valid := f.core.Registered() && *f.descriptor.name == f.core.Name() && *f.first == nil && f.mds.roster.count() == 0 && cap != nil && !cap.attempted && cap.identity == f.core.Native()
	servicehook.Unlock(c)
	if !valid {
		return servicehook.Invalid(errors.New("cold filesystem is unavailable, incomplete or already attempted"))
	}
	if err := f.verifyColdMDS(ctx, cap); err != nil {
		return err
	}
	if err := f.checkColdMDSAuth(ctx); err != nil {
		return err
	}
	// Reattest policy after auth admission before the starter consumes permission.
	if err := f.verifyColdMDS(ctx, cap); err != nil {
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
	// Final readiness cannot authorize replacement of an original additional pool.
	if _, err := readColdFSID(ctx, f.core.Volumes(), cap); err != nil {
		return err
	}
	state, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return clusterutil.OperationError(ctx, "read initialized cold filesystem", err)
	}
	if !slices.Equal(state.DataPools, cap.dataPools) {
		return servicehook.Invalid(errors.New("original cold filesystem attachments changed"))
	}
	for name, id := range cap.pools {
		pool, err := state.PoolByName(name)
		if err != nil || pool.ID != id {
			return servicehook.Invalid(errors.New("original cold filesystem pool was replaced"))
		}
	}
	if _, err := readColdFSID(ctx, f.core.Volumes(), cap); err != nil {
		return err
	}
	return ctx.Err()
}

func (f mdsFleet) verifyColdMDS(ctx context.Context, cap *cephFSColdMDS) error {
	if cap == nil || cap.identity == nil || cap.identity != f.core.Native() {
		return servicehook.Invalid(errors.New("cold filesystem identity is unavailable"))
	}
	if _, err := readColdFSID(ctx, f.core.Volumes(), cap); err != nil {
		return err
	}
	state, err := f.core.ReadNativePools(ctx)
	if err != nil {
		return clusterutil.OperationError(ctx, "read original cold filesystem", err)
	}
	if !slices.Equal(state.DataPools, cap.dataPools) {
		return servicehook.Invalid(errors.New("cold filesystem data pool attachments changed"))
	}
	names, ids := map[string]bool{}, map[int64]bool{}
	for _, pool := range state.Pools {
		if pool.Name == "" || pool.ID < 0 || names[pool.Name] || ids[pool.ID] {
			return errors.New("cold native pool listing is incomplete or duplicated")
		}
		names[pool.Name], ids[pool.ID] = true, true
	}
	for name, id := range cap.pools {
		pool, err := state.PoolByName(name)
		if err != nil || pool.ID != id {
			return servicehook.Invalid(errors.New("original cold filesystem pool was replaced"))
		}
	}
	for index, config := range append([]ceph.PoolConfig{f.config.DataPool}, f.config.AdditionalDataPools...) {
		if index >= len(cap.dataPools) || cap.pools[config.Name] != cap.dataPools[index] {
			return servicehook.Invalid(errors.New("cold filesystem data pool mapping differs from configuration"))
		}
	}
	data, err := servicehook.AuthCommand(ctx, f.core.Cluster(), "read cold native MDS map", "fs", "dump", "--format", "json")
	if err != nil {
		return err
	}
	native, err := f.nativePolicy(ctx, cap.identity, data)
	if err != nil {
		return err
	}
	if err := mdsmap.DecodeCold(data, mdsmap.ColdExpectation{Filesystem: f.core.Name(), ReservedName: f.mds.roster.nextID(f.core.Name()),
		Native: native, DataPools: cap.dataPools}); err != nil {
		if mdsmap.IsRefusal(err) {
			return servicehook.Invalid(err)
		}
		return err
	}
	_, err = readColdFSID(ctx, f.core.Volumes(), cap)
	return err
}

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

// MON's canonical cluster UUID may stay stable when the owned control CLI changes.
// Pin the native identity rather than a particular exported compatibility handle.
func readColdFSID(ctx context.Context, v fsbase.VolumeCommands, cap *cephFSColdMDS) (string, error) {
	data, err := servicehook.AuthCommand(ctx, v.Cluster(), "read original cold cluster identity", "fsid")
	if err != nil {
		return "", err
	}
	want := ""
	if cap != nil {
		want = cap.fsid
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

func (f mdsFleet) checkColdSelectedControl(ctx context.Context, control testcontainers.Container) error {
	return controlFSID(ctx, control, f.mds.coldMDS.fsid, "read selected initial MDS control identity")
}
