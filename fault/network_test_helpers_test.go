package fault

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
)

// Only the Docker netem backend is fake; the cluster registry, admission,
// topology lock and Terminate are the production implementations.
type profileTestCluster struct {
	*ceph.Container
	backend netemBackend
}

func newProfileTestCluster(backend netemBackend, osd testcontainers.Container, host bool) *profileTestCluster {
	c := testhelper.TestCluster(nil, testhelper.TestConfig{NetworkName: "tc-public", HostNetwork: host, StartupTimeout: time.Second})
	testhelper.TestReplaceOSDs(c, map[int]*ceph.OSDContainer{0: {Container: osd}})
	testhelper.TestSetNetworkRemoved(c, true) // synthetic bridge; no Docker removal
	return &profileTestCluster{Container: c, backend: backend}
}

func (c *profileTestCluster) ApplyNetworkProfile(ctx context.Context, target testcontainers.Container, profile NetworkProfile) (*NetworkProfileLease, error) {
	return applyNetworkProfile(ctx, c.Container, target, profile, c.backend)
}

func (c *profileTestCluster) faultsOf(kind faulthook.Kind) (result map[string]any) {
	faulthook.WithTopologyNoContext(c.Container, func() { result = testhelper.TestFaults(c.Container, kind) })
	return result
}

func nativeTerminated() error { native, _ := faulthook.Terminated(); return native }

// categories are the error categories of package ceph.
var categories = []error{ceph.ErrInvalidRequest, ceph.ErrUnsupported, ceph.ErrImageCapability, ceph.ErrEnvironmentUnavailable, ceph.ErrNativeFailure, ceph.ErrNotImplemented}

func classifiedError(err error) bool {
	for _, kind := range categories {
		if errors.Is(err, kind) {
			return true
		}
	}
	return false
}

func trackInterruption(c *ceph.Container, key string, link *NetworkInterruption) {
	faulthook.WithTopologyNoContext(c, func() {
		token, _, err := faulthook.Reserve(context.Background(), c, faulthook.NetworkInterruption, key)
		if err != nil {
			panic(err)
		}
		_, err = faulthook.Settle(c, token, faulthook.Held{Network: link.NetworkName, Handle: link, Undo: link.Restore, Complete: link.isComplete})
		if err != nil {
			panic(err)
		}
	})
}
