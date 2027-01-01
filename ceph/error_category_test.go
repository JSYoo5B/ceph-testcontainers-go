package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/volume"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

var errEngine = errors.New("the engine does not answer")

// failingEndpointDocker fails the inspection of a MON container.
type failingEndpointDocker struct{ networkLinkClient }

func (failingEndpointDocker) ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error) {
	return mobycl.ContainerInspectResult{}, errEngine
}
func (failingEndpointDocker) Close() error { return errEngine }

// failingRemovalDocker lists one container and fails to remove it.
type failingRemovalDocker struct{ ownedContainerClient }

func (failingRemovalDocker) ContainerList(context.Context, mobycl.ContainerListOptions) (mobycl.ContainerListResult, error) {
	return mobycl.ContainerListResult{Items: []container.Summary{{ID: "left"}}}, nil
}

func (failingRemovalDocker) ContainerRemove(context.Context, string, mobycl.ContainerRemoveOptions) (mobycl.ContainerRemoveResult, error) {
	return mobycl.ContainerRemoveResult{}, errEngine
}
func (failingRemovalDocker) Close() error { return nil }

// failingExecDocker fails the create or the start of an exec.
type failingExecDocker struct {
	keyRotationExecClient
	create, start error
}

func (d failingExecDocker) ExecCreate(context.Context, string, mobycl.ExecCreateOptions) (mobycl.ExecCreateResult, error) {
	return mobycl.ExecCreateResult{ID: "exec"}, d.create
}

func (d failingExecDocker) ExecStart(context.Context, string, mobycl.ExecStartOptions) (mobycl.ExecStartResult, error) {
	return mobycl.ExecStartResult{}, d.start
}
func (failingExecDocker) Close() error { return nil }

// failingReadContainer fails its exec, its exec output or its file reads.
type failingReadContainer struct {
	testcontainers.Container
	code   int
	err    error
	output io.Reader
}

func (c *failingReadContainer) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	return c.code, c.output, c.err
}

func (c *failingReadContainer) CopyFileFromContainer(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(c.output), nil
}

func TestDockerFailuresMatchTheEnvironmentCategory(t *testing.T) {
	noVolumes := func(context.Context) (dockerVolumeClient, error) { return nil, errEngine }
	volumes := func(docker *osdMemoryDockerFake) func(context.Context) (dockerVolumeClient, error) {
		return func(context.Context) (dockerVolumeClient, error) { return docker, nil }
	}
	endpoint := func(dial func(context.Context) (networkLinkClient, error)) func(context.Context) error {
		return func(ctx context.Context) error {
			previous := newMonitorAddressDocker
			newMonitorAddressDocker = dial
			defer func() { newMonitorAddressDocker = previous }()
			_, err := monitorEndpoint(ctx, "mon", "public", nil)
			return err
		}
	}
	exec := func(dial func(context.Context) (keyRotationExecClient, error)) func(context.Context) error {
		return func(ctx context.Context) error {
			_, _, err := daemonExecutor{docker: dial}.run(ctx, &startupContainer{id: "osd"}, "mv")
			return err
		}
	}
	labeled := func(dial func(context.Context) (ownedContainerClient, error)) func(context.Context) error {
		return func(ctx context.Context) error {
			return (&startupIdentity{owner: "owner", ownedContainerDocker: dial}).removeLabeledContainers(ctx, nil)
		}
	}
	runVolumeOf := func(failures osdMemoryDockerFake) func(context.Context) error {
		return func(ctx context.Context) error {
			v, docker := newRunVolume(), failures
			docker.stored = volume.Volume{Name: v.name, Driver: "local", Labels: map[string]string{runVolumeOwnerLabel: v.owner}}
			v.newClient = volumes(&docker)
			return v.remove(ctx)
		}
	}
	for name, call := range map[string]func(context.Context) error{
		"key type exec": func(ctx context.Context) error {
			_, err := detectKeyTypeOption(ctx, &failingReadContainer{err: errEngine})
			return err
		},
		"key type output": func(ctx context.Context) error {
			_, err := detectKeyTypeOption(ctx, &failingReadContainer{output: iotest.ErrReader(errEngine)})
			return err
		},
		"file read": func(ctx context.Context) error {
			_, err := readFile(ctx, &failingReadContainer{output: iotest.ErrReader(errEngine)}, "/etc/ceph/ceph.conf")
			return err
		},
		"MON address client":        endpoint(func(context.Context) (networkLinkClient, error) { return nil, errEngine }),
		"MON address inspect":       endpoint(func(context.Context) (networkLinkClient, error) { return failingEndpointDocker{}, nil }),
		"OSD memory client":         (&osdMemoryStorage{newClient: noVolumes}).createVolume,
		"OSD memory create":         (&osdMemoryStorage{newClient: volumes(&osdMemoryDockerFake{createErr: errEngine})}).createVolume,
		"OSD volume client":         (&osdVolumeStorage{newClient: noVolumes}).create,
		"OSD volume inspect client": (&osdVolumeStorage{newClient: noVolumes}).inspect,
		"OSD volume create":         (&osdVolumeStorage{newClient: volumes(&osdMemoryDockerFake{createErr: errEngine})}).create,
		"run volume client":         (&runVolume{newClient: noVolumes}).remove,
		"run volume inspect":        runVolumeOf(osdMemoryDockerFake{inspectErr: errEngine}),
		"run volume remove":         runVolumeOf(osdMemoryDockerFake{removeErr: errEngine}),
		"run volume close":          runVolumeOf(osdMemoryDockerFake{closeErr: errEngine}),
		"labeled containers client": labeled(func(context.Context) (ownedContainerClient, error) { return nil, errEngine }),
		"labeled container remove":  labeled(func(context.Context) (ownedContainerClient, error) { return failingRemovalDocker{}, nil }),
		"daemon exec client":        exec(func(context.Context) (keyRotationExecClient, error) { return nil, errEngine }),
		"daemon exec create":        exec(func(context.Context) (keyRotationExecClient, error) { return failingExecDocker{create: errEngine}, nil }),
		"daemon exec start":         exec(func(context.Context) (keyRotationExecClient, error) { return failingExecDocker{start: errEngine}, nil }),
		"daemon exec confirmation": func(ctx context.Context) error {
			executor := daemonExecutor{docker: func(context.Context) (keyRotationExecClient, error) { return nil, errEngine }}
			return authLedger{authLedgerState: &authLedgerState{daemonExecs: executor}}.stopRotationRun(ctx, rotationRun{execID: "exec"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := call(t.Context()); !errors.Is(err, ErrEnvironmentUnavailable) || !errors.Is(err, errEngine) {
				t.Errorf("the failure is not the environment's: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := call(ctx); !errors.Is(err, context.Canceled) || classified(err) {
				t.Errorf("a canceled call is classified: %v", err)
			}
		})
	}
}

func TestDockerRefusalsKeepTheirOriginalError(t *testing.T) {
	gone, busy := errdefs.ErrNotFound.WithMessage("no such volume"), errdefs.ErrConflict.WithMessage("volume is in use")
	v := newRunVolume()
	docker := &osdMemoryDockerFake{stored: volume.Volume{Name: v.name, Driver: "local", Labels: map[string]string{runVolumeOwnerLabel: v.owner}}, removeErr: busy}
	v.newClient = func(context.Context) (dockerVolumeClient, error) { return docker, nil }
	if err := v.remove(t.Context()); !errdefs.IsConflict(err) || classified(err) || v.removed {
		t.Fatalf("a busy volume: %v", err)
	}
	docker.removeErr, docker.inspectErr = nil, gone
	if err := v.remove(t.Context()); err != nil || !v.removed {
		t.Fatalf("a missing volume: %v", err)
	}
}

func TestKeyTypeCheckNamesAMissingTool(t *testing.T) {
	for _, code := range []int{126, 127} {
		_, err := detectKeyTypeOption(t.Context(), &failingReadContainer{code: code, output: strings.NewReader("OCI runtime exec failed")})
		var operation *OperationError
		if !errors.As(err, &operation) || operation.Kind != ErrImageCapability || operation.Capability != "ceph-authtool" {
			t.Errorf("exit %d: %v", code, err)
		}
	}
}

func TestMissingControlContainerIsARefusal(t *testing.T) {
	c := &Container{settings: options{startupTimeout: time.Second}, runDir: runDirState{volume: newRunVolume()}}
	conn := c.conn()
	for name, call := range map[string]func(context.Context) error{
		"pool policy":  func(context.Context) error { return c.poolPolicyReady() },
		"admin socket": func(ctx context.Context) error { return c.clearAdminSocket(ctx, "mon.b") },
		"stale OSD socket": func(ctx context.Context) error {
			return c.osdFleet().clearStaleOSDSocket(ctx, &DetachedOSD{id: 3})
		},
		"observation": func(ctx context.Context) error { _, err := c.observationSession(ctx, "pool PGs"); return err },
		"command":     func(ctx context.Context) error { _, err := conn.ceph(ctx, "status"); return err },
		"rotation":    func(ctx context.Context) error { _, err := conn.rotationCommand(ctx, "ceph", "auth"); return err },
		"rotation in": func(ctx context.Context) error { _, err := rotationCommandIn(ctx, nil, "ceph", "auth"); return err },
		"supervised":  func(ctx context.Context) error { _, err := conn.supervisedLookup()(ctx); return err },
		"quorum":      func(ctx context.Context) error { _, err := monitorQuorumCommand(ctx, nil, time.Second); return err },
		"MON status": func(ctx context.Context) error {
			_, err := c.monitorTopology().localMonitorStatus(ctx, "b", "fsid")
			return err
		},
	} {
		if err := call(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "ceph control container is unavailable") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestForeignOSDStoreIsARefusal(t *testing.T) {
	id := osdStoreIdentity{whoami: "3", osdUUID: osdLifecycleUUID, clusterFSID: retainedClusterFSID, keyring: "[osd.3]\n\tkey = " + retainedKey + "\n", block: "1:1"}
	if err := id.matches(3, osdLifecycleUUID, retainedClusterFSID); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*osdStoreIdentity){
		"OSD ID": func(s *osdStoreIdentity) { s.whoami = "4" },
		"UUID":   func(s *osdStoreIdentity) { s.osdUUID = retainedClusterFSID },
		"FSID":   func(s *osdStoreIdentity) { s.clusterFSID = osdLifecycleUUID },
	} {
		foreign := id
		change(&foreign)
		if err := foreign.matches(3, osdLifecycleUUID, retainedClusterFSID); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	id.block = ""
	if err := id.matches(3, osdLifecycleUUID, retainedClusterFSID); err == nil || classified(err) {
		t.Errorf("an incomplete store is a refusal: %v", err)
	}
	f := newRetainedFixture(t)
	d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f.cluster.fleet.stores.volume = nil
	if _, err := d.Reopen(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "volume storage is unavailable") {
		t.Errorf("a missing volume storage: %v", err)
	}
}

// Input is refused before the topology lock, which another operation holds.
func TestPoolChangesCheckTheirInputBeforeTheLock(t *testing.T) {
	ctr := relocationFixture()
	cluster := poolFixtureCluster(ctr, 3)
	pool := poolHandle(t, t.Context(), cluster, "fixture")
	calls := len(ctr.Calls)
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bad := PoolPlacement{FailureDomain: "planet"}
	for name, call := range map[string]func() error{
		"SetPlacement":        func() error { return pool.SetPlacement(ctx, bad) },
		"OverridePlacement":   func() error { _, err := pool.OverridePlacement(ctx, bad); return err },
		"SetReplication":      func() error { return pool.SetReplication(ctx, 0, 0) },
		"OverrideReplication": func() error { _, err := pool.OverrideReplication(ctx, 0, 0); return err },
		"SetPGCount":          func() error { return pool.SetPGCount(ctx, 0) },
		"OverridePGCount":     func() error { _, err := pool.OverridePGCount(ctx, 0); return err },
	} {
		if err := call(); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(ctr.Calls) != calls {
		t.Errorf("an invalid request ran %v", ctr.Calls[calls:])
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, err := pool.OverridePGCount(canceled, 0); !errors.Is(err, context.Canceled) {
		t.Errorf("the context is checked after the input: %v", fmt.Sprint(err))
	}
}
