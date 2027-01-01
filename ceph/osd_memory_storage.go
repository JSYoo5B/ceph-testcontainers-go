package ceph

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/volume"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const osdMemoryOwnerLabel = "org.testcontainers.ceph.osd-memory-owner"
const osdMemoryKeeperPath = "/tc/osd-memory"

// dockerVolumeClient is the part of the Docker client that the owned OSD
// store volumes and the shared run volume use.
type dockerVolumeClient interface {
	VolumeCreate(context.Context, mobycl.VolumeCreateOptions) (mobycl.VolumeCreateResult, error)
	VolumeInspect(context.Context, string, mobycl.VolumeInspectOptions) (mobycl.VolumeInspectResult, error)
	VolumeRemove(context.Context, string, mobycl.VolumeRemoveOptions) (mobycl.VolumeRemoveResult, error)
	Close() error
}

// A single mounted volume bounds all OSD stores in this cluster. The keeper
// stays running when OSDs stop; the local driver otherwise unmounts tmpfs and
// discards its contents when the last running user stops.
type osdMemoryStorage struct {
	name          string
	owner         string
	size          int64
	keeper        testcontainers.Container
	keeperStarted string
	ready         bool
	volumeRemoved bool
	discard       osdStoreDiscard
	newClient     func(context.Context) (dockerVolumeClient, error)
	// runKeeper replaces runContainer for the keeper in tests.
	//
	//testdouble:nil-default-hook
	runKeeper func(context.Context, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)
}

func newOSDMemoryStorage(size int64) *osdMemoryStorage {
	owner := uuid.NewString()
	return &osdMemoryStorage{name: "tc-ceph-osd-memory-" + owner, owner: owner, size: size}
}

func (s *osdMemoryStorage) client(ctx context.Context) (dockerVolumeClient, error) {
	if s.newClient != nil {
		return s.newClient(ctx)
	}
	return testcontainers.NewDockerClientWithOpts(ctx)
}

func (s *osdMemoryStorage) driverOptions() map[string]string {
	return map[string]string{"type": "tmpfs", "device": "tmpfs", "o": fmt.Sprintf("size=%d,mode=0700", s.size)}
}

func (s *osdMemoryStorage) validateVolume(v volume.Volume) error {
	if v.Name != s.name || v.Driver != "local" || v.Labels[osdMemoryOwnerLabel] != s.owner {
		return errors.New("OSD memory volume identity or ownership differs")
	}
	for name, value := range s.driverOptions() {
		if v.Options[name] != value {
			return fmt.Errorf("OSD memory volume option %s differs", name)
		}
	}
	return nil
}

func (s *osdMemoryStorage) createVolume(ctx context.Context) (err error) {
	docker, err := s.client(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { err = errors.Join(err, classifyDocker(ctx, docker.Close())) }()
	labels := testcontainers.GenericLabels()
	labels[osdMemoryOwnerLabel] = s.owner
	created, err := docker.VolumeCreate(ctx, mobycl.VolumeCreateOptions{
		Name: s.name, Driver: "local", DriverOpts: s.driverOptions(), Labels: labels,
	})
	if err != nil {
		return fmt.Errorf("create OSD memory volume: %w", classifyDispatched(ctx, err))
	}
	return s.validateVolume(created.Volume)
}

func (s *osdMemoryStorage) mount(target string) testcontainers.CustomizeRequestOption {
	return osdLaunchVolume(s.name, target, true)
}

// keeperOptions is the container recipe of the keeper: an idle container that
// holds the cluster's OSD tmpfs while OSD containers come and go.
func (s *osdMemoryStorage) keeperOptions(timeout time.Duration, owner testcontainers.ContainerCustomizer) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		WithIdleEntrypoint(),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) { host.NetworkMode = "none" }),
		testcontainers.WithLabels(map[string]string{osdMemoryOwnerLabel: s.owner}),
		owner,
		s.mount(osdMemoryKeeperPath),
		clusterutil.WaitReady(timeout, wait.ForExec([]string{"sh", "-c",
			`awk '$5 == "/tc/osd-memory" && / - tmpfs / {found=1} END {exit !found}' /proc/self/mountinfo`,
		})),
	}
}

// ensureOSDMemory publishes the cluster's OSD memory storage on first use.
// The caller holds Container.mu.
func (f osdFleet) ensureOSDMemory(ctx context.Context) error {
	if f.settings.osdMemorySize == 0 {
		return nil
	}
	if s := f.stores.memoryStorage(); s != nil {
		return s.checkKeeper(ctx)
	}
	// Publish before allocation: an interrupted create may have committed and
	// the generated volume name remains owned for explicit cleanup.
	s := f.stores.beginMemory(f.settings.osdMemorySize)
	if err := s.createVolume(ctx); err != nil {
		return err
	}
	return s.startKeeper(ctx, "OSD memory keeper", f.settings.essentialImage, s.keeperOptions(f.settings.startupTimeout, f.startup.ownedLabel())...)
}

// startKeeper starts the container that holds the storage's tmpfs and records
// its process. A keeper that did not start or stopped again is the target
// name of a *StartupFailure; one that exists stays recorded for release.
func (s *osdMemoryStorage) startKeeper(ctx context.Context, name, image string, opts ...testcontainers.ContainerCustomizer) error {
	run := s.runKeeper
	if run == nil {
		run = runContainer
	}
	keeper, err := run(ctx, image, opts...)
	if keeper != nil {
		s.keeper = keeper
	}
	if err != nil {
		return withStartupContext(ctx, "", fmt.Errorf("start %s: %w", name, err), startupTarget{name, keeper})
	}
	if err := s.confirmKeeper(ctx, name); err != nil {
		return withStartupContext(ctx, "readiness", err, startupTarget{name, keeper})
	}
	return nil
}

// confirmKeeper records the process of the started keeper and publishes the
// storage as ready once a second look finds the same process.
func (s *osdMemoryStorage) confirmKeeper(ctx context.Context, name string) error {
	state, err := s.keeper.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect new %s: %w", name, classifyDocker(ctx, err))
	}
	if state == nil || !state.Running || state.StartedAt == "" {
		return fmt.Errorf("new %s has no running process identity", name)
	}
	s.keeperStarted, s.ready = state.StartedAt, true
	if err := s.checkKeeper(ctx); err != nil {
		s.ready = false
		return err
	}
	return nil
}

func (s *osdMemoryStorage) checkKeeper(ctx context.Context) error {
	if !s.ready || s.keeper == nil || s.volumeRemoved {
		return errors.New("OSD memory storage is incomplete; terminate this cluster")
	}
	state, err := s.keeper.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect OSD memory keeper: %w", classifyDocker(ctx, err))
	}
	if state == nil || !state.Running {
		return invalid(errors.New("OSD memory keeper is not running; stored data may be lost"))
	}
	if state.StartedAt != s.keeperStarted {
		return invalid(errors.New("OSD memory keeper restarted; stored data may be lost"))
	}
	return ctx.Err()
}

var osdMemoryDirectories = osdStoreDirectories{root: osdMemoryKeeperPath, backend: "memory"}

func (s *osdMemoryStorage) requireFreshOSD(ctx context.Context, id int) error {
	return osdMemoryDirectories.requireFresh(ctx, &s.discard, s.checkKeeper, s.keeperContainer, id)
}

func (s *osdMemoryStorage) discardOSD(ctx context.Context, id int) error {
	return osdMemoryDirectories.discard(ctx, &s.discard, s.checkKeeper, s.keeperContainer, id)
}

func (s *osdMemoryStorage) keeperContainer() testcontainers.Container { return s.keeper }

// Called only after all owned OSD containers have been removed. Failed keeper
// or volume removal remains retryable; never force-delete a referenced volume.
func (s *osdMemoryStorage) release(ctx context.Context) error {
	return ownedStorageRelease{
		helperName: "OSD memory keeper", volumeName: "OSD memory volume",
		helper: &s.keeper, removed: &s.volumeRemoved, name: s.name,
		client: s.client, validate: s.validateVolume,
	}.run(ctx)
}
