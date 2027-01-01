package ceph

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/volume"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const osdVolumeOwnerLabel = "org.testcontainers.ceph.osd-volume-owner"
const osdVolumeHelperPath = "/tc/osd-volume"

// An ordinary local volume belongs to the cluster, not any individual OSD.
// Unlike tmpfs, its contents do not depend on keeping a helper running. The
// helper provides isolated directory operations, without cluster credentials.
type osdVolumeStorage struct {
	workspaces             map[string]*workspaceGeneration
	name, owner, createdAt string
	helper                 testcontainers.Container
	helperStarted          string
	ready, removed         bool
	discard                osdStoreDiscard
	newClient              func(context.Context) (dockerVolumeClient, error)
}

func newOSDVolumeStorage() *osdVolumeStorage {
	owner := uuid.NewString()
	return &osdVolumeStorage{name: "tc-ceph-osd-volume-" + owner, owner: owner}
}

func (s *osdVolumeStorage) client(ctx context.Context) (dockerVolumeClient, error) {
	if s.newClient != nil {
		return s.newClient(ctx)
	}
	return testcontainers.NewDockerClientWithOpts(ctx)
}

func (s *osdVolumeStorage) validate(v volume.Volume) error {
	if v.Name != s.name || v.Driver != "local" || v.Labels[osdVolumeOwnerLabel] != s.owner || len(v.Options) != 0 || v.CreatedAt == "" {
		return errors.New("OSD volume identity, ownership or ordinary local driver differs")
	}
	if s.createdAt != "" && v.CreatedAt != s.createdAt {
		return errors.New("OSD volume creation identity changed")
	}
	return nil
}

func (s *osdVolumeStorage) create(ctx context.Context) (err error) {
	docker, err := s.client(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { err = errors.Join(err, classifyDocker(ctx, docker.Close())) }()
	labels := testcontainers.GenericLabels()
	labels[osdVolumeOwnerLabel] = s.owner
	result, err := docker.VolumeCreate(ctx, mobycl.VolumeCreateOptions{Name: s.name, Driver: "local", Labels: labels})
	if err != nil {
		return fmt.Errorf("create OSD volume: %w", classifyDispatched(ctx, err))
	}
	if err := s.validate(result.Volume); err != nil {
		return err
	}
	s.createdAt = result.Volume.CreatedAt
	return nil
}

func (s *osdVolumeStorage) inspect(ctx context.Context) (err error) {
	docker, err := s.client(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { err = errors.Join(err, classifyDocker(ctx, docker.Close())) }()
	result, err := docker.VolumeInspect(ctx, s.name, mobycl.VolumeInspectOptions{})
	if err != nil {
		return fmt.Errorf("inspect OSD volume: %w", classifyDocker(ctx, err))
	}
	return s.validate(result.Volume)
}

// ensureOSDVolume publishes the cluster's OSD volume storage on first use.
// The caller holds Container.mu.
func (f osdFleet) ensureOSDVolume(ctx context.Context) error {
	if !f.settings.osdVolumeStorage {
		return nil
	}
	if s := f.stores.volumeStorage(); s != nil {
		return s.check(ctx)
	}
	// Publish before creation, including a lost create response. Neither a
	// later Add nor cleanup may allocate a replacement to resolve uncertainty.
	s := f.stores.beginVolume()
	if err := s.create(ctx); err != nil {
		return err
	}
	helper, err := f.stores.runVolumeHelper(ctx, f.settings.essentialImage, WithIdleEntrypoint(),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.NetworkMode = "none" }),
		testcontainers.WithLabels(map[string]string{osdVolumeOwnerLabel: s.owner}), f.startup.ownedLabel(),
		osdLaunchVolume(s.name, osdVolumeHelperPath, true))
	if helper != nil {
		s.helper = helper
	}
	if err != nil {
		return fmt.Errorf("start OSD volume helper: %w", err)
	}
	if helper == nil {
		return errors.New("OSD volume helper was not returned")
	}
	state, err := helper.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect new OSD volume helper: %w", classifyDocker(ctx, err))
	}
	if state == nil || !state.Running || state.StartedAt == "" {
		return errors.New("OSD volume helper has no running process identity")
	}
	s.helperStarted, s.ready = state.StartedAt, true
	return s.check(ctx)
}

func (s *osdVolumeStorage) check(ctx context.Context) error {
	if !s.ready || s.removed || s.helper == nil {
		return errors.New("OSD volume setup is incomplete; terminate this cluster")
	}
	if err := s.inspect(ctx); err != nil {
		return err
	}
	state, err := s.helper.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect OSD volume helper: %w", classifyDocker(ctx, err))
	}
	if state == nil || !state.Running || state.StartedAt != s.helperStarted {
		return invalid(errors.New("OSD volume helper stopped or changed; new storage operations are refused"))
	}
	return ctx.Err()
}

var osdVolumeDirectories = osdStoreDirectories{root: osdVolumeHelperPath, backend: "volume"}

func (s *osdVolumeStorage) requireFreshOSD(ctx context.Context, id int) error {
	return osdVolumeDirectories.requireFresh(ctx, &s.discard, s.check, s.helperContainer, id)
}

// Called only after this registration is purged and its container removed.
func (s *osdVolumeStorage) discardOSD(ctx context.Context, id int) error {
	return osdVolumeDirectories.discard(ctx, &s.discard, s.check, s.helperContainer, id)
}

func (s *osdVolumeStorage) helperContainer() testcontainers.Container { return s.helper }

// All tracked OSDs must have been removed. Busy/uncertain removal stays owned
// for retry; never force removal or delete a changed/foreign volume.
func (s *osdVolumeStorage) release(ctx context.Context) error {
	return ownedStorageRelease{
		helperName: "OSD volume helper", volumeName: "OSD volume",
		helper: &s.helper, removed: &s.removed, name: s.name,
		client: s.client, validate: s.validate,
	}.run(ctx)
}
