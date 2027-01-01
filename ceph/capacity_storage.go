package ceph

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const capacityPath = "/tc/osd-memory"

// Container.mu protects these stores, including the filler reservations. Old
// records remain owned until termination even after OSD Remove or Release.
// Reusing a daemon name does not release its old store or keeper.
type capacityStores struct {
	current map[string]*capacityStore
	all     []*capacityStore
}

type capacityStore struct {
	storage *osdMemoryStorage
	filler  *FilesystemExhaustion
}

func (s *capacityStores) volume(target string) string {
	if record := s.current[target]; record != nil {
		return record.storage.name
	}
	return ""
}

func (s *capacityStores) mount(target, path string) []testcontainers.ContainerCustomizer {
	if name := s.volume(target); name != "" {
		return []testcontainers.ContainerCustomizer{osdLaunchVolume(name, path, true)}
	}
	return nil
}

// prepare allocates one independent filesystem before its daemon container.
// Publication precedes every external action, including unknown create replies.
func (s *capacityStores) prepare(ctx context.Context, target string, maxBytes int64, image string, timeout time.Duration, owner testcontainers.ContainerCustomizer) error {
	if maxBytes == 0 {
		return nil
	}
	record := &capacityStore{storage: newOSDMemoryStorage(maxBytes)}
	if s.current == nil {
		s.current = make(map[string]*capacityStore)
	}
	s.current[target] = record
	s.all = append(s.all, record)
	st := record.storage
	if err := st.createVolume(ctx); err != nil {
		return err
	}
	program, err := scripts.ReadFile("internal/scripts/capacity.py")
	if err != nil {
		return err
	}
	helper, err := testcontainers.Run(ctx, image, st.boundedKeeperOptions(program, timeout, owner)...)
	st.keeper = helper
	if err != nil {
		return fmt.Errorf("prepare bounded %s store: %w", target, err)
	}
	state, err := helper.State(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	if state == nil || !state.Running || state.StartedAt == "" {
		return errors.New("bounded store keeper has no running identity")
	}
	st.keeperStarted, st.ready = state.StartedAt, true
	return st.checkKeeper(ctx)
}

// boundedKeeperOptions is the container recipe of the keeper of a bounded
// store: an idle container that holds the store's tmpfs and runs program.
func (s *osdMemoryStorage) boundedKeeperOptions(program []byte, timeout time.Duration, owner testcontainers.ContainerCustomizer) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		WithIdleEntrypoint(), owner,
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.NetworkMode = "none" }),
		testcontainers.WithLabels(map[string]string{osdMemoryOwnerLabel: s.owner}), s.mount(capacityPath),
		testcontainers.WithFiles(textFile("/tc/capacity.py", program, 0o600)),
		clusterutil.WaitReady(timeout, wait.ForExec([]string{"python3", "/tc/capacity.py", "probe", capacityPath, "probe", "0", "1", fmt.Sprint(s.size)})),
	}
}

// prepareOSDCapacity runs before the OSD launch. The caller holds Container.mu.
func (c *Container) prepareOSDCapacity(ctx context.Context, id int) error {
	return c.boundedStores.prepare(ctx, fmt.Sprintf("osd.%d", id), c.settings.osdCapacity,
		c.settings.essentialImage, c.settings.startupTimeout, c.startup.ownedLabel())
}

// prepareMonitorCapacity runs before MON creation. The caller holds Container.mu.
func (c *Container) prepareMonitorCapacity(ctx context.Context, name string) error {
	return c.boundedStores.prepare(ctx, "mon."+name, c.settings.monitorCapacity,
		c.settings.essentialImage, c.settings.startupTimeout, c.startup.ownedLabel())
}

// Only called after every owned container has been removed by the label scan.
// The keeper may then be absent; ownedStorageRelease admits that and never
// force-removes a busy volume. A failed record remains for another Terminate.
func (s *capacityStores) release(ctx context.Context) error {
	var errs []error
	var retained []*capacityStore
	for _, record := range s.all {
		if err := record.storage.release(ctx); err != nil {
			errs = append(errs, err)
			retained = append(retained, record)
		}
	}
	s.all = retained
	if len(retained) == 0 {
		s.current = nil
	}
	return errors.Join(errs...)
}

func (s *capacityStores) store(target string) *capacityStore { return s.current[target] }
