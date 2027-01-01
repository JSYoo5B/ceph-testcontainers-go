package monstore

import (
	"context"
	"errors"
	"fmt"

	mobycl "github.com/moby/moby/client"
)

// OfflineVolume validates an exclusively offline, retained store and returns its
// engine-local volume name. The caller holds the cluster topology lock and must
// keep the store offline until every temporary attachment is confirmed gone.
func (s *Volume) OfflineVolume(ctx context.Context) (name string, err error) {
	if s.Phase != Bound || s.Attachment != nil || s.Endpoint == nil {
		return "", fmt.Errorf("MON %s store is not exclusively offline and bound", s.mon)
	}
	if err := s.inspect(ctx); err != nil {
		return "", err
	}
	docker, err := s.client(ctx)
	if err != nil {
		return "", s.readError(ctx, err)
	}
	defer func() {
		if closeErr := docker.Close(); closeErr != nil {
			name, err = "", errors.Join(err, s.readError(ctx, closeErr))
		}
	}()
	users, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: make(mobycl.Filters).Add("volume", s.name)})
	if err != nil {
		return "", fmt.Errorf("list offline MON %s volume users: %w", s.mon, s.readError(ctx, err))
	}
	if len(users.Items) != 0 {
		return "", fmt.Errorf("MON %s offline store still has %d attachment(s)", s.mon, len(users.Items))
	}
	return s.name, nil
}

// AcquireOffline reserves the store before a tool creation can reach Docker.
// The reservation survives every uncertain result until ReleaseOffline.
func (s *Volume) AcquireOffline(ctx context.Context) (string, error) {
	if s.offlineHeld {
		return "", fmt.Errorf("MON %s store already has an offline tool reservation", s.mon)
	}
	name, err := s.OfflineVolume(ctx)
	if err != nil {
		return "", err
	}
	s.offlineHeld = true
	return name, nil
}

// ReleaseOffline releases the reservation only after its caller has confirmed
// that every tool container and any late creation request can no longer use it.
func (s *Volume) ReleaseOffline() { s.offlineHeld = false }
