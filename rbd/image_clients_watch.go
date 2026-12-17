package rbd

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/watch"
	"github.com/google/uuid"
)

const clientWatchOperation = "watch RBD image clients"

// ImageClientsWatchEvent reports one complete observation or one gap.
// Sequence starts at one. Started and Finished bracket the local read.
// Only a gap has a nil Status and a non-nil Err. Each successful event
// owns its slices, which the consumer may keep or change.
type ImageClientsWatchEvent struct {
	// Payload is the observed value. A gap has a nil payload.
	Payload           *ImageClientStatus
	Sequence          uint64
	Kind              ceph.WatchEventKind
	Started, Finished time.Time
	// Deprecated: As of v1.4.0, use Payload.
	Status *ImageClientStatus
	Err    error
}

// ImageClientsWatch observes the clients of one format 2 image.
type ImageClientsWatch struct {
	stream *watch.Stream[ImageClientsWatchEvent]
}

// Events returns the single event channel. Buffered events remain readable
// after the producer closes the channel.
//
//purpose:observation
func (w *ImageClientsWatch) Events() <-chan ImageClientsWatchEvent {
	if w == nil {
		return nil
	}
	return w.stream.Events()
}

// Stop cancels polling and joins the producer. Every call returns the same
// cause, nil on explicit stop, otherwise the context cause, terminal read
// error or ceph.ErrWatchOverflow. Call Stop before fixture cleanup.
//
//purpose:observation,lifetime
func (w *ImageClientsWatch) Stop() error {
	if w == nil || !w.stream.Started() {
		return servicehook.WatchNotStarted(clientWatchOperation)
	}
	return w.stream.Stop()
}

// WatchImageClients reads a complete ImageClients baseline synchronously
// and polls every three seconds by default. A failed baseline starts nothing.
// The watch fixes the FSID, pool ID, namespace and image ID. A format 1
// image has no stable ID and is refused. Confirmed loss or replacement
// ends the watch. Failed or partial polls produce WatchGap, followed by
// WatchResumed on success. Otherwise only a change to a watcher or lock
// produces an event. List order is ignored.
//
// Each poll releases topology admission before delivery. Watchers and
// locks are separate reads, so a handover may give inconsistent evidence
// or fall between polls. An owner address can match several watches and
// does not establish write access. The watch never locks or fences clients.
//
// Deprecated: As of v1.4.0, use WatchClients.
//
//purpose:observation
func WatchImageClients(ctx context.Context, c *ceph.Container, pool, namespace, image string, cfg ceph.WatchConfig) (*ImageClientsWatch, error) {
	return WatchClients(ctx, c, cfg, pool, namespace, image)
}

// WatchClients observes the same target as WatchImageClients with the watch configuration immediately after the parent.
//
//purpose:observation
func WatchClients(ctx context.Context, c *ceph.Container, cfg ceph.WatchConfig, pool, namespace, image string) (*ImageClientsWatch, error) {
	if c == nil {
		return nil, errNilCluster
	}
	settings, err := servicehook.WatchSettings(clientWatchOperation, cfg, 3*time.Second)
	if err != nil {
		return nil, err
	}
	var pin clientIdentity
	stream, err := watch.Start(ctx, watch.Spec[*ImageClientStatus, ImageClientsWatchEvent]{
		Name:     clientWatchOperation,
		Settings: settings,
		Read: func(ctx context.Context) (*ImageClientStatus, error) {
			s, err := readImageClients(ctx, c, pool, namespace, image, &pin)
			if errors.Is(err, ceph.ErrInvalidRequest) {
				return nil, watch.Fatal(err)
			}
			if err != nil {
				return nil, err
			}
			sortClients(s)
			return s, nil
		},
		Equal: func(a, b *ImageClientStatus) bool {
			return slices.Equal(a.Watchers, b.Watchers) && slices.Equal(a.Locks, b.Locks)
		},
		Event: func(m watch.Meta, s *ImageClientStatus, err error) ImageClientsWatchEvent {
			e := ImageClientsWatchEvent{Err: err}
			e.Sequence, e.Kind, e.Started, e.Finished = servicehook.WatchMeta(m)
			if err == nil {
				e.Status = &ImageClientStatus{ImageID: s.ImageID, Watchers: slices.Clone(s.Watchers), Locks: slices.Clone(s.Locks)}
			}
			if err == nil {
				e.Payload = e.Status
			}
			return e
		},
	})
	if err != nil {
		return nil, err
	}
	return &ImageClientsWatch{stream: stream}, nil
}

func sortClients(s *ImageClientStatus) {
	slices.SortFunc(s.Watchers, func(a, b ImageWatcher) int {
		return cmp.Or(cmp.Compare(a.ClientID, b.ClientID), cmp.Compare(a.Cookie, b.Cookie), cmp.Compare(a.Address, b.Address))
	})
	slices.SortFunc(s.Locks, func(a, b ImageLock) int {
		if a.Managed != b.Managed {
			if a.Managed {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(a.Locker, b.Locker), cmp.Compare(a.ID, b.ID), cmp.Compare(a.Address, b.Address))
	})
}

type clientIdentity struct {
	fsid    string
	poolID  int64
	imageID string
}

func (p *clientIdentity) checkImage(id string) error {
	if strings.TrimSpace(id) == "" {
		return servicehook.Invalid(errors.New("watch RBD image clients requires a stable image ID"))
	}
	if p.imageID != "" && p.imageID != id {
		return servicehook.Invalid(errors.New("watched RBD image was replaced"))
	}
	p.imageID = id
	return nil
}

func (p *clientIdentity) checkPool(ctx context.Context, c *ceph.Container, pool string) error {
	data, err := c.Ceph(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return fmt.Errorf("read watched RBD pool map: %w", err)
	}
	var dump struct {
		FSID  string `json:"fsid"`
		Pools []struct {
			Name string `json:"pool_name"`
			ID   *int64 `json:"pool"`
		} `json:"pools"`
	}
	if strictjson.Decode(data, &dump, nativeIdentity) != nil || dump.Pools == nil || uuid.Validate(dump.FSID) != nil {
		return errors.New("invalid watched RBD pool map")
	}
	var id *int64
	for _, row := range dump.Pools {
		if row.Name == "" || row.ID == nil || *row.ID < 0 {
			return errors.New("incomplete watched RBD pool map")
		}
		if row.Name == pool {
			if id != nil {
				return errors.New("ambiguous watched RBD pool")
			}
			id = row.ID
		}
	}
	if id == nil {
		return servicehook.Invalid(fmt.Errorf("watched RBD pool %q is absent", pool))
	}
	if p.fsid != "" && (p.fsid != dump.FSID || p.poolID != *id) {
		return servicehook.Invalid(fmt.Errorf("cluster or watched RBD pool %q changed", pool))
	}
	p.fsid, p.poolID = dump.FSID, *id
	return nil
}
