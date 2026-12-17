package notification

import (
	"context"
	"errors"
	"io/fs"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/watch"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

const watchOperation = "watch RGW notification queue"

// QueueWatchEvent reports one sample or gap. Sequence starts at one.
// Started and Finished bracket the local read. Stats and Topic are nil
// on a gap, when Err describes the failed read. Each successful event
// owns its copies. Delivery policy changes alone do not trigger events.
type QueueWatchEvent struct {
	// Payload is the observed value. A gap has a nil payload.
	Payload           *QueueSnapshot
	Sequence          uint64
	Kind              ceph.WatchEventKind
	Started, Finished time.Time
	// Deprecated: As of v1.3.0, use Payload.
	Topic *Metadata
	// Deprecated: As of v1.3.0, use Payload.Stats.
	Stats *Stats
	Err   error
}

// QueueWatch polls one persistent topic until stopped or its identity is lost.
type QueueWatch struct {
	stream *watch.Stream[QueueWatchEvent]
}

// Events returns the single event channel. It closes when polling ends.
// Buffered events remain readable after Stop.
//
//purpose:observation
func (w *QueueWatch) Events() <-chan QueueWatchEvent {
	if w == nil {
		return nil
	}
	return w.stream.Events()
}

// Stop cancels polling and waits for the producer before fixture cleanup.
// Every call returns the same cause, nil for an explicit stop, otherwise
// the context cause, ceph.ErrWatchOverflow or the terminal read error.
// It never changes the topic or its queue.
//
//purpose:observation,lifetime
func (w *QueueWatch) Stop() error {
	if w == nil || !w.stream.Started() {
		return servicehook.WatchNotStarted(watchOperation)
	}
	return w.stream.Stop()
}

// WatchQueue reads a baseline synchronously and polls every two seconds
// by default. A failed baseline starts nothing. Each read uses Queue's
// gateway admission and topic checks without a topic dump. Use Queue
// separately for a bounded event sample.
//
// Changes to committed entries, reservations or bytes produce WatchChanged.
// A failed poll produces WatchGap and the next success WatchResumed.
// Loss of the gateway, a missing topic or queue, loss of persistence or
// a change of tenant, name, ARN, reported owner or queue ends the watch.
// Recreation with identical identity between reads is undetectable.
// Samples can miss transitions. Verify delivery at the receiver even
// when the queue drains. Call Stop before cleaning up the gateway.
//
// Deprecated: As of v1.3.0, use WatchTopicQueue.
//
//purpose:observation
func WatchQueue(ctx context.Context, g *rgw.Gateway, topic Topic, cfg ceph.WatchConfig) (*QueueWatch, error) {
	return WatchTopicQueue(ctx, g, cfg, topic)
}

// WatchTopicQueue observes the same target as WatchQueue with the watch configuration immediately after the parent.
//
//purpose:observation
func WatchTopicQueue(ctx context.Context, g *rgw.Gateway, cfg ceph.WatchConfig, topic Topic) (*QueueWatch, error) {
	return watchQueue(ctx, gwbase.Of(g), topic, cfg)
}

func watchQueue(ctx context.Context, g *gwbase.Core, topic Topic, cfg ceph.WatchConfig) (*QueueWatch, error) {
	settings, err := servicehook.WatchSettings(watchOperation, cfg, 2*time.Second)
	if err != nil {
		return nil, err
	}
	var baseline *Metadata
	stream, err := watch.Start(ctx, watch.Spec[QueueSnapshot, QueueWatchEvent]{
		Name:     watchOperation,
		Settings: settings,
		Read: func(ctx context.Context) (QueueSnapshot, error) {
			s, err := readQueue(ctx, g, topic, Sample{}, baseline)
			switch {
			case errors.Is(err, errIdentityChanged):
				return QueueSnapshot{}, watch.Fatal(servicehook.Invalid(err))
			case errors.Is(err, ceph.ErrInvalidRequest), errors.Is(err, fs.ErrNotExist):
				return QueueSnapshot{}, watch.Fatal(err)
			case err == nil && baseline == nil:
				baseline = &s.Topic
			}
			return s, err
		},
		Equal: func(a, b QueueSnapshot) bool { return a.Stats == b.Stats },
		Event: func(m watch.Meta, s QueueSnapshot, err error) QueueWatchEvent {
			e := QueueWatchEvent{Err: err}
			e.Sequence, e.Kind, e.Started, e.Finished = servicehook.WatchMeta(m)
			if err == nil {
				e.Stats = &s.Stats
				e.Topic = &s.Topic
			}
			if err == nil {
				e.Payload = &s
			}
			return e
		},
	})
	if err != nil {
		return nil, err
	}
	return &QueueWatch{stream: stream}, nil
}
