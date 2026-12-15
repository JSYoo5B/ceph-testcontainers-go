package notification_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
)

// A failed read has no counters. Check the receiver separately for delivery.
func ExampleWatchQueue() {
	waitForBacklog := func(gateway *rgw.Gateway) error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		w, err := notification.WatchQueue(ctx, gateway, notification.Topic{Name: "orders"}, ceph.WatchConfig{})
		if err != nil {
			return err
		}
		for event := range w.Events() {
			if event.Kind == ceph.WatchGap {
				fmt.Println("queue unavailable", event.Err)
				continue
			}
			if event.Stats.Entries > 0 {
				fmt.Println("pending", event.Stats.Entries)
				break
			}
		}
		return w.Stop()
	}
	// Pass the running gateway after the application creates its topic.
	_ = waitForBacklog
}
