# rgw/notification

Inspect the backlog of a persistent topic created by your application while its delivery endpoint is unavailable.

Use `WatchTopicQueue` to track changes in entries, reservations and bytes without returning event payloads. Before Ceph 19 each poll pages through the queue.
Each watch event carries the observed topic metadata and statistics in `Payload`, which is nil on a gap.
On Reef 18.2.5 and later, use `Queue` with a bounded sample to identify pending events and check delivery at the receiver.

[Persistent notification queues](../../docs/guides/rgw-notification.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification)

## Related packages

[`rgw`](../README.md)
