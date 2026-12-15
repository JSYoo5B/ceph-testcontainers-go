# rgw/notification

Inspect the backlog of a persistent topic created by your application while its delivery endpoint is unavailable.

Use `WatchQueue` to track changes in entries, reservations and bytes without reading event payloads.
Use `Queue` with a bounded sample to identify pending events and check delivery at the receiver.

[Persistent notification queues](../../docs/guides/rgw-notification.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification)

## Related packages

[`rgw`](../README.md)
