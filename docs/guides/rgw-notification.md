# Persistent notification queues

Import `github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification` when a
test of an application that consumes S3 bucket notifications must tell a
notification still pending inside RGW apart from one that the consumer lost or
failed to process. `notification.Queue` reads the persistent queue of one
topic on an existing gateway: the topic's native identity and delivery
limits, the queue statistics and, on request, a bounded sample of the pending
entries. Topics, notification configurations and receivers belong to the SUT
and the test, which create them with their own S3/SNS client; the package
starts no container and adds no client or receiver. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a gateway** with `rgw.Run`, `rgw.Start` or `rgw.WithGateways`, and
   hand the SUT its endpoint and a user (see [rgw](rgw.md)).
2. **Let the SUT or the test create** the persistent topic
   (`persistent=true`) and the bucket notification configuration, and run the
   endpoint the topic pushes to.
3. **Observe** with `notification.Queue(ctx, gateway, topic, sample)`:
   `notification.Topic{Tenant, Name}` selects the topic, and
   `notification.Sample{MaxEntries, MaxBytes}` asks for the first
   `MaxEntries` pending entries in queue order; the zero `Sample` reads only
   the statistics.
4. **Correlate** the snapshot with what the consumer received, by the object
   keys and event names the test wrote. Poll: delivery is asynchronous.
5. **Clean up**: the topic stays the SUT's. Delete it with the client that
   created it, or terminate the cluster; this package removes nothing.

## Watch the backlog during an outage

Start [the watch](contexts-and-cleanup.md#watching-state) before triggering the write.
Each poll brackets statistics with two `topic get` calls on the same registered gateway in its configured scope.
The example also samples events after stopping the watch, which requires Reef 18.2.5 or later.
The baseline fixes the tenant, name, ARN and reported owner and queue name.
A missing topic or queue, a changed identity or a switch to synchronous delivery ends the watch.
A recreation with identical metadata between polls can go undetected.

```golang
topic := notification.Topic{Name: "orders"}
waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
defer cancel()
w, err := notification.WatchTopicQueue(waitCtx, gateway, ceph.WatchConfig{}, topic)
if err != nil {
	t.Fatal(err)
}
defer func() { _ = w.Stop() }()
// A failed baseline starts no watch, so the first event has a Payload.
baseline := (<-w.Events()).Payload
if baseline.Stats.Entries != 0 {
	t.Fatal("test requires an initially empty queue")
}
// Stop the receiver and write orders/42 through the SUT.
for event := range w.Events() {
	if event.Kind == ceph.WatchGap {
		t.Log(event.Err)
		continue
	}
	if event.Payload.Stats.Entries > 0 {
		break
	}
}
if err := w.Stop(); err != nil {
	t.Fatal(err)
}
snapshot, err := notification.Queue(ctx, gateway, topic, notification.Sample{MaxEntries: 10})
if err != nil {
	t.Fatal(err)
}
if snapshot.Topic.ARN != baseline.Topic.ARN || snapshot.Topic.Owner != baseline.Topic.Owner ||
	snapshot.Topic.Queue != baseline.Topic.Queue {
	t.Fatal("topic changed before sampling")
}
if !slices.ContainsFunc(snapshot.Pending, func(e notification.PendingEntry) bool {
	return e.Key == "orders/42" && e.EventName == "ObjectCreated:Put"
}) {
	t.Fatal("expected PUT missing from the sample")
}
```

This example assumes an isolated topic with a single expected event.
Only the explicit sample reads pending entries.
The watch reports changes to any of the three counters, even if the committed count stays constant.
A gap has a nil `Payload` and the next successful event reports the current counters.
After restarting the receiver, check its own record for the expected operation and key.
Check queue drain separately because expiry and exhausted retries can also empty a queue.

## Concepts and limits

- A snapshot is point-in-time RGW evidence, not a delivery verdict. An empty
  queue does not prove that the consumer received or processed anything, and
  a shrinking queue can mean that entries expired or ran out of retries
  (`Metadata.TimeToLive`, `MaxRetries`); the consumer's own record of what it
  received decides exactly-once or end-to-end delivery.
- `Stats.Entries` counts committed entries, `Stats.Reservations` slots of
  notifications not committed yet, and `Stats.SizeBytes` is the native queue
  size. Statistics and sample are separate native reads, not one atomic view.
  The queue is the one of the gateway's zone.
- Identity: the selection is a tenant and a name, and the topic's ARN must
  name both. `Queue` reads the topic before and after the queue and refuses a
  change of owner, ARN or queue name. Native topic metadata has no generation,
  so a topic deleted and recreated with the same name, owner and queue between
  two calls, or between the reads of one call, is not detected. Account-owned
  topics are not selected by a tenant; use `Gateway.Admin` for them.
- Invalid selection or sample arguments match `ceph.ErrInvalidRequest` before
  any command runs. If the topic read shows that the topic has no persistent
  queue, the error matches both `notification.ErrNotPersistent` and
  `ceph.ErrInvalidRequest` via `errors.Is`.
- A missing topic matches `fs.ErrNotExist` and a refused read matches
  `fs.ErrPermission`. Before Reef 18.2.5 a positive `MaxEntries` returns
  `ceph.ErrNotImplemented` before any command. Use a zero `Sample` for statistics.
  An unexpected native reply produces an unclassified error. Check the error
  before interpreting zero entries as an empty queue.
- Bounds: at most `MaxSampleEntries` entries. `topic dump` writes the whole
  queue (its `--max-entries` only sizes its pages), so `Queue` keeps the first
  `MaxBytes` bytes of the reply (default `DefaultSampleBytes`), discards the
  rest as it arrives and decodes the sample from that prefix. A sample whose
  entries do not fit is refused, not shortened. The command still reads the
  whole queue; the call is bounded by its context and the cluster's startup
  timeout.
- Redaction: `PendingEntry` keeps the event ID, name and time, the
  configuration ID, bucket, key, version, sequencer and entry creation time.
  Push endpoints and their arguments, user and request identities, source
  addresses, object metadata, tags and opaque data are never returned, and no
  error contains native output.
- `Queue` only reads. It never
  changes, purges or removes a topic, its policy or its queue, and the result
  is plain data, so observing a SUT-created topic adopts nothing.

## Queue fields by release

| Field | Quincy 17.2.8 | Reef | Squid and later |
| --- | --- | --- | --- |
| Entries, Reservations, SizeBytes | RADOS queue reads | RADOS queue reads | `topic stats` |
| Pending | Unavailable | From 18.2.5: `topic dump`, empty CreationTime | `topic dump` |
| Owner, Queue | `user`, `dest.push_endpoint_topic` | `user`, `dest.push_endpoint_topic` | `owner`, `dest.persistent_queue` |
| TimeToLive, MaxRetries, RetrySleepDuration | Empty | Empty | Native values when reported |

Before Squid, the gateway needs Python 3 with the `rados` module.
Each observation, including each watch poll, looks up `notif_pool` with
`zone get`, counts all committed entries in pages and computes bytes
from the circular queue head. If the front or tail moves during the read,
the reader retries within the command deadline. Reservations are a separate
read. A busy or large queue can exhaust that deadline.

**Tenant scope matters.** Before Squid the native queue name omits the
tenant. Two tenants using the same topic name can share statistics and,
on Reef, pending events. Use distinct names across tenants when asserting
delivery for a single topic.

## Related guides

- [Native commands](native-commands.md#rgw-administration),
  [Errors](errors.md).
