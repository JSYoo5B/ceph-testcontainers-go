# Lifecycle policies and bucket notifications

These examples run with the [setup](rgw-s3.md) of RGW S3 and use its [helpers](rgw-s3.md#helpers)
`startCluster`, `applyConfig`, `newS3Client` and `eventually`.

## Make lifecycle tests fast

Lifecycle rules count in days. `rgw_lc_debug_interval` makes one lifecycle day
last the given number of seconds. Disabling the background lifecycle threads
and processing the bucket explicitly lets the test control when expiration runs.
Use small objects in an unversioned bucket. This example also imports
`errors`, `io` and `github.com/aws/aws-sdk-go-v2/service/s3/types`.

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_lc_debug_interval", Value: "2"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_enable_lc_threads", Value: "false"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
client := newS3Client(endpoint, gateway.Region, gateway.AccessKey, gateway.SecretKey)

// Create bucket "logs", a rule expiring "tmp/" after 1 day, and objects
// "tmp/a" and "keep/b" with the S3 client.

readObject := func(key string) error {
	obj, err := client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String("logs"), Key: aws.String(key),
	})
	if err != nil {
		return err
	}
	defer obj.Body.Close()
	_, err = io.Copy(io.Discard, obj.Body)
	return err
}
for _, key := range []string{"tmp/a", "keep/b"} {
	if err := readObject(key); err != nil {
		t.Fatalf("before expiration: read %s: %v", key, err)
	}
}

time.Sleep(3 * time.Second) // more than one lifecycle "day"
if _, err := gateway.Admin(ctx, "lc", "process", "--bucket", "logs"); err != nil {
	t.Fatal(err)
}
eventually(t, 30*time.Second, "tmp/a expired", func() bool {
	err := readObject("tmp/a")
	if err == nil {
		return false // still readable
	}
	var missing *types.NoSuchKey
	if !errors.As(err, &missing) {
		t.Fatalf("checking expiration of tmp/a: %v", err)
	}
	return true
})
if err := readObject("keep/b"); err != nil {
	t.Fatalf("retained object keep/b: %v", err)
}
```

With the background threads left enabled, the gateway processes lifecycle on
its own schedule and the timing is less predictable. This tests the S3 contract
with an accelerated clock, not real day boundaries. `Gateway.Admin` is bounded
by `ctx` alone, so give a slow maintenance command a deadline that fits it.

## Bucket notifications to an HTTP endpoint

RGW pushes bucket notifications to the endpoint of an SNS-compatible topic. The
test needs a gateway, a user and an HTTP receiver that the gateway can reach.
Run the receiver in a container attached to the cluster:

```go
const receiverScript = `import http.server, json, sys
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        with open("/tmp/events.log", "a") as log:
            for record in json.loads(body).get("Records", []):
                log.write(record["eventName"] + " " + record["s3"]["object"]["key"] + "\n")
        self.send_response(200)
        self.end_headers()
http.server.HTTPServer(("0.0.0.0", int(sys.argv[1])), Handler).serve_forever()
`

cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "notifier"})
if err != nil {
	t.Fatal(err)
}
accessKey, secretKey, err := user.CreationKey().Credentials()
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}

// The official image has Python. WithIdleEntrypoint runs under Docker's init,
// which reaps background processes started with Exec.
receiver, err := testcontainers.Run(ctx, cephImage,
	cluster.WithClient(), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, receiver)
if err != nil {
	t.Fatal(err)
}
if err := receiver.CopyToContainer(ctx, []byte(receiverScript), "/tmp/receiver.py", 0o644); err != nil {
	t.Fatal(err)
}
if _, _, err := receiver.Exec(ctx, []string{"sh", "-c",
	"nohup python3 /tmp/receiver.py 8080 >/tmp/receiver.out 2>&1 &"}); err != nil {
	t.Fatal(err)
}

// The address the gateway uses to reach the receiver.
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
host := facts.PublicAddress // host mode
if !facts.UsesHostNetwork {
	if host, err = receiver.ContainerIP(ctx); err != nil {
		t.Fatal(err)
	}
}
pushEndpoint := "http://" + net.JoinHostPort(host, "8080")

topics := sns.New(sns.Options{
	BaseEndpoint: aws.String(endpoint),
	Region:       gateway.Region,
	Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
})
topic, err := topics.CreateTopic(ctx, &sns.CreateTopicInput{
	Name:       aws.String("uploads"),
	Attributes: map[string]string{"push-endpoint": pushEndpoint},
})
if err != nil {
	t.Fatal(err)
}

client := newS3Client(endpoint, gateway.Region, accessKey, secretKey)
// Create bucket "inbox", then:
if _, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
	Bucket: aws.String("inbox"),
	NotificationConfiguration: &types.NotificationConfiguration{
		TopicConfigurations: []types.TopicConfiguration{{
			Id:       aws.String("incoming"),
			TopicArn: topic.TopicArn,
			Events:   []types.Event{"s3:ObjectCreated:*", "s3:ObjectRemoved:*"},
			Filter: &types.NotificationConfigurationFilter{Key: &types.S3KeyFilter{
				FilterRules: []types.FilterRule{{
					Name: types.FilterRuleNamePrefix, Value: aws.String("in/"),
				}},
			}},
		}},
	},
}); err != nil {
	t.Fatal(err)
}
// Write "in/a" and "out/b", delete "in/a", then poll /tmp/events.log with
// receiver.Exec until it contains "ObjectCreated:Put in/a" and
// "ObjectRemoved:Delete in/a". "out/b" is outside the filter.
```

Notes:

- The topic ARN has the form `arn:aws:sns:<zonegroup>::<name>`.
- In host mode the receiver binds a port on the Docker host; choose a free one.
- The topic API is a form-encoded `POST /` on the gateway endpoint. Any
  SigV4-signed client works; the SNS client of the AWS SDK is the simplest.
- The topic and its notification rules belong to the SUT and the test. Remove
  notification rules with the RGW extension `DELETE /<bucket>?notification`
  and topics with SNS `DeleteTopic` if the test reuses the bucket.

See the Ceph [bucket notifications](https://docs.ceph.com/en/tentacle/radosgw/notifications/)
documentation for event types and topic attributes.

## Pending notifications in a persistent queue

With the topic attributes `persistent=true` and, optionally,
`retry_sleep_duration=<seconds>`, RGW queues events and delivers them
asynchronously: S3 writes do not wait for the receiver, and events written
while the receiver is down stay pending inside RGW. `notification.Queue`
reads that queue, so a test of a consumer can tell an event still pending in
RGW from one the consumer lost:

```go
import "github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"

// The SUT created the persistent topic "orders" and a notification rule on
// its bucket; the consumer is down.
topic := notification.Topic{Name: "orders"}
pending := func(s notification.QueueSnapshot) bool {
	return s.Stats.Entries > 0 && slices.ContainsFunc(s.Pending, func(e notification.PendingEntry) bool {
		return e.Key == "orders/42" && e.EventName == "ObjectCreated:Put"
	})
}
// After the SUT's write the event becomes pending, but not necessarily
// before the first read.
eventually(t, 2*time.Minute, "orders/42 pending", func() bool {
	snapshot, err := notification.Queue(ctx, gateway, topic, notification.Sample{MaxEntries: 10})
	if err != nil {
		t.Fatal(err) // check the error before reading zero entries as empty
	}
	return pending(snapshot)
})
// Start the consumer, wait until it reports orders/42, then poll Queue until
// the entry has left the queue.
```

- A snapshot is point-in-time RGW evidence, not a delivery verdict. An empty
  queue does not prove that the consumer received anything, and a queue can
  shrink because entries expired or ran out of retries
  (`Metadata.TimeToLive`, `MaxRetries`). The consumer's own record decides
  end-to-end delivery.
- The zero `Sample` reads only the statistics. A sample holds at most
  `MaxSampleEntries` entries; one that does not fit in `MaxBytes` is refused,
  not shortened.
- A topic without a persistent queue returns `notification.ErrNotPersistent`,
  and a missing topic matches `fs.ErrNotExist`. Before Reef 18.2.5, requesting a sample
  returns `ceph.ErrNotImplemented` before any command. Statistics and the
  watch still work. Before Ceph 19, use distinct topic names across tenants
  because the native queue name omits the tenant.
- `PendingEntry` keeps the event, configuration, bucket, key and version
  identity. Push endpoints and their arguments, user identities and object
  metadata are never returned.
- `Queue` never changes or removes the topic, which stays the SUT's.
  Use `Gateway.Admin` with `--account-id` to read [topics owned by an account](../guides/rgw-notification.md#topics-owned-by-an-account).

## Deliver notifications to a broker

[Broker notification test](../../internal/integration/rgw/s3_brokers_integration_helpers_test.go)
runs a single Kafka broker and RabbitMQ on isolated test networks. For
each broker create a direct topic (`persistent=false`) and a persistent
one (`persistent=true`, `retry_sleep_duration=1`). Register one bucket
rule per topic for creates and deletes under `in/`. Put `in/a`, put
`out/b`, then delete `in/a`. Read the broker independently and match
the bucket, key and event names. Use the delete as a later matching
event before concluding that the filter excluded `out/b`. For a
persistent topic also check that `notification.Queue` drains.

### Kafka

Start `apache/kafka:4.4.0` with one partition per topic. Set
`KAFKA_ADVERTISED_LISTENERS` to advertise the address RGW can use,
such as `PLAINTEXT://kafka:9092` on the bridge or the published
loopback port for host RGW. Give the in-container console consumer
a separate local listener. Create a Kafka topic with exactly the RGW
topic name. Set `push-endpoint` to `kafka://` followed by the gateway's
broker address. Read partition zero from the earliest offset.

Even a nonexistent broker can yield HTTP 200 from `CreateTopic`. Check
actual delivery. The first direct publish can take a few seconds,
while later ones can take milliseconds.

### RabbitMQ

Start `rabbitmq:4.4.2-management-alpine` with a dedicated random password.
RabbitMQ normally limits `guest` to local connections. Use an AMQP URL
with the test user's credentials and keep it out of logs. Omit the URL
path for the default vhost. A trailing slash selects an empty vhost
and causes login to fail. Set
`amqp-exchange` to an existing exchange such as `amq.direct`. Before
publishing, bind a durable queue to that exchange with the RGW topic
name as the routing key. Read the queue through the management API.

By default RGW refuses credentials in a topic submitted over plain HTTP
with HTTP 400. Use a gateway with `Config.TLS` for a secure request.
The isolated test first checks the refusal, then sets
`rgw_allow_notification_secrets_in_cleartext=true` with
`override.SetConfig` and restarts the gateway before repeating the
request. Keep that exception confined to the test.

### Stop and recover the broker

Stop the broker after checking normal delivery.
Write one matching object per topic and require both PUTs to succeed.
Read both objects back and look for one pending entry on the persistent topic.
Allow generous request deadlines, especially for direct delivery.

On `quay.io/ceph/ceph:v17.2.0`, a direct PUT can stall while Kafka is down.
With the default broker acknowledgement, RGW can stop polling the producer while the request still waits for its delivery report.
On both bridge and host networks, [the client received no response headers within six minutes](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/2030#issuecomment-8204586780).

A direct AMQP write can block for more than two minutes. When the broker's
container stops, its address may stop answering instead of refusing the
connection, and RGW sets no timeout on that attempt. Give the client of a
direct write a deadline of at least three minutes with the default Linux TCP
settings, or test a shorter client timeout as its own case.
Persistent topics do not make the S3 write wait for the broker.

Start the same broker with its data intact. Read the persistent event
and check that the pending count returns to zero. Accept duplicates
because delivery is at least once. Publish another matching object on
the direct topic without restarting RGW. Read through that new event
and check that the outage event never appeared. Only the consumer's
own record establishes end-to-end delivery. An empty RGW queue alone
cannot establish it.
