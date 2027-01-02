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

A service can also receive the events through Kafka or RabbitMQ. Both use the same
steps. Only the container, the push endpoint and the way to read a message differ.

1. Start the cluster, the gateway and a user as for the HTTP endpoint above. Keep the
   SNS client `topics` and the S3 client `client` of that example.
2. Start the broker with `testcontainers.Run` on the cluster's network, as shown below
   for each broker. With `ceph.WithHostNetwork` the gateway cannot use a network
   alias. Publish the broker's port on the loopback address instead, and use that
   address in the endpoint.
3. Prepare the destination of each topic in the broker.
4. Create a direct and a persistent topic with `topics.CreateTopic` and these
   attributes:

   | Attribute | Direct topic | Persistent topic |
   | --- | --- | --- |
   | `push-endpoint` | the broker's endpoint | the broker's endpoint |
   | `persistent` | `false` | `true` |
   | `retry_sleep_duration` | not set | `1` |
   | `amqp-exchange` (RabbitMQ only) | `amq.direct` | `amq.direct` |

5. Create one bucket per topic. Register a rule for creates and deletes under `in/`
   with `client.PutBucketNotificationConfiguration`.
6. Put `in/a`, put `out/b`, then delete `in/a` in each bucket.
7. Read the messages from the broker, without asking RGW, until the expected ones
   arrive or a deadline of about two minutes ends. Each message is a JSON document with
   `Records`. Compare `eventName`, `s3.bucket.name` and the URL-decoded
   `s3.object.key`.

| Topic | Expected in the broker | Expected in RGW |
| --- | --- | --- |
| Direct | `ObjectCreated:Put` of `in/a`, then `ObjectRemoved:Delete` of `in/a`. Nothing for `out/b`. | No queue |
| Persistent | The same events, possibly more than once | `notification.Queue` reports zero `Stats.Entries` after the delivery |

The delete is the later matching event. Once it has arrived, the filter has excluded
`out/b`. Before that, the event could still be on its way.

### Kafka

```go
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
broker, err := testcontainers.Run(ctx, "apache/kafka:4.4.0",
	network.WithNetworkName([]string{"kafka"}, facts.NetworkName),
	testcontainers.WithEnv(map[string]string{
		"KAFKA_NODE_ID":       "1",
		"KAFKA_PROCESS_ROLES": "broker,controller",
		// RGW connects to PLAINTEXT. The tools in the container use LOCAL.
		"KAFKA_LISTENERS":                        "PLAINTEXT://:9092,CONTROLLER://:9093,LOCAL://:9094",
		"KAFKA_ADVERTISED_LISTENERS":             "PLAINTEXT://kafka:9092,LOCAL://localhost:9094",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":   "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT",
		"KAFKA_CONTROLLER_LISTENER_NAMES":        "CONTROLLER",
		"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@localhost:9093",
		"KAFKA_INTER_BROKER_LISTENER_NAME":       "LOCAL",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
	}),
	testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started")),
)
testcontainers.CleanupContainer(t, broker)
if err != nil {
	t.Fatal(err)
}
```

- The push endpoint is `kafka://kafka:9092`. The advertised listener must be an
  address that RGW can use, because Kafka sends it to every client.
- Create a Kafka topic with exactly the name of the RGW topic and one partition. Run
  `/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 --topic NAME
  --create --partitions 1 --replication-factor 1` with `broker.Exec`.
- Read partition zero from the start with `/opt/kafka/bin/kafka-console-consumer.sh
  --bootstrap-server localhost:9094 --topic NAME --partition 0 --offset earliest
  --timeout-ms 3000`.
- Even a nonexistent broker can yield HTTP 200 from `CreateTopic`. Check
  actual delivery. The first direct publish can take a few seconds,
  while later ones can take milliseconds.

### RabbitMQ

```go
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
password := rand.Text() // crypto/rand; never log it
broker, err := testcontainers.Run(ctx, "rabbitmq:4.4.2-management-alpine",
	network.WithNetworkName([]string{"rabbit"}, facts.NetworkName),
	testcontainers.WithExposedPorts("15672/tcp"), // the management API, for the test
	testcontainers.WithEnv(map[string]string{
		"RABBITMQ_DEFAULT_USER": "tester", "RABBITMQ_DEFAULT_PASS": password,
	}),
	testcontainers.WithWaitStrategy(wait.ForHTTP("/api/overview").
		WithPort("15672/tcp").WithBasicAuth("tester", password)),
)
testcontainers.CleanupContainer(t, broker)
if err != nil {
	t.Fatal(err)
}
```

- RabbitMQ normally limits its `guest` user to local connections, so the example
  creates another one.
- The push endpoint is `amqp://tester:PASSWORD@rabbit:5672`. Keep it out of logs. Omit
  the URL path for the default vhost. A trailing slash selects an empty vhost
  and causes login to fail.
- Before the first event, create a durable queue and bind it to `amq.direct` with the
  name of the RGW topic as the routing key. The management API does this with
  `PUT /api/queues/%2F/NAME` and `POST /api/bindings/%2F/e/amq.direct/q/NAME`.
- Read the queue with `POST /api/queues/%2F/NAME/get` and the body
  `{"count":100,"ackmode":"ack_requeue_false","encoding":"auto"}`. This removes the
  messages, so collect them over several reads.

By default RGW refuses credentials in a topic submitted over plain HTTP
with HTTP 400. Use a gateway with `Config.TLS` and its `S3SecureEndpoint` for a
secure request. On an isolated test network you can allow plain HTTP instead. Set
`rgw_allow_notification_secrets_in_cleartext` to `true` with `applyConfig` before
`rgw.Start`. Quincy does not have this option. Keep that exception confined to the
test.

### Stop and recover the broker

1. Check normal delivery as above, then stop the broker with `broker.Stop(ctx, nil)`.
2. Write `in/outage` to both buckets. Both PUTs succeed, and both objects can be read
   back. Allow generous request deadlines, especially for direct delivery.
3. Read `notification.Queue` of the persistent topic until it holds one pending entry.
4. Start the same container with `broker.Start(ctx)`, which keeps its data. Docker can
   publish its ports on other host ports, so resolve them again.
5. Read the persistent event in the broker and check that the pending count returns
   to zero. Accept duplicates because delivery is at least once.
6. Write `in/recovered` to the bucket of the direct topic, without a restart of RGW.
   Read until that event arrives and check that the event of `in/outage` never appeared.

Only the consumer's own record establishes end-to-end delivery. An empty RGW queue
alone cannot establish it.

On `quay.io/ceph/ceph:v17.2.0`, a direct PUT can stall while Kafka is down.
With the default broker acknowledgement, RGW can stop polling the producer while the request still waits for its delivery report.
On both bridge and host networks, [the client received no response headers within six minutes](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/2030#issuecomment-8204586780).

A direct AMQP write can block for more than two minutes. When the broker's
container stops, its address may stop answering instead of refusing the
connection, and RGW sets no timeout on that attempt. Give the client of a
direct write a deadline of at least three minutes with the default Linux TCP
settings, or test a shorter client timeout as its own case.
Persistent topics do not make the S3 write wait for the broker.
