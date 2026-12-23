# Lifecycle policies and bucket notifications

Use the [shared setup and helpers](rgw-s3.md) for these examples.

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
eventually(t, 30*time.Second, func() bool {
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
eventually(t, 2*time.Minute, func() bool {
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
  and a missing topic matches `fs.ErrNotExist`. Before Ceph 18, requesting a sample
  returns `ceph.ErrNotImplemented` before any command. Statistics and the
  watch still work. Before Ceph 19, use distinct topic names across tenants
  because the native queue name omits the tenant.
- `PendingEntry` keeps the event, configuration, bucket, key and version
  identity. Push endpoints and their arguments, user identities and object
  metadata are never returned.
- `Queue` only reads: it never changes or removes the topic, which stays the
  SUT's. Account-owned topics are not selected by a tenant; read them with
  `Gateway.Admin`.
