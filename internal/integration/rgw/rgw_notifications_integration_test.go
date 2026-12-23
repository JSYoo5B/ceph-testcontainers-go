//go:build all || (integration && features && (!ci || (ci_short && (!ci_batch || ci_batch_rgw_notifications))))

//ci: timeout=20m job-timeout=30 representative=flaky image-roles=essential,client,rgw

package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
	"github.com/testcontainers/testcontainers-go"
)

// RGW pushes bucket notifications to an HTTP endpoint that the test owns. The
// receiver runs in the WithClient container so it shares the cluster network,
// or the host network in host mode. The receiver log confirms delivery across a
// gateway restart. Where available, notification.Queue also shows the
// pending events while the receiver is down and the drain after delivery.
func TestRGWBucketNotifications(t *testing.T) {
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			testRGWBucketNotifications(t, host)
		})
	}
}

func testRGWBucketNotifications(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, opts...)
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tc-notify"})
	if err != nil {
		t.Fatal(err)
	}
	access, secret, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	s3 := harness.S3HTTPClient{Endpoint: endpoint, AccessKey: access, SecretKey: secret, Region: gateway.Region, HTTP: &http.Client{Timeout: 30 * time.Second}}

	receiverHost := harness.StaticFacts(cluster).PublicAddress
	if !host {
		receiverHost, err = client.ContainerIP(ctx)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Run before the cluster cleanup, including after a failed restart or PUT.
	receiverActive := true
	t.Cleanup(func() {
		if !receiverActive {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		stopNotificationReceiver(t, cleanup, client)
	})
	port := startNotificationReceiver(t, ctx, client, 0)
	pushEndpoint := "http://" + receiverHost + ":" + strconv.Itoa(port)
	t.Logf("RGW_NOTIFY receiver=%s", pushEndpoint)

	const bucket = "/tc-notify"
	harness.S3FeatureRequest(t, ctx, s3, http.MethodPut, bucket, nil, nil, http.StatusOK)
	topics := map[string]string{}
	for _, topic := range []struct {
		name       string
		attributes [][2]string
	}{
		{"tc-direct", [][2]string{{"push-endpoint", pushEndpoint}}},
		{"tc-persistent", [][2]string{{"push-endpoint", pushEndpoint}, {"persistent", "true"}, {"retry_sleep_duration", "1"}}},
		// No rule publishes to tc-unrelated: its queue must stay apart from
		// tc-persistent's.
		{"tc-unrelated", [][2]string{{"push-endpoint", pushEndpoint}, {"persistent", "true"}, {"retry_sleep_duration", "1"}}},
	} {
		topics[topic.name] = createNotificationTopic(t, ctx, s3, topic.name, topic.attributes)
	}
	configuration := `<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
		notificationRule("direct", topics["tc-direct"], "in/") + notificationRule("queued", topics["tc-persistent"], "queued/") +
		`</NotificationConfiguration>`
	harness.S3FeatureRequest(t, ctx, s3, http.MethodPut, bucket+"?notification", []byte(configuration), nil, http.StatusOK)
	stored, _ := harness.S3FeatureRequest(t, ctx, s3, http.MethodGet, bucket+"?notification", nil, nil, http.StatusOK)
	for _, id := range []string{"direct", "queued"} {
		if !strings.Contains(string(stored), "<Id>"+id+"</Id>") {
			t.Fatalf("native notification configuration lost %s: %s", id, stored)
		}
	}

	var directEvents []string
	t.Run("direct", func(t *testing.T) {
		harness.S3FeatureRequest(t, ctx, s3, http.MethodPut, bucket+"/in/a", []byte("notified"), nil, http.StatusOK)
		harness.S3FeatureRequest(t, ctx, s3, http.MethodPut, bucket+"/out/b", []byte("filtered"), nil, http.StatusOK)
		harness.S3FeatureRequest(t, ctx, s3, http.MethodDelete, bucket+"/in/a", nil, nil, http.StatusNoContent)
		events := waitNotificationEvents(t, ctx, client, []string{"ObjectCreated:Put in/a", "ObjectRemoved:Delete in/a"})
		directEvents = events
		for _, event := range events {
			if strings.HasSuffix(event, " out/b") {
				t.Fatal("object outside the prefix filter was notified")
			}
		}
	})

	t.Run("persistent", func(t *testing.T) {
		selected := notification.Topic{Name: "tc-persistent"}
		sample := notification.Sample{MaxEntries: 10}
		queued := []string{"queued/c", "queued/d"}
		received := []string{"ObjectCreated:Put queued/c", "ObjectCreated:Put queued/d"}
		writeWhileStopped := func() {
			t.Helper()
			stopNotificationReceiver(t, ctx, client)
			receiverActive = false
			started := time.Now()
			for _, key := range queued {
				harness.S3FeatureRequest(t, ctx, s3, http.MethodPut, bucket+"/"+key, []byte("queued while down"), nil, http.StatusOK)
			}
			if elapsed := time.Since(started); elapsed > 10*time.Second {
				t.Fatalf("persistent notification blocked the S3 write for %s", elapsed)
			}
		}
		writeAfterRestart := func() {
			t.Helper()
			const key = "queued/e"
			harness.S3FeatureRequest(t, ctx, s3, http.MethodPut, bucket+"/"+key, []byte("after restart"), nil, http.StatusOK)
			queued = append(queued, key)
			received = append(received, "ObjectCreated:Put "+key)
		}
		receive := func() {
			t.Helper()
			if events, err := harness.ReadNotificationEvents(ctx, client); err != nil {
				t.Fatal(err)
			} else if err := notificationLogWhileStopped(directEvents, events, received); err != nil {
				t.Fatal(err)
			}

			receiverActive = true
			startNotificationReceiver(t, ctx, client, port)
			waitNotificationEvents(t, ctx, client, received)
		}
		checkDelivery := func() {
			t.Helper()
			events, err := harness.ReadNotificationEvents(ctx, client)
			if err != nil {
				t.Fatal(err)
			}
			counts, err := notificationDeliveryCounts(received, events)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("RGW_NOTIFY observed deliveries=%v", counts)
		}
		if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWQueue) {
			t.Fatal("expected persistent queue statistics")
		}
		samples := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWPending)
		if !samples {
			_, err := notification.Queue(ctx, gateway, selected, sample)
			if refusal := harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityRGWPending, "topic dump"); refusal.Target != "cluster" {
				t.Fatalf("sample refusal target = %q", refusal.Target)
			}
			sample = notification.Sample{}
		}
		native := map[string][]byte{}
		for _, name := range []string{"tc-persistent", "tc-unrelated", "tc-direct"} {
			native[name] = nativeTopic(t, ctx, gateway, name)
		}
		if empty := observeQueue(t, ctx, gateway, selected, sample); empty.Stats.Entries != 0 || empty.Sampled != samples || len(empty.Pending) != 0 || empty.Topic.ARN != topics["tc-persistent"] {
			t.Fatalf("persistent queue is not empty before its events: %+v", empty)
		}

		watch := startQueueWatch(t, ctx, gateway, selected, topics["tc-persistent"], 0)
		writeWhileStopped()
		waitQueueEntries(t, ctx, watch, uint64(len(queued)))
		pending := observeQueue(t, ctx, gateway, selected, sample)
		if pending.Stats.Entries != uint64(len(queued)) || pending.Sampled != samples || (samples && len(missingPending(pending, queued)) != 0) {
			t.Fatalf("missing pending events: %+v", pending)
		}
		for _, entry := range pending.Pending {
			if entry.EventName != "ObjectCreated:Put" || entry.Bucket != strings.TrimPrefix(bucket, "/") || entry.ConfigurationID != "queued" || !strings.HasPrefix(entry.Key, "queued/") {
				t.Fatalf("pending entry is not one of the selected rule's events: %+v", entry)
			}
		}
		if text := fmt.Sprintf("%+v", pending); strings.Contains(text, pushEndpoint) || strings.Contains(text, access) || strings.Contains(text, secret) {
			t.Fatal("queue snapshot exposes the push endpoint or S3 credentials")
		}
		if events, err := harness.ReadNotificationEvents(ctx, client); err != nil {
			t.Fatal(err)
		} else if err := notificationLogWhileStopped(directEvents, events, received); err != nil {
			t.Fatal(err)
		}
		// Observing neither drains nor delivers: the entries stay pending.
		again := observeQueue(t, ctx, gateway, selected, sample)
		if again.Stats.Entries != uint64(len(queued)) || again.Sampled != samples || (samples && len(missingPending(again, queued)) != 0) {
			t.Fatalf("queue observation changed the pending entries: %+v", again)
		}
		if samples {
			// topic dump writes every queued entry; the sample is the first one.
			if one := observeQueue(t, ctx, gateway, selected, notification.Sample{MaxEntries: 1}); len(one.Pending) != 1 || one.Pending[0] != again.Pending[0] || one.Stats.Entries < uint64(len(queued)) {
				t.Fatalf("sample is not the first entry of the queue: %+v", one)
			}
			if snapshot, err := notification.Queue(ctx, gateway, selected, notification.Sample{MaxEntries: len(queued), MaxBytes: 64}); err == nil || !strings.Contains(err.Error(), "topic dump reply reached the sample's byte limit") || snapshot.Sampled {
				t.Fatal("oversized sample did not produce the byte-limit refusal")
			} else if strings.Contains(err.Error(), pushEndpoint) {
				t.Fatal("refused sample error exposes the push endpoint")
			}
		}
		t.Logf("RGW_NOTIFY pending stats=%+v sampled=%d", pending.Stats, len(pending.Pending))

		unrelated := observeQueue(t, ctx, gateway, notification.Topic{Name: "tc-unrelated"}, sample)
		if unrelated.Stats.Entries != 0 || len(unrelated.Pending) != 0 || unrelated.Topic.ARN != topics["tc-unrelated"] {
			t.Fatalf("unrelated topic shares the selected queue: %+v", unrelated)
		}
		// Unit tests also exercise denied reads and malformed native output.
		for name, c := range map[string]struct {
			topic notification.Topic
			is    error
		}{
			"nonpersistent": {notification.Topic{Name: "tc-direct"}, notification.ErrNotPersistent},
			"missing":       {notification.Topic{Name: "tc-missing"}, fs.ErrNotExist},
			"other tenant":  {notification.Topic{Tenant: "tc_other", Name: "tc-persistent"}, fs.ErrNotExist},
			"invalid":       {notification.Topic{Name: "tc:persistent"}, ceph.ErrInvalidRequest},
		} {
			if snapshot, err := notification.Queue(ctx, gateway, c.topic, sample); !errors.Is(err, c.is) || snapshot.Sampled || snapshot.Stats != (notification.Stats{}) {
				t.Fatalf("%s topic observation: %+v %v", name, snapshot, err)
			} else if strings.Contains(err.Error(), pushEndpoint) {
				t.Fatalf("%s topic error exposes the push endpoint", name)
			}
		}
		canceled, cancelObservation := context.WithCancel(ctx)
		cancelObservation()
		if snapshot, err := notification.Queue(canceled, gateway, selected, sample); !errors.Is(err, context.Canceled) || snapshot.Sampled {
			t.Fatalf("canceled observation: %+v %v", snapshot, err)
		}
		for name, before := range native {
			if after := nativeTopic(t, ctx, gateway, name); !bytes.Equal(before, after) {
				t.Fatalf("queue observations changed topic %s", name)
			}
		}
		if after, _ := harness.S3FeatureRequest(t, ctx, s3, http.MethodGet, bucket+"?notification", nil, nil, http.StatusOK); !bytes.Equal(after, stored) {
			t.Fatal("queue observations changed the bucket notification configuration")
		}

		// Join the reader before stopping its container. Compare independent
		// queue samples on either side of the interruption.
		if err := watch.Stop(); err != nil {
			t.Fatal(err)
		}
		restartNotificationGateway(t, ctx, gateway, &s3)
		retained := observeQueue(t, ctx, gateway, selected, sample)
		if retained.Sampled != samples || retained.Topic != pending.Topic || retained.Stats.Entries != pending.Stats.Entries || len(retained.Pending) != len(pending.Pending) {
			t.Fatalf("pending notifications changed across gateway restart: before=%+v after=%+v", pending, retained)
		}
		for _, entry := range pending.Pending {
			if !slices.Contains(retained.Pending, entry) {
				t.Fatalf("gateway restart lost pending entry: %+v", entry)
			}
		}
		t.Logf("RGW_NOTIFY retained arn=%s owner=%s queue=%s keys=%v", retained.Topic.ARN, retained.Topic.Owner, retained.Topic.Queue, queued)

		replay := startQueueWatch(t, ctx, gateway, selected, retained.Topic.ARN, retained.Stats.Entries)
		writeAfterRestart()
		waitQueueEntries(t, ctx, replay, uint64(len(queued)))
		after := observeQueue(t, ctx, gateway, selected, sample)
		if after.Topic != pending.Topic || after.Stats.Entries != uint64(len(queued)) || after.Sampled != samples || (samples && len(missingPending(after, queued)) != 0) {
			t.Fatalf("incorrect post-restart backlog: %+v", after)
		}
		control := observeQueue(t, ctx, gateway, notification.Topic{Name: "tc-unrelated"}, sample)
		if control.Topic != unrelated.Topic || control.Stats.Entries != 0 || len(control.Pending) != 0 {
			t.Fatalf("unrelated queue changed after restart: %+v", control)
		}
		receive()
		// The receiver has logged the events; only now must they leave the
		// queue. An empty queue alone would not prove the receipt.
		waitQueueEntries(t, ctx, replay, 0)
		drained := observeQueue(t, ctx, gateway, selected, sample)
		if drained.Sampled != samples || drained.Stats.Entries != 0 || len(drained.Pending) != 0 {
			t.Fatalf("queue still pending: %+v", drained)
		}
		t.Logf("RGW_NOTIFY drained stats=%+v", drained.Stats)
		checkDelivery()
	})

	// After restart Reef can wait on an unresponsive cache watcher for
	// the initial notification and up to ten 10-second invalidations.
	// Give this single DELETE that budget without replaying the mutation.
	removal := s3
	removal.HTTP = &http.Client{Timeout: 2 * time.Minute}
	harness.S3FeatureRequest(t, ctx, removal, http.MethodDelete, bucket+"?notification", nil, nil, http.StatusOK)
	if stored, _ := harness.S3FeatureRequest(t, ctx, s3, http.MethodGet, bucket+"?notification", nil, nil, http.StatusOK); strings.Contains(string(stored), "<TopicConfiguration>") {
		t.Fatalf("notification configuration remained: %s", stored)
	}
	for name, arn := range topics {
		snsRequest(t, ctx, s3, url.Values{"Action": {"DeleteTopic"}, "TopicArn": {arn}})
		t.Logf("RGW_NOTIFY deleted topic %s", name)
	}
	harness.S3FeatureRequest(t, ctx, s3, http.MethodDelete, bucket+"/out/b", nil, nil, http.StatusNoContent)
	harness.S3FeatureRequest(t, ctx, s3, http.MethodDelete, bucket+"/queued/c", nil, nil, http.StatusNoContent)
	harness.S3FeatureRequest(t, ctx, s3, http.MethodDelete, bucket+"/queued/d", nil, nil, http.StatusNoContent)
	harness.S3FeatureRequest(t, ctx, s3, http.MethodDelete, bucket+"/queued/e", nil, nil, http.StatusNoContent)
	harness.S3FeatureRequest(t, ctx, s3, http.MethodDelete, bucket, nil, nil, http.StatusNoContent)
}

// nativeTopic returns radosgw-admin topic get of name, which holds the push
// endpoint: compare it, never log it.
func nativeTopic(t *testing.T, ctx context.Context, gateway *rgw.Gateway, name string) []byte {
	t.Helper()
	data, err := rgwAdminStep(ctx, gateway, "topic", "get", "--topic", name)
	if err != nil {
		t.Fatalf("native topic %s: %v", name, err)
	}
	return data
}

func observeQueue(t *testing.T, ctx context.Context, gateway *rgw.Gateway, topic notification.Topic, sample notification.Sample) notification.QueueSnapshot {
	t.Helper()
	snapshot, err := notification.Queue(ctx, gateway, topic, sample)
	if err != nil {
		t.Fatalf("queue of topic %s: %v", topic.Name, err)
	}
	return snapshot
}

func restartNotificationGateway(t *testing.T, ctx context.Context, g *rgw.Gateway, s3 *harness.S3HTTPClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	before, err := g.State(ctx)
	if err != nil || before == nil || !before.Running || before.StartedAt == "" {
		t.Fatalf("gateway before stop: %+v %v", before, err)
	}
	grace := 10 * time.Second
	if err := g.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	stopped, err := g.State(ctx)
	if err != nil || stopped == nil || stopped.Running || stopped.StartedAt != before.StartedAt {
		t.Fatalf("gateway after stop: %+v %v", stopped, err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := g.State(ctx)
	if err != nil || after == nil || !after.Running || after.StartedAt == "" || after.StartedAt == before.StartedAt {
		t.Fatalf("gateway after start: %+v %v", after, err)
	}
	t.Logf("RGW_NOTIFY gateway stopped and restarted %s -> %s", before.StartedAt, after.StartedAt)
	endpoint, err := g.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s3.Endpoint = endpoint
	seen, err := harness.Observe(ctx, time.Minute, 10*time.Second, time.Second, func(probe context.Context) (int, bool, error) {
		status, _, err := harness.RGWScenarioRequest(probe, *s3, http.MethodGet, "/")
		return status, err == nil && status == http.StatusOK, err
	})
	if err != nil {
		t.Fatalf("restarted gateway not ready: last HTTP status %d: %v", seen.Value, err)
	}
}

func startQueueWatch(t *testing.T, ctx context.Context, gateway *rgw.Gateway, selected notification.Topic, arn string, entries uint64) *notification.QueueWatch {
	t.Helper()
	watch, err := notification.WatchTopicQueue(ctx, gateway, ceph.WatchConfig{}, selected)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := watch.Stop(); err != nil {
			t.Errorf("queue watch: %v", err)
		}
	})
	if e := <-watch.Events(); e.Kind != ceph.WatchBaseline || e.Payload.Topic.ARN != arn || e.Payload.Stats.Entries != entries {
		t.Fatalf("unexpected queue baseline: %+v", e)
	}
	return watch
}

func waitQueueEntries(t *testing.T, ctx context.Context, w *notification.QueueWatch, want uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %d queued entries: %v", want, ctx.Err())
		case e, ok := <-w.Events():
			if !ok {
				t.Fatalf("watch ended before %d entries: %v", want, w.Stop())
			}
			if e.Err != nil {
				t.Logf("queue gap: %v", e.Err)
				continue
			}
			t.Logf("RGW_NOTIFY watch %d %s %+v", e.Sequence, e.Kind, e.Payload.Stats)
			if e.Payload.Stats.Entries == want {
				return
			}
		}
	}
}

// missingPending returns the keys of want for which the snapshot's sample has
// no ObjectCreated:Put entry.
func missingPending(snapshot notification.QueueSnapshot, want []string) []string {
	return slices.DeleteFunc(slices.Clone(want), func(key string) bool {
		return slices.ContainsFunc(snapshot.Pending, func(entry notification.PendingEntry) bool {
			return entry.Key == key && entry.EventName == "ObjectCreated:Put"
		})
	})
}

func notificationRule(id, topic, prefix string) string {
	return `<TopicConfiguration><Id>` + id + `</Id><Topic>` + topic + `</Topic>` +
		`<Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event>` +
		`<Filter><S3Key><FilterRule><Name>prefix</Name><Value>` + prefix + `</Value></FilterRule></S3Key></Filter></TopicConfiguration>`
}

func createNotificationTopic(t *testing.T, ctx context.Context, client harness.S3HTTPClient, name string, attributes [][2]string) string {
	t.Helper()
	form := url.Values{"Action": {"CreateTopic"}, "Name": {name}}
	for i, attribute := range attributes {
		form.Set("Attributes.entry."+strconv.Itoa(i+1)+".key", attribute[0])
		form.Set("Attributes.entry."+strconv.Itoa(i+1)+".value", attribute[1])
	}
	body := snsRequest(t, ctx, client, form)
	var response struct {
		ARN string `xml:"CreateTopicResult>TopicArn"`
	}
	if err := xml.Unmarshal(body, &response); err != nil || !strings.HasSuffix(response.ARN, ":"+name) {
		t.Fatalf("native topic %s ARN unavailable: %s %v", name, body, err)
	}
	t.Logf("RGW_NOTIFY topic=%s arn=%s", name, response.ARN)
	return response.ARN
}

func snsRequest(t *testing.T, ctx context.Context, client harness.S3HTTPClient, form url.Values) []byte {
	t.Helper()
	headers := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}
	body, _ := harness.S3FeatureRequest(t, ctx, client, http.MethodPost, "/", []byte(form.Encode()), headers, http.StatusOK)
	return body
}

// The receiver appends "eventName key" lines for every pushed record. Port 0
// selects a free port; a fixed port restarts the receiver at the same URL.
const notificationReceiver = `import http.server,json,sys
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body=self.rfile.read(int(self.headers.get('Content-Length','0')))
        with open('/tmp/tc-events.log','a') as events:
            for record in json.loads(body).get('Records',[]):
                events.write(record['eventName']+' '+record['s3']['object']['key']+'\n')
        self.send_response(200); self.end_headers()
    def log_message(self,*args): pass
open('/tmp/tc-events.log','a').close()
server=http.server.HTTPServer(('0.0.0.0',int(sys.argv[1])),Handler)
open('/tmp/tc-receiver.port','w').write(str(server.server_address[1]))
server.serve_forever()
`

func startNotificationReceiver(t *testing.T, ctx context.Context, client testcontainers.Container, port int) int {
	t.Helper()
	if err := client.CopyToContainer(ctx, []byte(notificationReceiver), "/tmp/tc-receiver.py", 0o644); err != nil {
		t.Fatal(err)
	}
	harness.ExecOutput(t, ctx, client, "sh", "-c", `rm -f /tmp/tc-receiver.port; nohup python3 /tmp/tc-receiver.py "$0" >/tmp/tc-receiver.out 2>&1 & echo $! > /tmp/tc-receiver.pid`, strconv.Itoa(port))
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if value, err := strconv.Atoi(harness.ExecOutput(t, ctx, client, "sh", "-c", "cat /tmp/tc-receiver.port 2>/dev/null || true")); err == nil && value > 0 {
			return value
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("notification receiver did not start", harness.ExecOutput(t, ctx, client, "sh", "-c", "cat /tmp/tc-receiver.out || true"))
	return 0
}

func stopNotificationReceiver(t *testing.T, ctx context.Context, client testcontainers.Container) {
	t.Helper()
	// The client's PID 1 does not reap children, so a stopped receiver can
	// remain a zombie; it no longer holds its socket.
	harness.ExecOutput(t, ctx, client, "sh", "-c", `set -e
pid=$(cat /tmp/tc-receiver.pid)
kill "$pid"
while [ -e /proc/$pid ]; do
    state=$(cut -d' ' -f3 /proc/$pid/stat) || { [ ! -e /proc/$pid ] && break; exit 1; }
    [ "$state" != Z ] || break
    sleep 0.1
done
rm /tmp/tc-receiver.pid`)
}

// waitNotificationEvents waits up to two minutes until the receiver in client
// has logged every event of want, and returns the logged events.
func waitNotificationEvents(t *testing.T, ctx context.Context, client testcontainers.Container, want []string) []string {
	t.Helper()
	seen, err := harness.ObserveNotificationEvents(ctx, client, want, 2*time.Minute)
	if err != nil {
		t.Fatalf("notification events %v not received: %v; last read %v", harness.MissingNotificationEvents(want, seen.Value), err, seen.Value)
	}
	data, _ := json.Marshal(seen.Value)
	t.Logf("RGW_NOTIFY events=%s after %d reads in %s", data, seen.Attempts, seen.Elapsed.Round(time.Millisecond))
	return seen.Value
}
