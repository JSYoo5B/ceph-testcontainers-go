package rgw_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
	tc "github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

type eventBroker struct {
	tc.Container
	kind, endpoint, management, password string
}

func startBroker(t *testing.T, ctx context.Context, c *ceph.Container, host bool, kind string) eventBroker {
	b := eventBroker{kind: kind}
	var opts []tc.ContainerCustomizer
	if !host {
		opts = append(opts, network.WithNetworkName([]string{kind}, harness.StaticFacts(c).NetworkName))
	}
	image := "apache/kafka:4.4.0"
	if kind == "kafka" {
		addr := "kafka:9092"
		if host {
			local, binding := servicePort(t, "9092")
			addr = local
			opts = append(opts, tc.WithExposedPorts("9092/tcp"), binding)
		}
		b.endpoint = "kafka://" + addr
		opts = append(opts, tc.WithEnv(map[string]string{
			"KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
			"KAFKA_LISTENERS":                      "PLAINTEXT://:9092,CONTROLLER://:9093,LOCAL://:9094",
			"KAFKA_ADVERTISED_LISTENERS":           "PLAINTEXT://" + addr + ",LOCAL://localhost:9094",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT",
			"KAFKA_CONTROLLER_LISTENER_NAMES":      "CONTROLLER", "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
			"KAFKA_INTER_BROKER_LISTENER_NAME": "LOCAL", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_NUM_PARTITIONS": "1",
		}), tc.WithWaitStrategy(wait.ForLog("Kafka Server started")))
	} else {
		image = "rabbitmq:4.4.2-management-alpine"
		addr := "rabbit:5672"
		if host {
			local, binding := servicePort(t, "5672")
			addr = local
			opts = append(opts, tc.WithExposedPorts("5672/tcp"), binding)
		}
		local, binding := servicePort(t, "15672")
		b.management = "http://" + local + "/api/"
		b.password = rand.Text()
		// A trailing slash selects an empty vhost. Omit the path to use the default vhost.
		b.endpoint = "amqp://tester:" + b.password + "@" + addr
		opts = append(opts, tc.WithExposedPorts("15672/tcp"), binding, tc.WithEnv(map[string]string{"RABBITMQ_DEFAULT_USER": "tester", "RABBITMQ_DEFAULT_PASS": b.password}), tc.WithWaitStrategy(wait.ForHTTP("/api/overview").WithPort("15672/tcp").WithBasicAuth("tester", b.password)))
	}
	ctr, err := tc.Run(ctx, image, opts...)
	b.Container = ctr
	cleanupService(t, ctr, b.password)
	if err != nil {
		t.Fatalf("start %s broker: %s", kind, serviceDiagnostic(err.Error(), b.password))
	}
	return b
}

func (b eventBroker) rabbit(ctx context.Context, method, path, body string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, b.management+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth("tester", b.password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("RabbitMQ %s: %s", path, serviceDiagnostic(err.Error(), b.password))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("RabbitMQ %s: HTTP %d", path, resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func (b eventBroker) kafka(ctx context.Context, tool, topic string, args ...string) ([]byte, error) {
	cmd := []string{"/opt/kafka/bin/kafka-" + tool + ".sh", "--bootstrap-server", "localhost:9094", "--topic", topic}
	code, out, err := b.Exec(ctx, append(cmd, args...), tcexec.Multiplexed())
	if err != nil {
		return nil, fmt.Errorf("Kafka %s: %w", tool, err)
	}
	data, err := io.ReadAll(out)
	if err != nil {
		return nil, fmt.Errorf("read Kafka %s output: %w", tool, err)
	}
	if code != 0 {
		return nil, fmt.Errorf("Kafka %s exit %d: %.2048s", tool, code, data)
	}
	return data, nil
}

func (b eventBroker) topicForm(name string, persistent bool) url.Values {
	form := url.Values{"Name": {name}, "Attributes.entry.1.key": {"push-endpoint"}, "Attributes.entry.1.value": {b.endpoint}, "Attributes.entry.2.key": {"persistent"}, "Attributes.entry.2.value": {"false"}}
	if persistent {
		form.Set("Attributes.entry.2.value", "true")
		form.Set("Attributes.entry.3.key", "retry_sleep_duration")
		form.Set("Attributes.entry.3.value", "1")
	}
	if b.kind == "rabbit" {
		form.Set("Attributes.entry.4.key", "amqp-exchange")
		form.Set("Attributes.entry.4.value", "amq.direct")
	}
	return form
}

const topicTransportMessage = "Topic contains secrets that must be transmitted over a secure transport"

// A gateway serves only this test. Count the specific diagnostic before
// and after CreateTopic so an earlier refusal cannot explain this request.
func transportRefusals(lines []string) int {
	count := 0
	for _, line := range lines {
		if strings.HasSuffix(line, "endpoint validation error: sending secrets over insecure transport") ||
			strings.HasSuffix(line, "endpoint validation error: sending password over insecure transport") {
			count++
		}
	}
	return count
}

func topicTransportRefused(body []byte, code string, detailed bool, newRefusals int) bool {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	decode := func(response any) bool {
		return decoder.Decode(response) == nil && len(bytes.TrimSpace(body[decoder.InputOffset():])) == 0
	}
	type topicError struct {
		Code    []string
		Message []string
	}
	if detailed {
		var response struct {
			XMLName xml.Name `xml:"ErrorResponse"`
			Error   []topicError
		}
		if !decode(&response) || len(response.Error) != 1 {
			return false
		}
		e := response.Error[0]
		return slices.Equal(e.Code, []string{code}) && slices.Equal(e.Message, []string{topicTransportMessage})
	}
	var response struct {
		XMLName xml.Name `xml:"Error"`
		topicError
	}
	return newRefusals == 1 && decode(&response) && slices.Equal(response.Code, []string{code}) &&
		(len(response.Message) == 0 || slices.Equal(response.Message, []string{""}))
}

func (b eventBroker) requireTransportRefusal(t *testing.T, ctx context.Context, c *ceph.Container, g *rgw.Gateway, s harness.S3HTTPClient) {
	t.Helper()
	code := "InvalidArgument"
	if !harness.CapabilitySupported(t, ctx, c, harness.CapabilityRGWTopicInvalidArgument) {
		code = "InvalidInput"
	}
	detailed := harness.CapabilitySupported(t, ctx, c, harness.CapabilityRGWTopicTransportMessage)
	before := 0
	if !detailed {
		before = transportRefusals(harness.ContainerLogLines(t, ctx, g))
	}
	body := serviceAction(t, ctx, s, "s3", "CreateTopic", b.topicForm("rabbit-direct", false), http.StatusBadRequest)
	// The daemon log may arrive after the HTTP response.
	fresh := 0
	if !detailed {
		wait, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		for {
			fresh = transportRefusals(harness.ContainerLogLines(t, wait, g)) - before
			if fresh != 0 || wait.Err() != nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	if !topicTransportRefused(body, code, detailed, fresh) {
		t.Fatalf("CreateTopic: HTTP 400 (%d bytes), expected %s for cleartext credentials (response detail required=%t, new transport refusals=%d)", len(body), code, detailed, fresh)
	}
	t.Logf("CreateTopic: HTTP 400 %s (%d bytes), secure transport reason in response=%t, new log refusals checked=%d", code, len(body), detailed, fresh)
}

func (b eventBroker) topic(t *testing.T, ctx context.Context, s harness.S3HTTPClient, name string, persistent bool) string {
	body := serviceAction(t, ctx, s, "s3", "CreateTopic", b.topicForm(name, persistent), http.StatusOK)
	var result struct {
		ARN string `xml:"CreateTopicResult>TopicArn"`
	}
	if xml.Unmarshal(body, &result) != nil || !strings.HasSuffix(result.ARN, ":"+name) {
		t.Fatal("expected topic ARN")
	}
	return result.ARN
}

func (b eventBroker) messages(ctx context.Context, name string) ([]string, error) {
	var messages []string
	if b.kind == "kafka" {
		data, err := b.kafka(ctx, "console-consumer", name, "--partition", "0", "--offset", "earliest", "--timeout-ms", "3000")
		if err != nil {
			return nil, err
		}
		for line := range strings.SplitSeq(string(data), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "{") {
				messages = append(messages, line)
			}
		}
	} else {
		data, err := b.rabbit(ctx, "POST", "queues/%2F/"+name+"/get", `{"count":100,"ackmode":"ack_requeue_false","encoding":"auto"}`)
		if err != nil {
			return nil, err
		}
		var records []struct{ Payload string }
		if err := json.Unmarshal(data, &records); err != nil {
			return nil, fmt.Errorf("decode RabbitMQ deliveries: %w", err)
		}
		for _, record := range records {
			messages = append(messages, record.Payload)
		}
	}
	return messages, nil
}

func (b eventBroker) requireEvents(t *testing.T, ctx context.Context, name string, want ...string) {
	t.Helper()
	seen := map[string]bool{}
	deadline, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
waitForEvents:
	for {
		messages, err := b.messages(deadline, name)
		if deadline.Err() != nil {
			break
		}
		if err != nil {
			t.Fatalf("%s: read events: %v, saw %v", name, err, seen)
		}
		for _, message := range messages {
			var event struct {
				Records []struct {
					EventName string
					S3        struct {
						Bucket struct{ Name string }
						Object struct{ Key string }
					}
				}
			}
			if json.Unmarshal([]byte(message), &event) != nil || len(event.Records) == 0 {
				t.Fatal("decode notification")
			}
			for _, r := range event.Records {
				key, err := url.QueryUnescape(r.S3.Object.Key)
				if err != nil || r.S3.Bucket.Name != name || !strings.HasPrefix(key, "in/") {
					t.Fatal("unexpected notification bucket or key")
				}
				if name == b.kind+"-direct" && key == "in/outage" {
					t.Fatal("direct outage event reached consumer")
				}
				seen[r.EventName+" "+key] = true
			}
		}
		complete := true
		for _, e := range want {
			complete = complete && seen[e]
		}
		if complete {
			return
		}
		select {
		case <-deadline.Done():
			break waitForEvents
		case <-time.After(time.Second):
		}
	}
	t.Fatalf("%s: missing expected events, saw %v, want %v: %v", name, seen, want, deadline.Err())
}

func brokerQueue(t *testing.T, ctx context.Context, g *rgw.Gateway, name string, want uint64) {
	last := "unavailable"
	_, err := harness.Observe(ctx, time.Minute, 10*time.Second, time.Second, func(probe context.Context) (uint64, bool, error) {
		q, err := notification.Queue(probe, g, notification.Topic{Name: name}, notification.Sample{})
		if err == nil {
			last = fmt.Sprint(q.Stats.Entries)
		}
		return q.Stats.Entries, err == nil && q.Stats.Entries == want, err
	})
	if err != nil {
		t.Fatalf("%s: expected %d queue entries, last count %s: %v", name, want, last, err)
	}
}

func testBrokerNotifications(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	c := serviceCluster(t, host)
	g, s := serviceGateway(t, ctx, c)
	for _, kind := range []string{"kafka", "rabbit"} {
		t.Run(kind, func(t *testing.T) {
			b := startBroker(t, ctx, c, host, kind)
			if kind == "rabbit" {
				b.requireTransportRefusal(t, ctx, c, g, s)
				if !harness.CapabilitySupported(t, ctx, c, harness.CapabilityRGWNotificationCleartext) {
					t.Log("RabbitMQ delivery requires opting in to endpoint credentials over HTTP, which this gateway does not support")
					return
				}
				serviceSetting(t, ctx, c, "rgw_allow_notification_secrets_in_cleartext", "true")
				restartNotificationGateway(t, ctx, g, &s)
			}
			for _, mode := range []string{"direct", "persistent"} {
				name := kind + "-" + mode
				if kind == "rabbit" {
					if _, err := b.rabbit(ctx, "PUT", "queues/%2F/"+name, `{"durable":true,"auto_delete":false,"arguments":{}}`); err != nil {
						t.Fatal(err)
					}
					if _, err := b.rabbit(ctx, "POST", "bindings/%2F/e/amq.direct/q/"+name, `{"routing_key":"`+name+`","arguments":{}}`); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err := b.kafka(ctx, "topics", name, "--create", "--partitions", "1", "--replication-factor", "1"); err != nil {
						t.Fatal(err)
					}
				}
				arn := b.topic(t, ctx, s, name, mode == "persistent")
				bucket := "/" + name
				s.Request(t, ctx, "PUT", bucket, nil, 200)
				config := "<NotificationConfiguration>" + notificationRule(mode, arn, "in/") + "</NotificationConfiguration>"
				harness.S3FeatureRequest(t, ctx, s, "PUT", bucket+"?notification", []byte(config), nil, 200)
				s.Request(t, ctx, "PUT", bucket+"/in/a", []byte("data"), 200)
				s.Request(t, ctx, "PUT", bucket+"/out/b", nil, 200)
				s.Request(t, ctx, "DELETE", bucket+"/in/a", nil, 204)
				b.requireEvents(t, ctx, name, "ObjectCreated:Put in/a", "ObjectRemoved:Delete in/a")
				if mode == "persistent" {
					brokerQueue(t, ctx, g, name, 0)
				}
			}
			b.outage(t, ctx, g, s)
		})
	}
}

// brokerOutageWriteTimeout exceeds one full TCP connection attempt. After the
// broker's container stops, its address can stop answering without a refusal.
// The gateway connects to an AMQP broker without a timeout, so a direct write
// waits until Linux gives up on the SYN, about 130 seconds by default.
const brokerOutageWriteTimeout = 4 * time.Minute

func (b eventBroker) outage(t *testing.T, ctx context.Context, g *rgw.Gateway, s harness.S3HTTPClient) {
	direct, persistent := b.kind+"-direct", b.kind+"-persistent"
	if err := b.Stop(ctx, nil); err != nil {
		t.Fatalf("stop broker: %s", serviceDiagnostic(err.Error(), b.password))
	}
	patient := *s.HTTP
	patient.Timeout = brokerOutageWriteTimeout
	s.HTTP = &patient
	payload := []byte("stored during outage")
	for _, name := range []string{direct, persistent} {
		path := "/" + name + "/in/outage"
		started := time.Now()
		s.Request(t, ctx, "PUT", path, payload, 200)
		t.Logf("%s: PUT during the outage took %s", name, time.Since(started).Round(time.Millisecond))
		if !bytes.Equal(s.Request(t, ctx, "GET", path, nil, 200), payload) {
			t.Fatal("wrong object contents during outage")
		}
	}
	brokerQueue(t, ctx, g, persistent, 1)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("restart broker: %s", serviceDiagnostic(err.Error(), b.password))
	}
	b.requireEvents(t, ctx, persistent, "ObjectCreated:Put in/outage")
	brokerQueue(t, ctx, g, persistent, 0)
	s.Request(t, ctx, "PUT", "/"+direct+"/in/recovered", payload, 200)
	b.requireEvents(t, ctx, direct, "ObjectCreated:Put in/recovered")
}
