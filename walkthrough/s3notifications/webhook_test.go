// Package s3notifications tests that an S3 event survives a webhook outage on
// a disposable Ceph cluster.
package s3notifications

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestWebhookOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	type event struct{ Name, Bucket, Key string }
	var mu sync.Mutex
	var handled []event

	// ---- Your application code goes here. ----
	// Replace this handler with your webhook. Below, replace the look into
	// handled with a check of what your webhook stored. RGW can deliver an event
	// more than once, so handling the same event again must do no harm.
	webhook := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Records []struct {
				EventName string
				S3        struct {
					Bucket struct{ Name string }
					Object struct{ Key string }
				}
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, record := range body.Records {
			handled = append(handled, event{record.EventName, record.S3.Bucket.Name, record.S3.Object.Key})
		}
	})
	// ------------------------------------------

	// Serve the webhook from this test. While it is offline, every request gets
	// an error and never reaches the handler. The server keeps its address.
	var online atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !online.Load() {
			http.Error(w, "webhook is offline", http.StatusServiceUnavailable)
			return
		}
		webhook.ServeHTTP(w, r)
	}))
	defer server.Close()
	port := server.Listener.Addr().(*net.TCPAddr).Port

	// Start a Ceph cluster, then an S3 gateway that can reach the test's port.
	cluster, err := ceph.Run(ctx, image)
	// Register cleanup before checking the error: a failed start can leave
	// containers behind. It removes the gateway too.
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := rgw.Start(ctx, cluster, rgw.Config{}, testcontainers.WithHostPortAccess(port))
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	signer := credentials.NewStaticCredentialsProvider(gateway.AccessKey, gateway.SecretKey, "")
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       gateway.Region,
		Credentials:  signer,
		UsePathStyle: true, // bucket names have no DNS entries here
	})

	// Create a persistent topic: RGW stores its events and retries them until
	// the webhook answers with success. RGW serves the SNS API for topics.
	topics := sns.New(sns.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       gateway.Region,
		Credentials:  signer,
	})
	topic, err := topics.CreateTopic(ctx, &sns.CreateTopicInput{
		Name: aws.String("uploads"),
		Attributes: map[string]string{
			"push-endpoint":        fmt.Sprintf("http://%s:%d", testcontainers.HostInternal, port),
			"persistent":           "true",
			"retry_sleep_duration": "1", // seconds
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Send an event to the topic for each object created in the bucket.
	bucket, rule := "invoices", "created"
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
		Bucket: aws.String(bucket),
		NotificationConfiguration: &types.NotificationConfiguration{
			TopicConfigurations: []types.TopicConfiguration{{
				Id:       aws.String(rule),
				TopicArn: topic.TopicArn,
				Events:   []types.Event{"s3:ObjectCreated:*"},
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// readQueue asks RGW which events of the topic still wait for delivery.
	readQueue := func() notification.QueueSnapshot {
		t.Helper()
		queue, err := notification.Queue(ctx, gateway,
			notification.Topic{Name: "uploads"}, notification.Sample{MaxEntries: 10})
		if err != nil {
			t.Fatal(err) // an unreadable queue is not an empty one
		}
		return queue
	}
	before := readQueue()
	if before.Stats.Entries != 0 {
		t.Fatalf("the queue starts with %d events", before.Stats.Entries)
	}

	// Upload while the webhook is offline. The upload succeeds anyway.
	key := "2027/" + rand.Text() + ".txt"
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   strings.NewReader("invoice 42: three disks, paid\n"),
	}); err != nil {
		t.Fatal(err)
	}

	// Find the event in RGW's queue.
	want := expect.PendingNotifications{
		Baseline: before.Topic,
		Events: []expect.PendingEvent{{
			Bucket: bucket, ConfigurationID: rule, EventName: "ObjectCreated:Put", Key: key,
		}},
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Second) {
		result, err := want.Evaluate(readQueue())
		if err != nil {
			t.Fatal(err)
		}
		if result.Matched {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(result)
		}
	}
	t.Log("webhook offline: the upload succeeded and RGW holds its event")

	// Bring the webhook back and wait for the event. Do not upload again.
	online.Store(true)
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Second) {
		mu.Lock()
		found := slices.Contains(handled, event{"ObjectCreated:Put", bucket, key})
		mu.Unlock()
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the webhook did not handle the event, and RGW still holds %d events", readQueue().Stats.Entries)
		}
	}
	t.Log("webhook online: the handler has the event")

	// Check that RGW has nothing left to deliver. This alone would not prove
	// the delivery: events also leave the queue when they expire or run out of
	// retries.
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Second) {
		queue := readQueue()
		if queue.Topic != before.Topic {
			t.Fatalf("the topic changed: %+v", queue.Topic)
		}
		if queue.Stats.Entries == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d events are still in the queue", queue.Stats.Entries)
		}
	}
	t.Log("RGW's queue is empty again")
}
