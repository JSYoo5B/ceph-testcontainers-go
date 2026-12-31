// Package s3 tests an S3 upload against a disposable Ceph cluster.
package s3

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestUpload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	// Start a Ceph cluster with an S3 gateway.
	cluster, err := rgw.Run(ctx, image)
	// Register cleanup before checking the error: a failed start can leave
	// containers behind.
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	gateways, err := rgw.Gateways(ctx, cluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	gateway := gateways[0]

	// Create the user that the application signs in as.
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app"})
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
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       gateway.Region,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		UsePathStyle: true, // bucket names have no DNS entries here
	})

	// Create the bucket and remember which one it is. A bucket that is deleted
	// and recreated under the same name has another identity.
	bucket := "invoices"
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	before, err := user.BucketStats(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte("invoice 42: three disks, paid\n")

	// ---- Your application code goes here. ----
	// Replace this call with the code you want to test. Give it the endpoint,
	// region and credentials above.
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("2027/42.txt"),
		Body:   bytes.NewReader(payload),
	})
	// ------------------------------------------
	if err != nil {
		t.Fatal(err)
	}

	// Ask Ceph, not the S3 client, what the bucket holds now. This checks the
	// number of objects and their total size. It cannot tell whether the bytes
	// are the right ones: read the object back when the content matters.
	want := expect.BucketAccounting{
		Baseline:  before.Identity,
		Category:  rgw.BucketCategoryObjects,
		Objects:   1,
		SizeBytes: uint64(len(payload)),
	}
	// Ceph updates these counters asynchronously, so read until they match.
	deadline := time.Now().Add(time.Minute)
	for {
		stats, err := user.BucketStats(ctx, bucket)
		if err != nil {
			t.Fatal(err)
		}
		result, err := want.Evaluate(stats)
		if err != nil {
			t.Fatal(err)
		}
		if result.Matched {
			t.Logf("Ceph reports %d object, %d bytes in bucket %q", want.Objects, want.SizeBytes, bucket)
			return
		}
		if result.Observed != want.Baseline {
			t.Fatal(result) // another bucket: waiting cannot help
		}
		if time.Now().After(deadline) {
			t.Fatal(result)
		}
		time.Sleep(time.Second)
	}
}
