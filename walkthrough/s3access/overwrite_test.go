// Package s3access tests that one S3 user cannot overwrite another user's
// object on a disposable Ceph cluster.
package s3access

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestUnauthorizedOverwrite(t *testing.T) {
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
	endpoint, err := gateway.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Create two users, each with an S3 client of its own.
	newUser := func(id string) (*rgw.User, *s3.Client) {
		user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		accessKey, secretKey, err := user.CreationKey().Credentials()
		if err != nil {
			t.Fatal(err)
		}
		return user, s3.New(s3.Options{
			BaseEndpoint: aws.String(endpoint),
			Region:       gateway.Region,
			Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
			UsePathStyle: true, // bucket names have no DNS entries here
		})
	}
	ownerUser, owner := newUser("owner")
	_, other := newUser("other")

	// The owner stores an object in a private bucket, the default for a new one.
	bucket, key := "invoices", "2027/42.txt"
	original := []byte("invoice 42: three disks, paid\n")
	if _, err := owner.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(original),
	}); err != nil {
		t.Fatal(err)
	}
	// Remember which bucket this is. A bucket that is deleted and recreated
	// under the same name has another identity.
	before, err := ownerUser.BucketStats(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}

	// The same length as the original, so a byte count cannot tell them apart.
	forged := []byte("invoice 42: three disks, owed\n")

	// Show that the other user's credentials work. Otherwise a broken client
	// would look like a denied one.
	if _, err := other.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("scratch")}); err != nil {
		t.Fatal(err)
	}
	if _, err := other.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String("scratch"),
		Key:    aws.String(key),
		Body:   bytes.NewReader(forged),
	}); err != nil {
		t.Fatal(err)
	}

	// ---- Your application code goes here. ----
	// Replace this call with the code you want to test. Give it the other
	// user's credentials and the owner's bucket and key.
	_, err = other.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(forged),
	})
	// ------------------------------------------

	// Only the gateway's refusal counts. A timeout or another S3 error says
	// nothing about permissions.
	if err == nil {
		t.Fatal("the other user overwrote the owner's object")
	}
	var refusal smithy.APIError
	if !errors.As(err, &refusal) || refusal.ErrorCode() != "AccessDenied" {
		t.Fatalf("want AccessDenied, got: %v", err)
	}
	t.Log("the gateway refused the overwrite: AccessDenied")

	// Read the object back as its owner and compare every byte.
	object, err := owner.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer object.Body.Close()
	content, err := io.ReadAll(object.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, original) {
		t.Fatalf("the object changed: got %q, want %q", content, original)
	}
	t.Log("the owner still reads the original bytes")

	// Ask Ceph, not the S3 client, whether this is still the same bucket and
	// holds that one object and nothing else.
	want := expect.BucketAccounting{
		Baseline:  before.Identity,
		Category:  rgw.BucketCategoryObjects,
		Objects:   1,
		SizeBytes: uint64(len(original)),
	}
	// Ceph updates these counters asynchronously, so read until they match.
	deadline := time.Now().Add(time.Minute)
	for {
		stats, err := ownerUser.BucketStats(ctx, bucket)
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
