//go:build all || (integration && features)

package rgw_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

const receiptBucket = "tc-versioned"

type versionFixture struct {
	cluster        *ceph.Container
	gateway        *rgw.Gateway
	client         harness.S3HTTPClient
	control        testcontainers.Container
	bucket         rgwBucketStats
	data, index    string
	nativeManifest bool
}

func testRGWVersionReceipt(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cfg := ceph.ClusterConfig{}.WithMonitorCount(1).WithManagerCount(1).WithOSDCount(1).WithPoolDefaults(1, 1)
	cluster, err := ceph.Run(ctx, image, append(opts, ceph.WithClusterConfig(cfg))...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	control, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"rgw_gc_obj_min_wait": "45", "rgw_gc_processor_period": "10"} {
		change, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "client.admin", Name: name, Value: value})
		if change != nil {
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
				defer stop()
				if err := change.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	g, err := rgw.Start(ctx, cluster, rgw.Config{})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := g.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f := versionFixture{
		nativeManifest: harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWObjectManifest),
		cluster:        cluster, gateway: g, control: control,
		client: harness.S3HTTPClient{Endpoint: endpoint, Region: g.Region,
			AccessKey: g.AccessKey, SecretKey: g.SecretKey, HTTP: &http.Client{Timeout: time.Minute}},
	}
	f.request(t, ctx, "PUT", "", nil, nil, 200)
	f.request(t, ctx, "PUT", "?versioning", []byte("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"), nil, 200)
	f.bucket = f.stats(t, ctx, receiptBucket)
	a := bytes.Repeat([]byte{1}, 6<<20)
	old := f.put(t, ctx, "alpha", a)
	pools, err := harness.ObserveCluster(cluster).Pools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, pool := range pools {
		switch {
		case strings.HasSuffix(pool.Name, ".rgw.buckets.data"):
			f.data = pool.Name
		case strings.HasSuffix(pool.Name, ".rgw.buckets.index"):
			f.index = pool.Name
		}
	}
	if f.data == "" || f.index == "" {
		t.Fatal("missing default placement pools")
	}
	first := f.capture(t, ctx, "alpha", old, a)
	b := bytes.Repeat([]byte{2}, 6<<20)
	other := f.put(t, ctx, "beta", b)
	c := bytes.Repeat([]byte{3}, 6<<20)
	current := f.put(t, ctx, "alpha", c)
	tiny := make([]byte, 101)
	small := f.put(t, ctx, "tiny", tiny)
	prior := f.capture(t, ctx, "alpha", old, a)
	if !slices.Equal(first.Objects, prior.Objects) || first.Shard != prior.Shard || old == current {
		t.Fatal("overwrite changed prior placement or reused its version")
	}
	unrelated := f.capture(t, ctx, "beta", other, b)
	f.capture(t, ctx, "alpha", current, c)
	f.capture(t, ctx, "tiny", small, tiny)
	f.request(t, ctx, "PUT", "-control", nil, nil, 200)
	controlID := f.stats(t, ctx, receiptBucket+"-control").ID
	for _, wrong := range []struct{ bucket, key string }{{f.bucket.ID, "beta"}, {controlID, "alpha"}} {
		if _, err := f.manifest(ctx, wrong.bucket, wrong.key, old); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("wrong manifest selector: expected ENOENT, got %v", err)
		}
	}
	// A short-option prefix in a missing version must reach RGW.
	if _, err := f.manifest(ctx, f.bucket.ID, "alpha", "-k"+strings.Repeat("A", 29)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing version with short-option prefix: expected ENOENT, got %v", err)
	}
	f.naturalGC(t, ctx, unrelated)
}

func (f versionFixture) request(t *testing.T, ctx context.Context, method, path string, body []byte, headers http.Header, status int) harness.RGWBackendResponse {
	t.Helper()
	r := harness.RGWBackendSigned(t, ctx, f.client, "s3", method, "/"+receiptBucket+path, body, headers)
	harness.RGWBackendRequire(t, r, status)
	return r
}

func (f versionFixture) put(t *testing.T, ctx context.Context, key string, data []byte) string {
	return f.request(t, ctx, "PUT", "/"+key, data, nil, 200).Headers.Get("X-Amz-Version-Id")
}

func (f versionFixture) stats(t *testing.T, ctx context.Context, name string) rgwBucketStats {
	t.Helper()
	out, err := f.gateway.Admin(ctx, "bucket", "stats", "--bucket", name)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := parseRGWBucketStats(out)
	if err != nil || stats.Bucket != name || stats.NumShards < 1 || stats.NumShards > 32 {
		t.Fatalf("invalid bucket or unsupported index layout: %v", err)
	}
	return stats
}

func (f versionFixture) manifest(ctx context.Context, id, key, version string) ([]byte, error) {
	verb := "manifest"
	if !f.nativeManifest {
		verb = "stat"
	}
	return f.gateway.Admin(ctx, "object", verb, "--bucket", receiptBucket, "--bucket-id", id, "--object", key, "--object-version", version)
}

func (r versionReceipt) path() string {
	return "/" + r.Key + "?versionId=" + url.QueryEscape(r.Version)
}

func (f versionFixture) verify(t *testing.T, ctx context.Context, r versionReceipt, data []byte) {
	if !bytes.Equal(f.request(t, ctx, "GET", r.path(), nil, nil, 200).Body, data) {
		t.Fatalf("version readback differs for %s", r.Key)
	}
}

// Only the fixed fixture keys and generated IDs appear in these line-based
// listings. Keep NULs and the binary instance prefix intact.
func (f versionFixture) list(t *testing.T, ctx context.Context, pool string, args ...string) []string {
	t.Helper()
	r, err := f.cluster.RunNativeCommand(ctx, f.control, ceph.NativeCommand{
		Argv: append([]string{"rados", "-p", pool}, args...), Timeout: 30 * time.Second,
		MaxStdout: 64 << 10, MaxStderr: 4 << 10, Label: "RADOS receipt listing",
	})
	if err != nil || r.ExitCode != 0 || !r.Complete() || ctx.Err() != nil {
		t.Fatalf("rados %s: exit %d, complete %t, error %v, context %v", args[0], r.ExitCode, r.Complete(), err, ctx.Err())
	}
	if len(r.Stdout) == 0 {
		return nil
	}
	lines, ok := strings.CutSuffix(string(r.Stdout), "\n")
	if !ok {
		t.Fatal("partial RADOS listing")
	}
	return strings.Split(lines, "\n")
}

func (f versionFixture) inventory(t *testing.T, ctx context.Context) rawSet {
	set := rawSet{}
	for _, oid := range f.list(t, ctx, f.data, "ls") {
		set[rawIdentity{f.data, oid, ""}] = true
	}
	return set
}

func (f versionFixture) capture(t *testing.T, ctx context.Context, key, version string, data []byte) versionReceipt {
	t.Helper()
	if version == "" || version == "null" || f.stats(t, ctx, receiptBucket) != f.bucket {
		t.Fatal("missing version or changed bucket")
	}
	r := versionReceipt{Bucket: f.bucket, Key: key, Version: version}
	f.verify(t, ctx, r, data)
	out, err := f.manifest(ctx, r.Bucket.ID, key, version)
	if err != nil {
		t.Fatalf("read version metadata for %s (native manifest %t): %v", key, f.nativeManifest, err)
	}
	if f.nativeManifest {
		r.Objects, err = parseVersionManifest(out, f.data, int64(len(data)))
	} else {
		list, listErr := f.gateway.Admin(ctx, "bucket", "radoslist", "--bucket", receiptBucket, "--rgw-obj-fs", "|")
		if listErr != nil {
			t.Fatalf("bucket radoslist: %v", listErr)
		}
		r.Objects, err = parseLegacyVersion(out, list, r, f.data, int64(len(data)), func(oid string) (int64, error) {
			return parseRADOSStatSize(strings.Join(f.list(t, ctx, f.data, "stat", oid), "\n"))
		})
	}
	if err != nil {
		t.Fatalf("%s: %v", key, err)
	}
	if len(data) > 4<<20 && len(r.Objects) < 2 {
		t.Fatal("striped control required")
	}
	shards := map[string][]string{}
	for i := 0; i < r.Bucket.NumShards; i++ {
		oid := fmt.Sprintf(".dir.%s.%d", r.Bucket.ID, i)
		shards[oid] = f.list(t, ctx, f.index, "listomapkeys", oid)
	}
	r.Shard, err = rgwIndexShardOf(shards, r.Bucket.ID, r.indexKey())
	if err != nil {
		t.Fatal(err)
	}
	if f.inventory(t, ctx).matches(r.Objects) != len(r.Objects) || f.stats(t, ctx, receiptBucket) != r.Bucket {
		t.Fatal("missing raw object or changed bucket")
	}
	t.Logf("%s: verified version, index shard %s and %d raw objects", key, r.Shard, len(r.Objects))
	return r
}

func (f versionFixture) multipart(t *testing.T, ctx context.Context, data []byte) versionReceipt {
	start := f.request(t, ctx, "POST", "/source?uploads", nil, nil, 200)
	var upload struct {
		ID string `xml:"UploadId"`
	}
	if xml.Unmarshal(start.Body, &upload) != nil || upload.ID == "" {
		t.Fatal("missing upload ID")
	}
	path := "/source?uploadId=" + url.QueryEscape(upload.ID)
	complete := "<CompleteMultipartUpload>"
	for i, part := range [][]byte{data[:6<<20], data[6<<20:]} {
		reply := f.request(t, ctx, "PUT", fmt.Sprintf("%s&partNumber=%d", path, i+1), part, nil, 200)
		complete += fmt.Sprintf("<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, reply.Headers.Get("ETag"))
	}
	done := f.request(t, ctx, "POST", path, []byte(complete+"</CompleteMultipartUpload>"), nil, 200)
	return f.capture(t, ctx, "source", done.Headers.Get("X-Amz-Version-Id"), data)
}

func (f versionFixture) sample(t *testing.T, ctx context.Context) versionSample {
	out, err := f.gateway.Admin(ctx, "gc", "list", "--include-all")
	if err != nil {
		t.Fatal(err)
	}
	queued, err := parseDeferred(out)
	if err != nil {
		t.Fatal(err)
	}
	present := f.inventory(t, ctx)
	if f.stats(t, ctx, receiptBucket) != f.bucket || ctx.Err() != nil {
		t.Fatal("bucket changed or sampling deadline expired")
	}
	return versionSample{queued, present}
}

func (f versionFixture) naturalGC(t *testing.T, parent context.Context, unrelated versionReceipt) {
	data := bytes.Repeat([]byte{4}, 11<<20)
	source := f.multipart(t, parent, data)
	copied := f.request(t, parent, "PUT", "/copy", nil, http.Header{"X-Amz-Copy-Source": {"/" + receiptBucket + source.path()}}, 200)
	version := copied.Headers.Get("X-Amz-Version-Id")
	if version == "" {
		// This destination has exactly one writer and no previous version.
		version = f.request(t, parent, "HEAD", "/copy", nil, nil, 200).Headers.Get("X-Amz-Version-Id")
	}
	survivor := f.capture(t, parent, "copy", version, data)
	shared := source.Objects[1:]
	var references = rawSet{}
	for _, obj := range append(slices.Clone(source.Objects), survivor.Objects...) {
		references[obj.rawIdentity] = true
	}
	if references.matches(unrelated.Objects) != 0 {
		t.Fatal("unrelated version shares a raw object")
	}
	if source.Objects[0].Size != 0 || source.Objects[0].rawIdentity == survivor.Objects[0].rawIdentity || !slices.Equal(shared, survivor.Objects[1:]) {
		t.Fatal("expected separate heads with identical shared stripes")
	}
	before := f.sample(t, parent)
	for _, r := range []versionReceipt{source, survivor, unrelated} {
		if before.queued.matches(r.Objects) != 0 || before.present.matches(r.Objects) != len(r.Objects) {
			t.Fatal("invalid pre-delete state")
		}
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	start := time.Now()
	for _, r := range []versionReceipt{source, unrelated} {
		f.request(t, ctx, "DELETE", r.path(), nil, nil, 204)
		f.request(t, ctx, "GET", r.path(), nil, nil, 404)
		t.Logf("%s: DELETE 204, version GET 404", r.Key)
	}
	for attempt := 0; ; attempt++ {
		sample := f.sample(t, ctx)
		t.Logf("after %s: queued/present source=%d/%d copy=%d/%d unrelated=%d/%d", time.Since(start).Round(time.Second),
			sample.queued.matches(source.Objects), sample.present.matches(source.Objects),
			sample.queued.matches(survivor.Objects), sample.present.matches(survivor.Objects),
			sample.queued.matches(unrelated.Objects), sample.present.matches(unrelated.Objects))
		if sample.present.matches(survivor.Objects) != len(survivor.Objects) {
			t.Fatal("surviving copy lost a raw object")
		}
		if attempt == 0 {
			tails := unrelated.Objects[1:]
			if sample.queued.matches(shared) != len(shared) || sample.queued.matches(tails) != len(tails) || sample.present.matches(tails) != len(tails) {
				t.Fatal("missing deferred work or surviving references")
			}
		} else if sample.drained(source, survivor, unrelated) {
			f.verify(t, ctx, survivor, data)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Second):
		}
	}
}
