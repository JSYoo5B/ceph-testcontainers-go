# Encryption and storage placement

These examples run with the [setup](rgw-s3.md) of RGW S3 and use its [helpers](rgw-s3.md#helpers)
`startCluster`, `applyConfig` and `newS3Client`.

## Server-side encryption with Vault

SSE-KMS needs an external key management service. HashiCorp Vault's KV v2
engine works with the
[Testcontainers Vault module](https://golang.testcontainers.org/modules/vault/).
Vault is a test service of its own; it is not part of the Ceph images, and
the package has no KMS type. The test owns Vault, its keys, policies and
tokens, and wires RGW to it with `override.SetConfig` and
`testcontainers.WithFiles` on `rgw.Start`.

Order: start the cluster, start Vault where the gateway can reach it, prepare
the key and a token, apply the RGW options, start the gateway with the token
file.

1. Start Vault with `vault.Run(ctx, "hashicorp/vault:1.21.4", vault.WithToken(rootToken), ...)`.
   In bridge mode attach it to the cluster network: read
   `facts, err := ceph.FactsOf(cluster)` and pass
   `network.WithNetworkName(nil, facts.NetworkName)`. In host mode keep it
   on a Docker bridge (`network.WithBridgeNetwork()`); the host-network gateway
   reaches the container IP on the same Docker host. Register
   `testcontainers.CleanupContainer` for it.
2. Through the Vault HTTP API (`HttpHostAddress`) with the root token: mount a
   KV v2 engine at `tc`, store a base64-encoded 256-bit key at
   `tc/data/<key-id>` as `{"data":{"key":"<base64>"}}`, write a policy that
   only reads that path, and create a token with that policy. Do not give the
   root token to RGW.
3. Apply the RGW options and start the gateway with the token file:

```go
// vaultContainer is the Vault container from step 1, scopedToken the token
// from step 2.
vaultIP, err := vaultContainer.ContainerIP(ctx)
if err != nil {
	t.Fatal(err)
}
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_s3_kms_backend", Value: "vault"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_auth", Value: "token"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_token_file", Value: "/tc/vault-token"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_addr", Value: "http://" + net.JoinHostPort(vaultIP, "8200")},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_prefix", Value: "/v1/tc/data"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_secret_engine", Value: "kv"},
	// Only because this recipe uses plain HTTP to the gateway.
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_require_ssl", Value: "false"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{},
	testcontainers.WithFiles(testcontainers.ContainerFile{
		Reader:            strings.NewReader(scopedToken),
		ContainerFilePath: "/tc/vault-token",
		FileMode:          0o600,
	}))
if err != nil {
	t.Fatal(err)
}

endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
client := newS3Client(endpoint, gateway.Region, gateway.AccessKey, gateway.SecretKey)

// Upload with SSE-KMS and the key ID stored in Vault (bucket "secure" exists).
payload := []byte("secret document")
if _, err := client.PutObject(ctx, &s3.PutObjectInput{
	Bucket:               aws.String("secure"),
	Key:                  aws.String("doc"),
	Body:                 bytes.NewReader(payload),
	ServerSideEncryption: types.ServerSideEncryptionAwsKms,
	SSEKMSKeyId:          aws.String("allowed"),
}); err != nil {
	t.Fatal(err)
}
```

What the recipe relies on:

- Every gateway runs as `client.admin`, so the options apply to every gateway
  of the cluster and are read when a gateway starts. Gateways differ only in
  the files at those paths: every gateway that serves encrypted objects needs
  its own copy of the token file.
- With `rgw_crypt_require_ssl` left at `true`, RGW refuses SSE requests over
  plain HTTP. For HTTPS on both legs (`Config.TLS` towards the SUT,
  `rgw_crypt_vault_verify_ssl` and `rgw_crypt_vault_ssl_cacert` towards
  Vault), and for SSE-S3 with a Transit engine, follow the
  [external KMS recipe](../guides/rgw.md#server-side-encryption-with-an-external-kms).
- RGW reads the token file on every Vault request, so a test replaces a token
  by writing the new one next to the file and renaming it over the same path
  (mode `0600`), without restarting the gateway.
- RGW keeps its connection to Vault open, so a cut KMS surfaces only when
  libcurl's low-speed limit aborts a request: lower `rgw_curl_low_speed_time`
  for a test that cuts the KMS.
- For SSE-S3, check the Transit key in Vault after deleting the bucket.
  A successful bucket deletion does not guarantee key removal.

Production Vault features (HA, seal/unseal, agent token renewal) and other KMS
backends need their own setup. See Ceph's
[Vault integration](https://docs.ceph.com/en/tentacle/radosgw/vault/).

## Placement targets and storage classes

An application that chooses storage classes or bucket placement needs a
placement target with its pools. Create the pools, create the target with
`placement.Create`, activate it with `Apply`, and place a bucket in it with
`LocationConstraint`:

```go
import "github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"

// Three OSDs for the 2+1 erasure-coded class.
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)))
for _, pool := range []ceph.PoolConfig{
	{Name: "app-index", Application: "rgw", PGNum: 1},
	{Name: "app-extra", Application: "rgw", PGNum: 1},
	{Name: "app-standard", Application: "rgw", PGNum: 1},
	{Name: "app-cold", Application: "rgw", PGNum: 1,
		ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1}},
} {
	if _, err := cluster.CreatePool(ctx, pool); err != nil {
		t.Fatal(err)
	}
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}

gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}
inline := false
target, err := placement.Create(ctx, gateway, placement.Config{
	Name: "tiered", IndexPool: "app-index", DataExtraPool: "app-extra",
	InlineData: &inline,
	StorageClasses: []placement.StorageClass{
		{Name: "STANDARD", DataPool: "app-standard"},
		{Name: "STANDARD_IA", DataPool: "app-cold"},
	},
})
if err != nil {
	t.Fatal(err)
}
if err := target.Apply(ctx, gateway); err != nil { // restarts the gateway
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx) // resolve again after the restart
if err != nil {
	t.Fatal(err)
}
client := newS3Client(endpoint, gateway.Region, gateway.AccessKey, gateway.SecretKey)

if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
	Bucket: aws.String("archive"),
	CreateBucketConfiguration: &types.CreateBucketConfiguration{
		LocationConstraint: types.BucketLocationConstraint(target.LocationConstraint),
	},
}); err != nil {
	t.Fatal(err)
}
payload := []byte("archived log")
if _, err := client.PutObject(ctx, &s3.PutObjectInput{
	Bucket:       aws.String("archive"),
	Key:          aws.String("old.log"),
	Body:         bytes.NewReader(payload),
	StorageClass: types.StorageClassStandardIa,
}); err != nil {
	t.Fatal(err)
}
```

To confirm where the data went, list the data pool:
`client.Exec(ctx, []string{"rados", "-p", "app-cold", "ls"})` with `client` from `cluster.ClientContainer(ctx)`.
RGW object names in the data pool do not always contain the S3 key literally.
`target.Status(ctx)` reads the native target and zone mapping; it does not
show that a gateway reloaded them.

- Index and multipart (`DataExtraPool`) pools must be replicated; data pools
  may be erasure coded. `InlineData` false separates object heads and data.
  Quincy before 17.2.6 lacks that setting and returns `ceph.ErrUnsupported`.
- `Create` refuses an existing target name and never changes the zonegroup
  default or any existing bucket's placement. It stores configuration only;
  `Apply` restarts the gateway it is given, and other gateways of the same
  zone need their own `Apply`.
- The handle records the pool IDs and zone documents it created, and refuses
  a replaced pool or a changed zone. Do not race it with raw `zonegroup`,
  `zone` or `period` edits through `Gateway.Admin`.
- Placement targets are never removed or rolled back; terminate the cluster.
- Lifecycle transitions between classes are configured by the S3 client.
  On Squid 19.2.5, Tentacle 20.2.4 and 20.2.5 and Umbrella 21.2.0, a
  multipart object in a storage class whose data pool is not the default one
  answers `400 InvalidPart` to part-number reads; read it whole or by range.
  Later patches were not checked.

### A user's default placement and placement tags

With `Tags` on the target, only users with a matching placement tag can create
buckets in it. `SetUserDefault` makes the target a user's default for new
buckets and, with a nonempty `Tags`, replaces the user's placement tags:

```go
// target was created with placement.Config{..., Tags: []string{"premium"}}
// and applied.
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "premium-app"})
if err != nil {
	t.Fatal(err)
}
if err := target.SetUserDefault(ctx, user, placement.UserDefault{
	StorageClass: "STANDARD_IA", Tags: []string{"premium"},
}); err != nil {
	t.Fatal(err)
}
info, err := user.Info(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("default %s/%s, tags %v", info.DefaultPlacement, info.DefaultStorageClass, info.PlacementTags)
// Buckets the SUT creates without a LocationConstraint now land in the target.
// Replacing the tags with nonmatching ones (Tags: []string{"revoked"}) revokes
// access to the restricted target for new buckets.
```

Placement tags authorize new bucket placement, not object access, and native
caches can delay them: poll with new requests. `Tags` nil keeps the user's
tags; an explicitly empty list is refused. Existing buckets keep their
placement.

### Placement in a realm

In a realm, every zone needs its own mapping before the metadata master
publishes. Create the target in both clusters, apply it on the master,
import the period into the other cluster and reload its gateway there:

```go
// Create the same pools in both clusters first.
sourcePlacement, err := placement.Create(ctx, ms.Source, config)
if err != nil {
	t.Fatal(err)
}
destinationPlacement, err := placement.Create(ctx, ms.Destination, config)
if err != nil {
	t.Fatal(err)
}
if err := sourcePlacement.Apply(ctx, ms.Source); err != nil { // metadata master publishes
	t.Fatal(err)
}
if err := ms.PullDestinationPeriod(ctx); err != nil {
	t.Fatal(err)
}
if err := destinationPlacement.Reload(ctx, ms.Destination); err != nil {
	t.Fatal(err)
}
// Resolve both S3 endpoints again. Allow time for sync to resume after the
// gateway restarts before checking replicated objects.
```

On the metadata master, apply one target before you create the next: `Create`
returns `ceph.ErrInvalidRequest` while an earlier placement or zonegroup sync
group is not applied. `Apply` in a realm needs the current metadata master and
refuses a staging period that holds unrelated changes. Serialize it with multisite topology and
sync-policy changes; after an uncertain update or commit, retry `Apply` on the
same handle before another period writer runs. `Reload` never publishes or
pulls a period. See [RGW Multisite](rgw-multisite.md) for the fixture and Ceph's
[placement and storage classes](https://docs.ceph.com/en/tentacle/radosgw/placement/).

## Follow an S3 version through placement and deletion

A service that overwrites, copies or deletes object versions can leave data behind or
remove data that another version still needs. This recipe ties each version to its
RADOS objects and then checks which of them a deletion removes. Use a small cluster of
its own with the default placement, because pool and queue listings have no bound on
a shared one. `radosgw-admin object manifest` needs Ceph 19 or later.

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}

// rawObject is one RADOS object that holds a part of a version.
type rawObject struct {
	Pool string `json:"pool"`
	OID  string `json:"oid"`
	Loc  string `json:"loc"`
}
// manifest lists the RADOS objects of one version, the head first. bucketID is the
// id of "bucket stats", so a bucket created again under the name does not match.
manifest := func(bucket, bucketID, key, version string) []rawObject {
	t.Helper()
	out, err := gateway.Admin(ctx, "object", "manifest", "--bucket", bucket, "--bucket-id", bucketID,
		"--object", key, "--object-version", version)
	if err != nil {
		t.Fatal(err)
	}
	var native struct {
		Objects []struct {
			Raw rawObject `json:"raw_obj"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(out, &native); err != nil || len(native.Objects) == 0 {
		t.Fatalf("manifest of %s: %v", key, err)
	}
	var raw []rawObject
	for _, object := range native.Objects {
		raw = append(raw, object.Raw)
	}
	return raw
}
```

1. Create a bucket with the S3 client and enable versioning with
   `PutBucketVersioning`. Read its `id`, `marker` and `num_shards` with
   `gateway.Admin(ctx, "bucket", "stats", "--bucket", NAME)`. Read them again at the
   end: a change means that another bucket instance or index layout answered.
2. Put an object of 6 MiB, so that it has a head and a tail, and save the `VersionId`
   of the reply. Overwrite the key and save the second ID. Call `manifest` for both
   versions. They share no RADOS object, and a GET with the first `VersionId` still
   returns the first bytes.
3. Put another striped object, `unrelated`, as a control.
4. Upload `source` with a multipart upload of 11 MiB, and copy that version to the new
   key `copy` with `CopyObject`. If the reply omits the version of the copy, a
   `HeadObject` gives it, as long as nothing else writes that key. Compare the two
   manifests: the heads differ, and all other entries are the same.
5. Delete the versions of `source` and `unrelated` with `DeleteObject` and their
   `VersionId`. A GET of each version now returns 404. This says nothing about the
   data yet.
6. Read `gateway.Admin(ctx, "gc", "list", "--include-all")`. The queue names the tails
   of `unrelated` and the stripes that `source` shared with `copy`. The same queued
   stripe can match both versions, so a queue entry does not say that the data will
   disappear.
7. Run `gateway.Admin(ctx, "gc", "process", "--include-all")`, then list the data pool
   with `rados -p POOL ls` in the container of `cluster.ClientContainer(ctx)`. `POOL` is
   the `Pool` of the manifest entries.

| RADOS objects | Expected after the garbage collection |
| --- | --- |
| The tails of `unrelated` | Gone from the data pool |
| The stripes that `source` shared with `copy` | Still in the data pool, and a GET of `copy` returns the 11 MiB unchanged |
| The queue | Empty |

- Match the pool, object ID and locator exactly. A similar object name or a shared
  index shard does not show which version owns an object.
- An empty queue alone does not prove removal. Check the pool listing as well.
- The listings are taken one after the other, not as one atomic state, and they do
  not measure freed space.
- To test the gateway's own collection instead of `gc process`, set
  `rgw_gc_obj_min_wait` and `rgw_gc_processor_period` with `applyConfig` before
  `rgw.Start`. Choose the wait long enough to read the queue before it is processed.
