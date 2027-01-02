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

Run the two independent scenarios from the repository root on a
[Linux Docker engine with the integration images](../contributing/testing.md#choosing-images):

```sh
go test ./internal/integration/rgw -run '^TestRGW(VersionReceipt|RadosReceipt)$' -count=1 -v -timeout=25m
```

`TestRGWRadosReceipt` checks an unversioned bucket and explicitly processes
its garbage collection queue. `TestRGWVersionReceipt` lets the background
worker run in a separate disposable cluster. It checks the following evidence.

1. Save the version ID from each write. Read each version back, including
   the previous version of an overwritten key. Match the exact binary
   key and version in the bucket index. Use `Gateway.Admin` with
   `object manifest --bucket NAME --bucket-id ID --object KEY --object-version VERSION`
   to record each raw pool, object ID, locator, offset and size. Check the
   bucket instance, marker and shard count around the reads. A shared shard
   or a similar object name cannot establish which version owns a reference.
2. Copy an 11 MiB multipart upload to a fresh key. If the copy response
   omits its version, HEAD works here only because no other writer uses
   that key. Verify the bytes and check that the two manifests share the
   same data stripes and have separate heads.
3. Delete the upload and an unrelated striped PUT by version. Check DELETE
   and GET separately. Compare `gc list --include-all` with the saved raw
   references and an independent data pool listing. The same queued stripe
   can match both the upload and its copy. An empty queue cannot prove
   removal. Wait for the unrelated objects to disappear, then verify that
   the shared stripes remain and the copy still reads correctly.

The fixture sets a 45-second minimum wait and a 10-second processor period
before gateway startup and restores both on cleanup. It polls for up to
three minutes. These samples are non-atomic and do not measure freed space.
Use this recipe only for a small, isolated default placement with empty
locators and a stable sharded index. Pool and queue listings can grow
without bound on a shared deployment.
