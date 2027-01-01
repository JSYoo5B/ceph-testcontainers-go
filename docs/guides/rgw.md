# Object gateways

Import `github.com/JSYoo5B/ceph-testcontainers-go/rgw` to give an application
that uses S3 (or Swift) a disposable Ceph cluster with one or more gateways and
the server-side state its integration test needs: an S3 endpoint the test can
reach (optionally native HTTPS), users with explicit Admin Ops capabilities,
tenants, quotas and suspension, STS roles with their policies, rate limits,
and storage counters. Accounts
and their root users are in [`rgw/account`](rgw-account.md), placement targets with
storage classes in [`rgw/placement`](rgw-placement.md), and the persistent
queues of bucket notification topics in
[`rgw/notification`](rgw-notification.md); a test that needs one gateway
and an S3 user reads this package alone. Object operations belong
to the S3 client under test; the package adds no S3 SDK. See
[API purpose and purpose tags](api-purpose.md).

```
go get github.com/JSYoo5B/ceph-testcontainers-go/rgw
```

## Order of use

1. **Start a cluster with a gateway**: `rgw.Run(ctx, img,
   opts...)`; `rgw.WithGateways(rgw.Config{...})` selects other gateways (also
   on `ceph.Run`, `rbd.Run` and `cephfs.Run`), and `rgw.Start` adds one to a
   running cluster. When the test needs server-side RGW options (lifecycle
   clock, usage log, STS key, KMS backend), start with `ceph.Run`, apply them
   with `override.SetConfig`, then call `rgw.Start`: gateways read them at
   start.
2. **Prepare the identities** the scenario needs on a `*rgw.Gateway` (from
   `Gateways` or `Start`): `CreateUser` (with tenant, Admin Ops caps, bucket
   limit), `User.SetQuota` / `SetBucketQuota`, `User.Suspend`, and
   `User.CreateS3Key` / `S3Key.Revoke` for credential rotation, and
   `CreateRole` for a role that the SUT assumes with STS. For an account,
   create it with `account.Create(ctx, gateway, cfg)` and its root user with
   `CreateUser` and `UserConfig.Account`; for a placement target, use
   `placement.Create(ctx, gateway, cfg)`, then `Placement.Apply` and
   `Placement.SetUserDefault`.
3. **Hand the endpoint to the SUT**: `S3Endpoint` (or `S3SecureEndpoint`) for a
   client on the test host, `DaemonEndpoint` for a client in the cluster
   network, with `User.CreationKey().Credentials()` or the credentials of a
   key from `CreateS3Key` (or the gateway's own `AccessKey` / `SecretKey`)
   and `Gateway.Region`, path-style addressing. For STS, hand off
   `Role.ARN()` as well: the SUT calls AssumeRole on the same endpoint.
4. **Throttle the SUT** when the scenario tests its reaction to 503
   SlowDown: `User.OverrideRateLimit` applies a `rgw.RateLimit` to the user
   (`rgw.RateLimitScope{}`) or to one bucket in the user's tenant
   (`rgw.RateLimitScope{Bucket: name}`).
   An account user can target a bucket owned by the account, including one
   created by another user in that account. Other users can target only
   their own buckets.
   The returned handle's `Restore` puts the prior policy back.
   To pin both overrides to a previously observed instance, pass
   `stats.Identity` from `BucketStats` to `OverrideBucketRateLimit` and
   `OverrideBucketQuota`. The name form binds at the time of the call.
   Through a Squid gateway the user scope returns `ceph.ErrUnsupported`, because the gateway never
   applies a user's policy to requests its S3 keys sign.
   The gateway's own release decides, also when `WithRGWImage` gives it another one than the cluster.
   On Umbrella, `ratelimit get` can return `ENOENT` for both a missing user and one without a policy.
   `OverrideRateLimit` treats the policy as unset only after verifying the owned user's identity and the absence of a policy in its metadata.
   For an unset prior policy, `Restore` writes the disabled default with zero budgets because `radosgw-admin` cannot delete a stored policy.
   A subsequent `ratelimit get` then reports that default.
5. **Replace the certificate** when the scenario tests how the SUT meets a
   renewed certificate or a changed CA: `Gateway.ReplaceTLS` installs a new
   `rgw.TLSConfig` and restarts the gateway; resolve `S3SecureEndpoint` again
   and give the SUT the new CA the way it reads its configuration.
6. **Observe and verify**: `User.Info`, `User.Usage`, `notification.Queue`
   for a persistent notification topic, and `Gateway.Admin` for anything
   without a typed API. [`rgw/expect`](rgw-expect.md) evaluates a
   captured `User.Usage`, `User.BucketStats` or `notification.Queue`
   observation against what the test states.
7. **Clean up**: terminate the cluster; gateways, users and data go with it.
   `Gateway.Remove`, `User.Remove` and `Role.Remove` are for tests of those
   steps.

The smallest S3 fixture keeps one daemon of each kind and single-copy pools:

```golang
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := rgw.Run(ctx, image,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(1).WithManagerCount(1).WithOSDCount(1).WithPoolDefaults(1, 1)),
)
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
// Use endpoint, gateway.AccessKey, gateway.SecretKey and gateway.Region with a
// path-style S3 client. Keep the keys out of test logs.
```

It runs four containers (MON with the Ceph CLIs, MGR, OSD, gateway). With one
OSD and one copy nothing recovers from an OSD failure; tests of OSD faults or
recovery need the default two OSDs or more.

## Concepts and limits

- Everything in [`ceph`](cluster.md) applies to the cluster. Multisite
  (one realm across clusters, zones, zonegroups, sync policy) is in
  [`rgw/multisite`](rgw-multisite.md).
- Images: gateways use the cluster's RGW role. That is the `Run` image, such
  as the example's Tentacle aggregate, unless `ceph.ImageOptions.WithImageSet`
  selects an `ImageSet` whose `RGW` role differs, and
  `ceph.ImageOptions.WithRGWImage` replaces either. The gateway image must
  contain `radosgw`, python3 with Linux process-group support and `radosgw-admin` (`Gateway.Admin` runs inside the
  gateway). Keep every role on the same Ceph
  release and architecture. The examples select Tentacle 20.2.6; Squid
  19.2.8 is supported. See
  [Releases and images](releases-and-images.md#supported-releases).
- Identities belong to the cluster and scope that created them, not to one
  gateway: user handles, and the account and placement handles of the feature
  packages, run through any running gateway of their scope, and a gateway can
  be removed without removing them. Copies of a handle share its state.
- An account's root user is an ordinary `*rgw.User` created with
  `UserConfig.Account`; the gateway must belong to the account's cluster and
  scope, and every later operation on the user checks the account's native
  lifetime again.
- Credential rotation keeps the user and its data: `User.CreateS3Key` adds a
  key pair, and `S3Key.Revoke` removes one irreversibly (nothing restores
  it). Each `*rgw.S3Key` names one key pair for good, so creating a key never
  changes what an earlier handle or copied credentials mean, and a revoked
  handle still returns its credentials for refusal checks. The fixture
  touches only the keys it created: keys added with `Gateway.Admin` stay as
  they are. The last active fixture-created key of a user cannot be revoked,
  because it identifies the owned user; create its replacement first. A
  failed `CreateS3Key` is never retried by the fixture: a returned key whose
  outcome is unknown is only revocable, and its `Revoke` settles and removes
  it.
- Creating or revoking a key changes what RGW accepts, not what the SUT
  uses: it does not show that the SUT reloaded its configuration or dropped
  a cached credential. Hand the new key to the SUT the way it reads its
  configuration, and assert with requests the SUT makes afterwards. RGW
  refuses a revoked key once its metadata caches see the removal, so poll
  with new requests.
- A role is created with its trust policy and inline permission policies,
  in the empty tenant and outside any account, and the fixture hands off its
  ARN only; AssumeRole, temporary credentials and their use belong to the
  SUT, and the package adds no STS client. STS needs `rgw_sts_key` (a
  session-token key, such as the output of `ceph-authtool --gen-print-key`)
  and `rgw_s3_auth_use_sts=true`, set with `override.SetConfig` before
  `rgw.Start`; without them the role exists but AssumeRole fails. An existing
  role of the same name is refused, never adopted, and `Role.Remove` deletes
  only the fixture's policies and role: it refuses a role that was replaced,
  whose trust policy, tags or metadata changed, or that holds a policy the
  fixture did not put, and leaves it as it is. A failed `CreateRole` is never
  retried. A returned role whose outcome is unknown can ask `Remove` to
  settle it and remove matching state. A mismatching initial role or policy
  readback remains refused because ownership is unconfirmed. A role whose
  policy RGW refused is returned with the error so that its `Remove` cleans
  up the matching role. Policy and trust edits reach RGW through metadata
  caches, so poll with new requests.
- Endpoints change on restart: in bridge mode a restarted gateway can get a
  new mapped host port. Resolve `S3Endpoint` again after any restart, including
  the ones done by `Gateway.ReplaceTLS`, `Placement.Apply`, `Placement.Reload`
  and multisite changes. A test whose SUT must keep one URL while gateways
  stop or move uses the [stable endpoint recipe](#stable-endpoint-across-gateways).
- Quota enforcement, suspension, placement defaults, rate limits and usage
  counters go through caches and asynchronous accounting: poll with new
  requests instead of asserting right after a change. Usage log persistence is
  asynchronous too.
- A rate limit is a per-minute budget that every gateway process counts on its
  own: two gateways serving the same bucket admit up to twice the budget, so
  it is not a cluster-wide request budget. A bucket scope throttles every
  request to that bucket, whoever signs it; a user scope throttles every
  request the user signs. The handle only references a bucket: it never
  deletes it, and a bucket the SUT deletes and creates again is a different
  bucket, whose restoration the handle refuses.
- HTTPS is native Beast TLS without a proxy; clients must trust the CA.
  `NetworkConfig.WithMessengerMode` encrypts Ceph messenger traffic only.
- Beast loads its certificate only when the gateway starts; replacing the
  file is not reloaded. `Gateway.ReplaceTLS` therefore restarts the gateway:
  it refuses connections meanwhile, connections established before are
  closed (not moved to the new certificate), and a request in flight can fail
  with an unknown outcome. Only new connections see the new certificate, and
  every later start of the container, including a caller's own Stop and
  Start, is ready only when it serves that certificate. A failed restart
  leaves the new certificate installed. An uncertain install keeps its
  candidate and completion record for readback on a retry or ordinary startup.
  A missing completion record prevents another installation and prevents
  readiness from claiming a certificate. If completion cannot be established,
  terminate the disposable container. After an uncertain Stop, the new file
  stays installed while the old process may still serve its previous leaf.
  Confirm that generation has stopped before starting it, or retry the same
  replacement after it stops.
- Printing a handle never writes keys; `Gateway.Admin` output can contain
  keys, and a failed call never includes native output. Every key the
  fixture created or tried to create, revoked ones included, is masked in
  diagnostics reports.
- Gateways run 4 worker threads: functional tests, not load tests. On cancellation,
  the supervisor stops the command or `Gateway.Admin` returns a
  `*ceph.NativeCommandUnstoppedError`. See [RGW administration](native-commands.md#rgw-administration).
- Out of scope: managing a KMS (see
  [Server-side encryption with an external KMS](#server-side-encryption-with-an-external-kms)
  for wiring a test-owned Vault), other KMS backends, Swift large objects,
  temporary URLs and Keystone catalogues.

## Read what a gateway runs with

All gateways of a cluster run as `client.admin` and read the same stored settings.
The fixture's command line and a local override take precedence over them, so a stored value alone does not show what a gateway uses.
For example, `override.SetConfig` can store another `rgw_thread_pool_size`, but every gateway keeps the 4 threads of its command line.

`gateway.EffectiveConfig(ctx, "rgw_lc_debug_interval")` asks the gateway's own process.
`Daemon` names the gateway that answered, and `ContainerID` and `StartedAt` identify its process.
Read again after a restart, because an earlier sample describes the previous process.
A stopped gateway is refused with `ceph.ErrInvalidRequest`, whatever other gateways are running.
A setting shows how a background task is configured, not that it ran: check its effect through S3 as well.

## Stopping a gateway

A gateway releases its watches on the zone's control objects while it shuts down.
If it is killed first, the watches expire only after 30 seconds, and each metadata change through another gateway, such as deleting a bucket, waits for them in steps of 10 seconds.
The fixture lets a gateway shut down for up to 8 seconds, so give `Stop` a timeout of 10 seconds or leave Docker's default.
A shorter one suits a test that wants an abrupt failure.
Squid and later gateways often use the whole 8 seconds.

## Stable endpoint across gateways

To keep the SUT on one HTTPS URL while switching gateways, run a TCP forwarder in the test.

1. Start gateways A and B in the same zone with the same `TLSConfig`.
   Use a certificate valid for the forwarder's address and configure the SUT to trust its issuer.
   Check both starts and both `S3SecureEndpoint` calls before taking the host and port from each URL.
2. Listen on one fixed address. For each accepted connection, read the selected backend once, dial it, count the successful connection for that backend and copy bytes in both directions.
   TLS terminates at the gateway. Close the listener and wait for the forwarding goroutines during cleanup.
3. Select A, create a bucket and write known bytes through the forwarder.
   Check that only A received connections and record its count.
4. Select B, check that A's `Stop` succeeds and confirm with `State` that A is no longer running.
   Open a fresh connection to the unchanged URL and read the object.
   Compare its bytes with the original and verify that B received connections while A's count stayed fixed.

The stable endpoint integration test in `gateway_stable_endpoint_integration_helpers_test.go` checks this sequence with a fresh SDK process for the read.

The forwarder chooses a backend when a
connection opens and never checks health, retries or replays a request, or
moves an established connection, so a request in flight when a gateway stops
has an unknown outcome and the SUT's own retry decides what happens next. In
bridge mode, read the endpoints again after any gateway restart, because the
forwarder addresses mapped host ports. Both gateways serve the same cluster
storage: this is gateway failover, not replicated storage.

## Server-side encryption with an external KMS

The package has no KMS type. The test owns the KMS (a Vault container, its
keys, policies and tokens) and wires RGW to it with what the package already
has: `override.SetConfig` for the RGW options and
`testcontainers.WithFiles` on `rgw.Start` for the token and CA files.

```golang
const image = "quay.io/ceph/ceph:v20.2.6"
cluster, err := ceph.Run(ctx, image)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
// Vault runs on the cluster bridge with the alias "vault", which is also in
// its certificate. kmsToken may read one KV-v2 key; sseS3Token manages keys of
// one Transit mount.
for _, s := range []ceph.ConfigSetting{
	{Section: "client.admin", Name: "rgw_crypt_s3_kms_backend", Value: "vault"},
	{Section: "client.admin", Name: "rgw_crypt_vault_auth", Value: "token"},
	{Section: "client.admin", Name: "rgw_crypt_vault_token_file", Value: "/tc/kms-token"},
	{Section: "client.admin", Name: "rgw_crypt_vault_addr", Value: "https://vault:8200"},
	{Section: "client.admin", Name: "rgw_crypt_vault_prefix", Value: "/v1/kv/data"},
	{Section: "client.admin", Name: "rgw_crypt_vault_secret_engine", Value: "kv"},
	{Section: "client.admin", Name: "rgw_crypt_vault_verify_ssl", Value: "true"},
	{Section: "client.admin", Name: "rgw_crypt_vault_ssl_cacert", Value: "/tc/vault-ca.pem"},
	// SSE-S3 has its own rgw_crypt_sse_s3_* options of the same names,
	// with the transit engine and its own token file.
} {
	change, err := override.SetConfig(ctx, cluster, s)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := change.Restore(cleanup); err != nil {
			t.Errorf("restore %s: %v", s.Name, err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}
gateway, err := rgw.Start(ctx, cluster, rgw.Config{Name: "s3", TLS: material},
	testcontainers.WithFiles(
		testcontainers.ContainerFile{Reader: bytes.NewReader(kmsToken), ContainerFilePath: "/tc/kms-token", FileMode: 0o600},
		testcontainers.ContainerFile{Reader: bytes.NewReader(vaultCA), ContainerFilePath: "/tc/vault-ca.pem", FileMode: 0o600},
	))
if err != nil {
	t.Fatal(err)
}
```

`TestRGWExternalKMS` in
`internal/integration/rgw`
runs the recipe for both modes. What the recipe relies on:

- There are two TLS connections. `TLSConfig` secures the SUT's connection to
  RGW; `rgw_crypt_vault_verify_ssl` and `rgw_crypt_vault_ssl_cacert` (and
  their `sse_s3` twins) secure RGW's connection to Vault. With
  `rgw_crypt_require_ssl` left at `true`, RGW refuses SSE requests over plain
  HTTP.
- Every gateway runs as `client.admin`, so the options apply to every gateway
  of the cluster and are read when a gateway starts: set them before
  `rgw.Start`. Gateways differ only in the files at those paths. A gateway
  given an unrelated CA answers an encrypted GET with 500, while its sibling
  with the right CA reads the exact bytes and the unrelated one still serves
  listings and unencrypted objects.
- To change a gateway's CA, replace the file and restart the gateway (`Stop`,
  `Start`, then resolve its endpoint again). A running gateway need not read
  the CA file again: on Umbrella it keeps answering 500 after the file is
  replaced, while Tentacle reads the new file on the next request.
- RGW reads the token file on every Vault request, so a test replaces a token
  by writing the new one next to the file and renaming it over the same path
  (keep mode `0600`), without restarting the gateway.
- RGW keeps its connection to Vault open, so a cut KMS surfaces only when
  libcurl's low-speed limit aborts a request: lower `rgw_curl_low_speed_time`
  (5 minutes by default) for a test that cuts the KMS. Reattaching Vault's
  endpoint can publish its port on another host port; resolve `PortEndpoint`
  again before the next management request.
- Quincy has the `rgw_crypt_sse_s3_*` options from 17.2.4 on. On 17.2.0 to
  17.2.3 `override.SetConfig` fails for them; use SSE-KMS alone.
- With SSE-S3, a bucket DELETE is no proof that RGW removed the bucket's
  Transit key; check the key in Vault and delete an orphan as the KMS
  operator.

## Observe and limit one SUT-created bucket

After the SUT creates a bucket, call `user.BucketStats(ctx, name)` with its plain name.
The fixture checks the user's gateway scope, tenant and effective owner.
Keep the returned `Identity` and compare it on every later read.
A deletion and recreation can reuse the name, while a reshard can change `NumShards` on the same instance.
An unwritten bucket can have an empty `Usage` map.
Check whether `rgw.main` exists before reading its counters.
Within a reported category, a nil `NumObjects` means the count was omitted.
Poll for asynchronous accounting and verify the bytes through the SUT.
[`expect.BucketAccounting`](rgw-expect.md#one-bucket) compares the identity and one category together.

Pass that identity to `user.OverrideBucketQuota(ctx, stats.Identity, quota)` to test a single bucket.
`User.SetBucketQuota` and `Account.SetBucketQuota` change owner defaults across buckets.
A disabled individual quota can retain configured limits while the owner default applies.
`BucketStats` preserves exact byte counts.
The override refuses a positive byte limit on either policy that the CLI cannot represent in whole KiB.
Check the S3 error code `QuotaExceeded` and a successful sibling write after allowing for gateway cache propagation.

Keep the handle even on error and call `Restore` with a fresh bounded context before deleting the bucket through the SUT.
Coordinate edits and deletion during apply and restore because native quota commands address the bucket by name.
A detected replacement or conflicting policy blocks restoration.
If a write's completion remains unknown, dispose of the cluster.
Neither operation grants the fixture ownership of the bucket.

## Related guides

- [Native commands](native-commands.md#rgw-administration)
  (`radosgw-admin`, Admin Ops, RGW options),
  [Host network](host-network.md),
  [Contexts and cleanup](contexts-and-cleanup.md),
  [Errors](errors.md).
