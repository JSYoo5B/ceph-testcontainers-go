# Usage accounting, rate limits and quotas

Use the [shared setup and helpers](rgw-s3.md) for these examples.

## Usage logs and Admin Ops

RGW counts requests and bytes by bucket owner (or payer under requester-pays)
and operation category. Give the SUT its own user and bucket. Two authorized
callers of a shared bucket can contribute to the same counters. Keep the S3
status and byte counts as an independent record of what the SUT did.

The usage log groups requests into hour-aligned windows. Entries identify
buckets by name only, so recreating a bucket under the same name can mix its
history with that of the previous instance.
Logging is disabled by default. Enable it before the gateway starts and shorten the
flush settings:

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_enable_usage_log", Value: "true"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_usage_log_tick_interval", Value: "1"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_usage_log_flush_threshold", Value: "1"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
producer, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "producer"})
if err != nil {
	t.Fatal(err)
}
operator, err := gateway.CreateUser(ctx, rgw.UserConfig{
	ID: "operator", AdminCaps: "usage=read;ratelimit=read",
})
if err != nil {
	t.Fatal(err)
}
// producer generates S3 traffic; operator reads its usage below.
_, _ = producer, operator
```

Admin Ops requests are ordinary SigV4 requests (service name `s3`) signed with
the keys of a user that has the needed capability. A small helper with the AWS
SDK signer:

```go
import v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

func adminRequest(ctx context.Context, method, endpoint, pathAndQuery, region string, user *rgw.User) (*http.Response, error) {
	accessKey, secretKey, err := user.CreationKey().Credentials()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint+pathAndQuery, nil)
	if err != nil {
		return nil, err
	}
	const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	req.Header.Set("X-Amz-Content-Sha256", emptyHash)
	creds := aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secretKey}
	err = v4.NewSigner().SignHTTP(ctx, creds, req, emptyHash, "s3", region, time.Now(),
		func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	if err != nil {
		return nil, err
	}
	return http.DefaultClient.Do(req)
}
```

Read the producer's usage after its S3 traffic. Persistence is asynchronous even
with the short flush settings, so poll (up to about 90 seconds):

```go
query := url.Values{
	"uid": {producer.ID()}, "show-entries": {"true"},
	"show-summary": {"true"}, "format": {"json"},
}
resp, err := adminRequest(ctx, http.MethodGet, endpoint, "/admin/usage?"+query.Encode(),
	gateway.Region, operator)
if err != nil {
	t.Fatal(err)
}
defer resp.Body.Close()
// Look for the put_obj and get_obj categories with successful operations and
// bytes received and sent.
```

| Request | Capability |
| --- | --- |
| `GET /admin/usage?uid=<uid>&show-entries=true&show-summary=true&format=json` | `usage=read` |
| `DELETE /admin/usage?uid=<uid>&remove-all=false&format=json` | `usage=write` |
| `GET /admin/ratelimit?ratelimit-scope=bucket&bucket=<name>&format=json` | `ratelimit=read` |
| `POST /admin/ratelimit?ratelimit-scope=bucket&bucket=<name>&...` | `ratelimit=write` |

A user without the capability gets 403 `AccessDenied`. Add capabilities later
with `gateway.Admin(ctx, "caps", "add", "--uid", operator.ID(), "--caps",
"usage=write;ratelimit=write")` and remove them with `caps rm`. Capabilities
grant an operation type, not access to particular users or buckets: scope each
request with `uid` or `bucket`. When trimming usage, always pass the `uid`;
never send `remove-all=true` or an unscoped trim, which clears the log of every
user.

To inspect the same detailed entries without signing an Admin Ops request,
use `gateway.Admin(ctx, "usage", "show", "--uid", producer.ID(), "--show-log-sum=false")`.
Compare with `show-entries=true&show-summary=false` on the HTTP endpoint.
The CLI rejects `--show-summary=false` with exit 22.

In the [Ceph 20.2.5 native comparison](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1345#issuecomment-7694350930),
both readers returned the same entries. Two GETs that returned HTTP 404
appeared under bucket `-` with `successful_ops=0`. Keep those failures
unattributed. An empty result can mean unavailable history or a pending
flush. Verify that a known successful control request appears in the expected
window before interpreting a zero.

The usage log is dated request accounting. Storage counters (objects and
bytes a user or account holds) come from `User.Usage` instead; see
[Accounts and root users](rgw-identity.md#accounts-and-root-users) for evaluating them with
`rgw/expect`. On Squid 19.2.5 and Tentacle 20.2.4 a browser form upload is
counted with `bytes_received` 0.

See the Ceph [Admin Ops API](https://docs.ceph.com/en/tentacle/radosgw/adminops/).

## Throttle the SUT with a rate limit

A rate limit makes RGW answer excess requests with HTTP 503 `SlowDown`, for a
test of the SUT's reaction to throttling. It is separate from quotas.
`User.OverrideRateLimit` applies a policy to the user or to one bucket in the user's tenant.
For an account user, the bucket must belong to the account. Otherwise it must belong to the user.
The returned handle restores the prior policy.

```go
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "throttled"})
if err != nil {
	t.Fatal(err)
}
// The user creates buckets "limited" and "open" with its S3 client.

limit, err := user.OverrideRateLimit(ctx,
	rgw.RateLimitScope{Bucket: "limited"},
	rgw.RateLimit{Enabled: true, MaxReadOps: 1}, // zero leaves a budget unlimited
)
// The handle is never nil; one returned with an error may hold an uncertain
// change, so register its Restore first.
t.Cleanup(func() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := limit.Restore(ctx); err != nil {
		t.Error(err)
	}
})
if err != nil {
	t.Fatal(err)
}
// Repeated GETs of an object in "limited" soon return 503 SlowDown; "open" is
// not affected. Poll: gateways learn the policy through metadata caches.
```

- Budgets count per minute: `MaxReadOps` and `MaxWriteOps` count requests,
  `MaxReadBytes` and `MaxWriteBytes` payload bytes. GET and HEAD count as
  reads, every other method as a write.
- Every gateway process counts its own budget, so two gateways serving the
  same bucket admit up to twice the budget. A policy is not a cluster-wide
  request budget.
- A bucket scope throttles every request to that bucket, whoever signs it.
  The zero `RateLimitScope` throttles every request the user signs; it needs
  Ceph 20 and returns `ceph.ErrUnsupported` on Squid, whose gateway never
  applies a user's policy.
- `Restore` puts the prior policy back. For a user that stored no policy it
  stores the native default (every budget zero, disabled), because
  `radosgw-admin` cannot delete a policy. It refuses a bucket that the SUT
  deleted and created again, and a policy edited outside the handle.
- A second override of the same scope is refused until the first is
  restored. Poll with new requests before relying on unthrottled access.

## Quotas, suspension and resharding

`User.SetQuota` sets the user's aggregate limits, `User.SetBucketQuota` the
limits of each bucket the user owns, and `User.Suspend` disables or
re-enables its S3 access. For each limit, `-1` disables it and zero is a real
zero limit:

```go
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tenant-app"})
if err != nil {
	t.Fatal(err)
}
if err := user.SetQuota(ctx, rgw.Quota{Enabled: true, MaxSizeBytes: 10 << 20, MaxObjects: -1}); err != nil {
	t.Fatal(err)
}
if err := user.SetBucketQuota(ctx, rgw.Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 100}); err != nil {
	t.Fatal(err)
}
info, err := user.Info(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("user quota %+v, bucket quota %+v", info.UserQuota, info.BucketQuota)
// The SUT writes past the limit and must handle 403 QuotaExceeded. Poll with
// new writes: enforcement goes through native statistics and caches.

if err := user.Suspend(ctx, true); err != nil {
	t.Fatal(err)
}
// Requests signed by the user soon fail with 403; Suspend(ctx, false)
// re-enables it.
```

Use the bucket owner’s `BucketStats` and `OverrideBucketQuota` for a temporary limit.
Use `Admin` to reshard the bucket on demand.

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
// Stop the background resharder from racing the explicit reshard below.
applyConfig(t, cluster, ceph.ConfigSetting{
	Section: "client.admin", Name: "rgw_dynamic_resharding", Value: "false",
})
gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}

user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "bucket-owner"})
if err != nil {
	t.Fatal(err)
}
// Create "limited" and "sibling" through S3 as user on this gateway.
before, err := user.BucketStats(ctx, "limited")
if err != nil {
	t.Fatal(err)
}
handle, err := user.OverrideBucketQuota(ctx, before.Identity, rgw.Quota{
	Enabled: true, MaxObjects: 2, MaxSizeBytes: -1,
})
t.Cleanup(func() {
	cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := handle.Restore(cleanup); err != nil {
		t.Error(err)
	}
})
if err != nil {
	t.Fatal(err)
}
// Allow for propagation before checking for 403 QuotaExceeded on a third
// object in "limited". Verify that "sibling" still accepts writes.
if err := handle.Restore(ctx); err != nil {
	t.Fatal(err)
}

for _, args := range [][]string{
	{"reshard", "add", "--bucket", "limited", "--num-shards", "17"},
	{"reshard", "list"},
	{"reshard", "process"},
} {
	if _, err := gateway.Admin(ctx, args...); err != nil {
		t.Fatal(err)
	}
}
stats, err := gateway.Admin(ctx, "bucket", "stats", "--bucket", "limited")
if err != nil {
	t.Fatal(err)
}
t.Logf("bucket stats: %s", stats) // num_shards is 17
```

`reshard process` processes the whole reshard queue, so use it only when the
queue contains your own buckets. See the Ceph
[quota](https://docs.ceph.com/en/tentacle/radosgw/admin/#quota-management) and
[dynamic resharding](https://docs.ceph.com/en/tentacle/radosgw/dynamicresharding/)
documentation.
