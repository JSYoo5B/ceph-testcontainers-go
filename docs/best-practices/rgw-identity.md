# Tenants, accounts, credential rotation and STS

These examples run with the [setup](rgw-s3.md) of RGW S3 and use its [helpers](rgw-s3.md#helpers)
`startCluster`, `applyConfig`, `userClient` and `eventually`.

## Users and tenants

The same local ID and bucket names in two tenants stay isolated:

```go
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
alpha, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app", Tenant: "alpha"})
if err != nil {
	t.Fatal(err)
}
beta, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app", Tenant: "beta"})
if err != nil {
	t.Fatal(err)
}
if alpha.ID() != "alpha$app" || beta.ID() != "beta$app" {
	t.Fatalf("tenant IDs: %s, %s", alpha.ID(), beta.ID())
}
// Both users create a bucket "data"; each sees only its own.
```

- A tenant is letters, digits and underscores and must not look like an
  account ID.
- `CreateUser` refuses an existing ID and never changes its keys or policy.
  An empty ID generates a unique one.
- `UserConfig.AdminCaps` grants explicit Admin Ops capabilities (see
  [Usage logs and Admin Ops](rgw-limits.md#usage-logs-and-admin-ops)); the fixture never
  grants the global admin or the multisite system flag.
  `UserConfig.MaxBuckets` limits bucket creation (`0` is unlimited, `-1`
  forbids creating buckets).
- `User.Info` reads the native policy: quotas, capabilities, suspension,
  placement defaults and tags.

## Accounts and root users

An application that works with RGW accounts needs a fresh account, its quota
and root users whose buckets the account owns. `account.Create` creates the
account; a root user is an ordinary `*rgw.User` created with
`UserConfig.Account`. The SUT receives the root user's keys and runs IAM
operations itself.

```go
import (
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/account"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
)

gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
acct, err := account.Create(ctx, gateway, account.Config{Name: "team", Tenant: "team"})
if err != nil {
	t.Fatal(err)
}
// Account quota sizes must be -1, zero or a multiple of 1024.
if err := acct.SetQuota(ctx, rgw.Quota{Enabled: true, MaxSizeBytes: 1 << 20, MaxObjects: -1}); err != nil {
	t.Fatal(err)
}
rootA, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "root-a", DisplayName: "root-a", Account: acct})
if err != nil {
	t.Fatal(err)
}
rootB, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "root-b", DisplayName: "root-b", Account: acct})
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Give the SUT endpoint, gateway.Region and rootA's keys.
_ = userClient(t, endpoint, gateway.Region, rootA)

// After the SUT wrote two objects of 1024 bytes: the usage of either root
// user is the account aggregate, so rootB reports rootA's objects.
want := expect.UserUsage{
	UserID: rootB.ID(), Scope: expect.UsageScopeAccount, OwnerID: acct.ID(),
	Objects: 2, SizeBytes: 2048,
}
var last expect.UserUsageEvaluation
eventually(t, time.Minute, "account usage", func() bool {
	usage, err := rootB.Usage(ctx)
	if err != nil {
		t.Fatal(err) // a failed query is never a mismatch
	}
	last, err = want.Evaluate(usage)
	if err != nil {
		t.Fatal(err) // an invalid expectation or a malformed observation
	}
	return last.Matched
})
t.Log(last) // names each identity or counter that differs
```

Notes:

- The account's tenant is inherited by its root users when
  `UserConfig.Tenant` is empty; a different tenant is refused, and
  `DisplayName` must be a valid IAM user name.
- Account-owned storage is limited on the account: `Account.SetQuota` for the
  aggregate and `Account.SetBucketQuota` for each bucket. `User.SetQuota`
  refuses a root user. Enforcement goes through caches and asynchronous
  accounting, so poll with new writes.
- `Account.Info` reads the account's native limits and quotas.
- The account handle records the native lifetime of the account it created:
  an account deleted and created again with the same ID is refused.
- `expect.UserUsage.Evaluate` reads only its arguments. It compares the user,
  tenant (when set), scope, owner, object count and logical size; polling
  stays with the test. A match proves only what that one stats read reported,
  not object content or quota enforcement.
- Clean up by terminating the cluster.
  Use `User.Remove` and `Account.Remove` only to test those steps.
  Account buckets belong to the account and may outlive a root user.
  Native Ceph refuses to remove an account that still has users, buckets, roles, groups or OIDC providers.
  It does not reliably detect remaining topics, which outlive the account and pass to a new account with the same ID.
  [Delete topics first](../guides/rgw-account.md#concepts-and-limits) with your SNS client or `Gateway.Admin`.

## Rotate S3 credentials

A test of how the SUT picks up a new key pair, and stops using the old one,
adds a key to the same user and revokes the old one. The user and its data
stay.

```go
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app"})
if err != nil {
	t.Fatal(err)
}
oldKey := user.CreationKey()
// Hand the SUT oldKey.Credentials(); it writes its objects.

newKey, err := user.CreateS3Key(ctx)
if err != nil {
	t.Fatal(err)
}
newAccess, newSecret, err := newKey.Credentials()
if err != nil {
	t.Fatal(err)
}
// Give the SUT newAccess and newSecret the way it reads its configuration.
_, _ = newAccess, newSecret

if err := oldKey.Revoke(ctx); err != nil {
	t.Fatal(err)
}
// Poll with new requests: once the gateways' metadata caches see the removal,
// requests signed with the old key fail with 403 and the SUT's requests with
// the new key succeed.
```

- A key handle names one key pair for good. Its `Credentials` keep returning
  the same keys after `Revoke`, so a test can hand a revoked key to the SUT
  and check that RGW refuses it.
- `Revoke` is irreversible. The last active fixture-created key of a user
  cannot be revoked; create its replacement first.
- Creating or revoking a key changes what RGW accepts, not what the SUT uses.
  Assert with requests the SUT makes afterwards.
- A failed `CreateS3Key` is never retried. A returned key whose outcome is
  unknown is only revocable, and its `Revoke` settles and removes it.

## STS AssumeRole

STS issues temporary credentials for roles. Every gateway that should accept
the session tokens needs the same `rgw_sts_key`, so set it before starting the
gateways. `Gateway.CreateRole` creates the role with its trust policy and
inline permission policies and hands off its ARN; AssumeRole and the use of
the temporary credentials belong to the SUT.

```go
import tcexec "github.com/testcontainers/testcontainers-go/exec"

cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))

// Generate a session-token key. Never log it.
control, err := cluster.ControlContainer(ctx)
if err != nil {
	t.Fatal(err)
}
_, out, err := control.Exec(ctx,
	[]string{"ceph-authtool", "--gen-print-key"}, tcexec.Multiplexed())
if err != nil {
	t.Fatal(err)
}
key, err := io.ReadAll(out)
if err != nil {
	t.Fatal(err)
}
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_sts_key", Value: strings.TrimSpace(string(key))},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_s3_auth_use_sts", Value: "true"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
owner, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "owner"})
if err != nil {
	t.Fatal(err)
}
assumer, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "assumer"})
if err != nil {
	t.Fatal(err)
}

// Policy documents are single-line JSON strings.
trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["arn:aws:iam:::user/assumer"]},"Action":["sts:AssumeRole"]}]}`
permission := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/*"}]}`
role, err := gateway.CreateRole(ctx, rgw.RoleConfig{
	Name: "reader", Path: "/app/", TrustPolicy: trust,
	Policies: []rgw.RolePolicy{{Name: "read-shared", Document: permission}},
})
if err != nil {
	t.Fatal(err)
}
roleARN, err := role.ARN()
if err != nil {
	t.Fatal(err)
}

// Hand the SUT endpoint, assumer's keys and roleARN. A test client playing
// the SUT:
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
accessKey, secretKey, err := assumer.CreationKey().Credentials()
if err != nil {
	t.Fatal(err)
}
stsClient := sts.New(sts.Options{
	BaseEndpoint: aws.String(endpoint),
	Region:       gateway.Region,
	Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
})
assumed, err := stsClient.AssumeRole(ctx, &sts.AssumeRoleInput{
	RoleArn:         aws.String(roleARN),
	RoleSessionName: aws.String("test"),
})
if err != nil {
	t.Fatal(err)
}
c := assumed.Credentials
temporary := s3.New(s3.Options{
	BaseEndpoint: aws.String(endpoint),
	Region:       gateway.Region,
	Credentials: credentials.NewStaticCredentialsProvider(
		*c.AccessKeyId, *c.SecretAccessKey, *c.SessionToken),
	UsePathStyle: true,
})
// owner creates bucket "shared" and its objects beforehand; temporary can
// read shared/*, while writes and other keys are denied.
_, _ = owner, temporary
```

Notes:

- Without `rgw_sts_key` and `rgw_s3_auth_use_sts=true` the role exists but
  AssumeRole fails.
- The role is created in the empty tenant, outside any account. An existing
  role of the same name is refused, never adopted. An empty `Name` generates
  a unique one (`Role.Name`).
- RGW re-reads the role on each S3 request made with a session token, so a
  change to the role's permission policy (for example an explicit deny with
  `gateway.Admin(ctx, "role-policy", "put", ...)`) applies to existing
  sessions. A trust policy change controls new `AssumeRole` calls; do not rely
  on it to revoke tokens already issued. Policy edits reach RGW through
  metadata caches, so poll with new requests.
- The native command that changes a trust policy is `role-trust-policy modify`.
  Quincy 17.2.0 to 17.2.7 name it `role modify`.
- `Role.Remove` deletes only what the fixture created. It refuses a role whose
  trust policy, tags or metadata changed, or that holds a policy the fixture
  did not put, until the role is back as the fixture created it. Removing a
  role does not revoke temporary credentials in RGW's caches at once.
  `Role.ARN` stays the same after `Remove`, so the test can hand a removed
  role to the SUT and check that STS refuses it.
- If you sign STS requests yourself, sign `Content-Type` and
  `x-amz-content-sha256` when the client sends them. Tentacle 20.2.4 refuses
  a request that sends them unsigned with 403 `AccessDenied`; later patches were
  not checked.
- Read a known role with `role get --role-name <name>`; a missing role exits
  with status 2. Do not use `role list` with more than 100 roles: on Tentacle
  20.2.4 it never ends, and later patches were not checked. On Quincy 17.2.0 to 17.2.5 `role get` omits the
  permission policies; read them with `role-policy list` and `role-policy get`.
- The principal of a tenant user is `arn:aws:iam::<tenant>:user/<id>`.
- LDAP and Keystone need separate identity
  providers and are not covered here.

See the Ceph [STS](https://docs.ceph.com/en/tentacle/radosgw/STS/) and
[role](https://docs.ceph.com/en/tentacle/radosgw/role/) documentation.

## Exchange a Keycloak token for an S3 session

A service can exchange the token of an identity provider for temporary S3
credentials. Keycloak serves as the provider here. The service runs in its own
process or container and receives only the token, the role ARN and the S3 endpoint.
Use Keycloak's development mode and HTTP only on an isolated test network.

1. Start the cluster, generate an STS key and store `rgw_sts_key` and
   `rgw_s3_auth_use_sts=true` with `applyConfig`, as in [STS AssumeRole](#sts-assumerole).
   Then call `rgw.Start`, create a user with `Gateway.CreateUser`, and create a bucket
   with two objects, `allowed` and `excluded`. Keep the STS key private.
2. Start Keycloak with a realm that has a service account and an audience mapper for
   the client that RGW will accept:

```go
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
secret := rand.Text() // crypto/rand; never log it
realm := fmt.Sprintf(`{"realm":"test","enabled":true,"clients":[{
  "clientId":"service","secret":%q,"serviceAccountsEnabled":true,"fullScopeAllowed":false,
  "protocolMappers":[{"name":"audience","protocol":"openid-connect","protocolMapper":"oidc-audience-mapper",
    "config":{"included.custom.audience":"service","access.token.claim":"true"}}]}]}`, secret)
provider, err := testcontainers.Run(ctx, "quay.io/keycloak/keycloak:26.8.4",
	network.WithNetworkName([]string{"idp"}, facts.NetworkName),
	testcontainers.WithExposedPorts("8080/tcp"), // for the test, which fetches tokens
	testcontainers.WithEnv(map[string]string{
		"KC_HOSTNAME":                 "http://idp:8080", // the origin that RGW reaches
		"KC_BOOTSTRAP_ADMIN_USERNAME": "admin", "KC_BOOTSTRAP_ADMIN_PASSWORD": secret,
	}),
	testcontainers.WithFiles(testcontainers.ContainerFile{
		Reader: strings.NewReader(realm), FileMode: 0o644,
		ContainerFilePath: "/opt/keycloak/data/import/test-realm.json",
	}),
	testcontainers.WithCmd("start-dev", "--import-realm"),
	testcontainers.WithWaitStrategy(wait.ForHTTP("/realms/test/.well-known/openid-configuration").
		WithPort("8080/tcp").WithStartupTimeout(2*time.Minute)),
)
testcontainers.CleanupContainer(t, provider)
if err != nil {
	t.Fatal(err)
}
```

Get a token through the mapped port with a form `POST` to
`/realms/test/protocol/openid-connect/token`, with `grant_type=client_credentials`,
`client_id` and `client_secret`. Check that the token's `iss` is
`http://idp:8080/realms/test`. `KC_HOSTNAME` fixes it, whichever port the test uses.
For host networking publish the port on the loopback address and use that
address for both.
On Squid 19.2.0 through 19.2.2, publish only the signing key in the realm's JWKS. To
do that, import a `components` entry with one `rsa-generated` key provider whose
`keyUse` is `SIG`.

3. With the default `rgw_enable_jwks_url_verification=false`, base64 decode the signing key's first `x5c` entry in the JWKS and hash the DER certificate with SHA-1.
   This works over HTTP.
   With verification enabled RGW connects to port 443 and does not split an explicit port from the host name.
   An issuer on another port can yield 403.
4. Check that the IAM action `CreateOpenIDConnectProvider` returns 403 for the unprivileged user.
   On Squid 19.2.0 through 19.2.2, RGW checks the broad `roles` capability and granting `oidc-provider=*` alone still gives 403.
   Have the user assume a role limited to `iam:CreateOIDCProvider`, `iam:GetOIDCProvider` and `iam:DeleteOIDCProvider` on the test issuer, then sign provider requests with the session credentials.
   On Reef 18.2.8, Squid from 19.2.3, Tentacle and Umbrella, grant the user `oidc-provider=*` with `Gateway.Admin` (`caps add`) and sign with the user's key.
   Register the exact issuer URL, client ID and thumbprint.
   Check for HTTP 200 and the expected provider ARN, then read the registration back with `GetOpenIDConnectProvider`.
5. Call `Gateway.CreateRole` with the returned ARN as the `Federated`
   principal, action `sts:AssumeRoleWithWebIdentity` and a `StringEquals`
   condition. Use the issuer without its scheme followed by `:app_id`
   for the audience or `:sub` for the subject. Grant `s3:GetObject` on
   one object and inspect the trust policy with `role get`.
6. Pass the token privately to the service. It exchanges the token with
   `AssumeRoleWithWebIdentity` and uses all three temporary credential
   fields. Pair each refusal below with a successful exchange, so that a broken
   fixture cannot pass for a refusal.
7. Delete the provider with `DeleteOpenIDConnectProvider` before you remove the roles
   with `Role.Remove` and revoke any capability that you granted.

| The service presents | Expected result |
| --- | --- |
| The token of the registered client | Temporary credentials. They read `allowed`. A read of `excluded` and a write get 403. |
| A token for a role whose condition names another subject | The exchange gets 403 |
| A token of a client that the provider registration does not list | The exchange gets 403 |
| A token with a damaged signature, or an expired one | The exchange gets 403 |

### Stop the provider and replace its signing key

Keep a service process alive with a previously issued session. Stop the
provider container and repeat both the allowed and denied reads in that
process. Try a fresh exchange of a still-valid token in a second process.
On Squid 19.2.0 through 19.2.2, expect HTTP 403 `AccessDenied` for the fresh exchange.
On Reef 18.2.8, Squid from 19.2.3, Tentacle and Umbrella, expect HTTP 400 `InvalidArgument`.
A shorter client deadline can expire first.
Restart the same provider and exchange a fresh token without restarting RGW.

On Squid 19.2.0 through 19.2.2, delete the provider registration **before** rotating the key.
Add a higher-priority RSA signing component and remove the old one so the JWKS publishes only the new signing key.
The new token must get 403 while the provider is absent.
This checks revocation.
It gives no assurance that RGW enforces the previous thumbprint during rotation.

On Reef 18.2.8, Squid from 19.2.3, Tentacle and Umbrella, leave the provider registered when adding a higher-priority RSA signer.
Check that the new token gets 403 while only the old thumbprint is registered.

Match the new token's `kid` to its JWKS entry and check that the certificate thumbprint changed.
On Tentacle and Umbrella use `UpdateOpenIDConnectProviderThumbprint`.
Squid returns HTTP 405 `MethodNotAllowed`, as do direct update requests on Reef 18.2.8 and Quincy 17.2.8.
On Reef 18.2.8 and Squid, delete the registration if still present and recreate it with the same issuer and client ID and the new thumbprint.
Retry the same token and read the allowed object to confirm recovery.
