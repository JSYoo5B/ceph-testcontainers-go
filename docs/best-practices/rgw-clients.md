# S3 and Swift clients, gateway endpoints and TLS

These examples run with the [setup](rgw-s3.md) of RGW S3 and use its [helpers](rgw-s3.md#helpers)
`startCluster`, `applyConfig`, `newS3Client` and `userClient`.

## Test an S3 client with the AWS SDK for Go

The gateway's own test user (`gateway.AccessKey`, `gateway.SecretKey`) is
enough for a single principal. Create one user per principal when the test
checks permissions between users. A user's credentials are key handles:
`User.CreationKey` is the key pair its creation generated.

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}

clients := map[string]*s3.Client{}
for _, id := range []string{"owner", "reader"} {
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	clients[id] = userClient(t, endpoint, gateway.Region, user)
}
// clients["owner"] creates a bucket and a bucket policy;
// clients["reader"] checks access denied, then granted.
```

Notes:

- Always use path-style addressing. Virtual-hosted-style bucket names would
  need DNS for every bucket.
- Sign with `gateway.Region` (`Config.Region`, `us-east-1` by default).
- Versioning, multipart uploads, ACLs, bucket policies and object lock need no
  server preparation. Object lock must be enabled when the bucket is
  created (`ObjectLockEnabledForBucket: aws.Bool(true)`).
- Tenant users address buckets of their own tenant by plain name. Path-style
  requests reach a bucket in another tenant as `tenant:bucket`.
- Recent AWS SDK releases add CRC checksums to uploads by default. If a gateway
  rejects such requests, set `RequestChecksumCalculation:
  aws.RequestChecksumCalculationWhenRequired` and `ResponseChecksumValidation:
  aws.ResponseChecksumValidationWhenRequired` in `s3.Options`.
- Printing a gateway, user or key handle never writes keys. `Gateway.Admin`
  output can contain them; keep it out of test logs.
- Test conditional writes, SSE-C multipart completion and SigV4 headers against the [Ceph image](../guides/releases-and-images.md#choosing-an-image) your service uses.

## Run several gateways in one zone

Gateways of one cluster serve the same data. This tests client failover between
endpoints, or credentials shared by several gateways:

```go
cluster, err := rgw.Run(ctx, cephImage,
	rgw.WithGateways(
		rgw.Config{Name: "a"},
		rgw.Config{Name: "b", SkipUserCreation: true},
	),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
gateways, err := rgw.Gateways(ctx, cluster.Container)
if err != nil {
	t.Fatal(err)
}
// gateways is sorted: a, b
a, b := gateways[0], gateways[1]
// Write through a with a's test user, read through b with the same keys.

// Remove a; b keeps serving users, buckets and objects.
if err := a.Remove(ctx); err != nil {
	t.Fatal(err)
}
endpoint, err := b.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Read the objects written through a from endpoint with a's keys; b skipped
// user creation and has none of its own.
_ = newS3Client(endpoint, b.Region, a.AccessKey, a.SecretKey)
```

Users, accounts and placement handles belong to the cluster, not to one
gateway: their operations run through any running gateway of their scope, so
they keep working after the gateway that created them is removed.

The package has no load balancer. When the SUT must keep one URL while the
gateway behind it stops, the test runs its own TCP forwarder in front of two
gateways; see the
[stable endpoint recipe](../guides/rgw.md#stable-endpoint-across-gateways).

## Swift and S3 on the same gateway

The Swift API is served under `/swift` next to S3. With
`rgw_swift_account_in_url=true`, storage URLs include the account
(`/swift/v1/AUTH_<uid>`):

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_swift_account_in_url", Value: "true"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app"})
if err != nil {
	t.Fatal(err)
}

// A Swift subuser with its own key.
const swiftKey = "swift-test-secret"
swiftUser := user.ID() + ":swift"
if _, err := gateway.Admin(ctx, "subuser", "create", "--uid", user.ID(),
	"--subuser", swiftUser, "--access", "full",
	"--key-type", "swift", "--secret", swiftKey); err != nil {
	t.Fatal(err)
}

endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/auth", nil)
req.Header.Set("X-Auth-User", swiftUser)
req.Header.Set("X-Auth-Key", swiftKey)
resp, err := http.DefaultClient.Do(req)
if err != nil {
	t.Fatal(err)
}
resp.Body.Close()
token := resp.Header.Get("X-Auth-Token")
storage, err := url.Parse(resp.Header.Get("X-Storage-Url"))
if err != nil {
	t.Fatal(err)
}
// Use endpoint + storage.Path for container and object requests with the
// X-Auth-Token header. The host in X-Storage-Url may be an internal address.
list, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+storage.Path, nil)
if err != nil {
	t.Fatal(err)
}
list.Header.Set("X-Auth-Token", token)
listed, err := http.DefaultClient.Do(list)
if err != nil {
	t.Fatal(err)
}
listed.Body.Close() // 200 or 204 with the account's containers
```

Objects written through Swift are readable through S3 with the user's S3 keys,
and the other way round. `subuser rm --subuser <uid>:swift --purge-keys`
revokes the Swift key; tokens issued earlier stop working.

Ceph's default `rgw_enable_apis` already includes the S3, Swift, STS, IAM and
admin APIs. If you set the option, list every API the test uses (for example
`s3,swift,swift_auth,sts,iam,admin,notifications`). Moving Swift to the root
prefix (`rgw_swift_url_prefix=/`) cannot be combined with S3 on the same
gateway. Swift large objects, temporary URLs and Keystone catalogues are out
of scope.

## Native HTTPS endpoint

`Config.TLS` starts Beast's HTTPS listener next to HTTP, without a proxy. The
certificate must name the host that `S3SecureEndpoint` returns: `localhost` or
`127.0.0.1` for a local Docker engine, or the address given with
`NetworkConfig.WithHostAddress`.

```go
// A test CA and a server certificate for localhost.
caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
now := time.Now()
ca := &x509.Certificate{
	SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
	NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
	IsCA: true, BasicConstraintsValid: true,
	KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
}
caDER, _ := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
leaf := &x509.Certificate{
	SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"},
	DNSNames:    []string{"localhost"},
	IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	NotBefore:   now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
	KeyUsage:    x509.KeyUsageDigitalSignature,
	ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
}
leafDER, _ := x509.CreateCertificate(rand.Reader, leaf, ca, &leafKey.PublicKey, caKey)
keyDER, _ := x509.MarshalPKCS8PrivateKey(leafKey)
caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
chainPEM := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), caPEM...)
keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

gateway, err := rgw.Start(ctx, cluster, rgw.Config{
	Name: "secure",
	TLS:  &rgw.TLSConfig{CertificatePEM: chainPEM, PrivateKeyPEM: keyPEM},
})
if err != nil {
	t.Fatal(err)
}
secureEndpoint, err := gateway.S3SecureEndpoint(ctx)
if err != nil {
	t.Fatal(err)
}

roots := x509.NewCertPool()
roots.AppendCertsFromPEM(caPEM)
client := s3.New(s3.Options{
	BaseEndpoint: aws.String(secureEndpoint),
	Region:       gateway.Region,
	Credentials:  credentials.NewStaticCredentialsProvider(gateway.AccessKey, gateway.SecretKey, ""),
	UsePathStyle: true,
	HTTPClient: &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots},
	}},
})
// Give the SUT secureEndpoint and caPEM; client checks the listener here.
if _, err := client.ListBuckets(ctx, &s3.ListBucketsInput{}); err != nil {
	t.Fatal(err)
}
```

The HTTP endpoint (`S3Endpoint`) keeps working and serves the same data on a
different port. A client without the CA fails certificate verification.
Startup checks that the listener presents the configured certificate.
`NetworkConfig.WithMessengerMode` encrypts Ceph messenger traffic only; it
does not enable HTTPS. See Ceph's
[Beast frontend options](https://docs.ceph.com/en/tentacle/radosgw/frontends/#beast).

### Replace the certificate

A test of how the SUT meets a renewed certificate or a changed CA replaces
the material of the running gateway. Beast loads its certificate only when it
starts, so `ReplaceTLS` restarts the gateway:

```go
// renewedChainPEM and renewedKeyPEM are a new certificate and key, signed by
// the same or a new CA.
if err := gateway.ReplaceTLS(ctx, rgw.TLSConfig{
	CertificatePEM: renewedChainPEM, PrivateKeyPEM: renewedKeyPEM,
}); err != nil {
	t.Fatal(err)
}
// Resolve the endpoint again: in bridge mode the restart can map a new port.
secureEndpoint, err := gateway.S3SecureEndpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Give the SUT the new CA the way it reads its configuration, then assert
// with its new requests.
_ = secureEndpoint
```

- During the restart the gateway refuses connections. Connections established
  before are closed, not moved to the new certificate, and a request in flight
  can fail with an unknown outcome. Only new connections see the new
  certificate.
- `ReplaceTLS` changes no client configuration; trust is the SUT's own.
- When the gateway stopped and fails to start, the error is returned with the
  new material installed and no rollback. To return to the previous
  certificate, call `ReplaceTLS` with it again, which restarts the gateway once
  more.
