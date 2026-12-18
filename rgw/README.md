# rgw

Start an S3 or Swift gateway. Pass its endpoint and credentials to the application, then inspect the resulting user or bucket state.

```go
// Error handling and cleanup omitted for brevity.
var cluster *rgw.Container
cluster, err = rgw.Run(ctx, image)

var gateways []*rgw.Gateway
gateways, err = rgw.Gateways(ctx, cluster.Container)

var endpoint string
endpoint, err = gateways[0].S3Endpoint(ctx)
```

[Object gateways](../docs/guides/rgw.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rgw)

## Related packages

[`rgw/account`](account/README.md) · [`rgw/placement`](placement/README.md) · [`rgw/notification`](notification/README.md) · [`rgw/multisite`](multisite/README.md) · [`rgw/expect`](expect/README.md)
