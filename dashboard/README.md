# dashboard

Expose the Dashboard on a cluster whose managers provide the module. Use the returned HTTPS address and account to test a Dashboard client.

```go
// Error handling and cleanup omitted for brevity.
var ui *dashboard.Dashboard
ui, err = dashboard.Start(ctx, cluster, config)
```

[Ceph Dashboard](../docs/guides/dashboard.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/dashboard)

## Related packages

[`ceph`](../ceph/README.md) · [`rgw`](../rgw/README.md)
