# capture

Record traffic at a container endpoint while the application runs. Stop the session before removing the target and collect the capture for analysis.

```go
// Error handling and cleanup omitted for brevity.
var session *capture.Session
session, err = capture.Start(ctx, target, request)
```

[Packet capture](../docs/guides/capture.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/capture)

## Related packages

[`fault`](../fault/README.md) · [`ceph/diagnostics`](../ceph/diagnostics/README.md)
