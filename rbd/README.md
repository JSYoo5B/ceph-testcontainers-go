# rbd

Prepare an initialized pool for a librbd client. Use namespaces and Cephx identities to isolate tenants, then inspect image watchers and locks after the application runs.

```go
// Error handling and cleanup omitted for brevity.
var cluster *rbd.Container
cluster, err = rbd.Run(ctx, image)

// Exercise the application.
var clients *rbd.ImageClientStatus
clients, err = rbd.ImageClients(ctx, cluster.Container, "rbd", "", imageName)
```

Use [PinImage](../docs/guides/rbd.md#follow-an-image-across-service-operations) to follow one image through rename, trash or replacement, or to compare a clone head with its original snapshot.

[RBD pools and clients](../docs/guides/rbd.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/rbd)

## Related packages

[`rbd/krbd`](krbd/README.md) · [`rbd/mirror`](mirror/README.md) · [`rbd/expect`](expect/README.md)
