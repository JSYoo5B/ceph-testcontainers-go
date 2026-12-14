# override

Change a setting for part of a test. Keep the handle so you can restore the previous value before the next phase.

```go
// Error handling and cleanup omitted for brevity.
var change *override.ConfigHandle
change, err = override.SetConfig(ctx, cluster, setting)

// Exercise the application.
change.Restore(cleanupCtx)
```

[Temporary cluster settings](../docs/guides/override.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/override)

## Related packages

[`ceph`](../ceph/README.md) · [`fault`](../fault/README.md)
