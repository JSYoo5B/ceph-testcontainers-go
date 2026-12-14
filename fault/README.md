# fault

Change the conditions around a running daemon or client. Choose a process pause, network interruption or resource limit according to what its peers should experience.

```go
// Error handling and cleanup omitted for brevity.
var pause *fault.PauseLease
pause, err = fault.Pause(ctx, cluster, target)

// Exercise the application.
pause.Resume(cleanupCtx)
```

[Injecting faults](../docs/guides/fault.md) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/fault)

## Related packages

[`fault/blockio`](blockio/README.md) · [`override`](../override/README.md) · [`capture`](../capture/README.md)
