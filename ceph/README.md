# Ceph

The `ceph` package starts a disposable Ceph cluster and lets your test
control and observe it independently of your application. By default, one
MON, one MGR and two OSDs run in separate containers on one Docker engine.
[RBD](../rbd/README.md), [CephFS](../cephfs/README.md) and [RGW](../rgw/README.md)
build on the same cluster.

## Creating and cleaning up a cluster

Choose a Ceph image and describe the cluster your test needs.
Register cleanup before checking the error so a partially started cluster
is cleaned up too.

```go
// Error handling omitted throughout these snippets.
var cluster *ceph.Container
cluster, err = ceph.Run(ctx, image,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.
		WithOSDCount(3).
		WithPools(ceph.PoolConfig{Name: "app-data", Application: "rados"})),
)
testcontainers.CleanupContainer(t, cluster)
```

[Cluster configuration](../docs/guides/ceph-configuration.md) ·
[Choosing an image](../docs/guides/releases-and-images.md#choosing-an-image) ·
[Contexts and cleanup](../docs/guides/contexts-and-cleanup.md)

## Controlling the cluster

Use the cluster to change the topology or get handles to individual daemons.
For example, stop an OSD and restart it with its data intact.

```go
var osds []*ceph.OSDContainer
osds, err = cluster.OSDs(ctx)

osds[0].Stop(ctx, nil)
// Exercise your application with one OSD offline.
osds[0].Start(ctx)
```

[Cluster operations](../docs/guides/ceph-operations.md) ·
[Fault injection](../docs/guides/fault-injection.md) ·
[Temporary overrides](../override/README.md) ·
[Native commands](../docs/guides/native-commands.md)

## Observing and verifying state

Read [daemon counters and OSD histograms](../docs/guides/native-commands.md#daemon-counters)
to check where work was recorded.

Use an observer to wait for a condition or capture a snapshot.
For example, after restarting the OSD, wait for the cluster to become clean
and inspect the OSD states.

```go
var observer *ceph.Observer
observer, err = ceph.Observe(cluster)
observer.WaitForClean(ctx)

var states []ceph.OSDState
states, err = observer.OSDStates(ctx)
```

Compare a snapshot with [expected conditions](expect/README.md) or
[watch changes](../docs/guides/contexts-and-cleanup.md#watching-state) while
your application runs. Before teardown you can [collect diagnostics](diagnostics/README.md)
or [run final checks](finalize/README.md).

To select an OSD for a fault, ask the pool for the
[object placement](../docs/guides/fault-injection.md#choosing-the-osd-that-serves-an-object)
at the current OSDMap epoch. Pass the namespace and the object name separately.
A mapping exists even before a write, so use the application client to check
the stored bytes.

## Connecting a client

Your application uses its usual Ceph client. For a container on the default
bridge network, `WithClient` joins the cluster network and supplies
`ceph.conf` and a keyring.

```go
var app *testcontainers.DockerContainer
app, err = testcontainers.Run(ctx, appImage, cluster.WithClient())
```

With [host networking](../docs/guides/host-network.md#connecting-from-the-test-process),
you can get the connection details for a native client in the test process.

```go
var cfg ceph.ConnectionConfig
cfg, err = cluster.ConnectionConfig(ctx)
```

This call supplies admin credentials.
For a [restricted client](../docs/guides/host-network.md#restricted-client-files) created with `cluster.CreateClient`, use `client.CurrentConnectionConfig(ctx)` before starting each new process.

## Further reading

- [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/ceph)
- [Running a Ceph cluster](../docs/guides/cluster.md)
- [User guides](../docs/guides/README.md)

## Related packages

[`ceph/preflight`](preflight/README.md) · [`ceph/expect`](expect/README.md) · [`ceph/diagnostics`](diagnostics/README.md) · [`ceph/finalize`](finalize/README.md) · [`ceph/kernelclient`](kernelclient/README.md)
