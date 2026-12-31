# ceph-testcontainers-go

Use Testcontainers for Go to run real Ceph clusters in your integration tests.

Start a disposable cluster, prepare the state your test needs and reproduce
failures. Your application connects with its usual client. Your
test can independently observe and verify what changed in Ceph.

```go
// Error handling and cleanup omitted for brevity.

// Create a cluster with RBD, CephFS and S3.
cluster, err := ceph.Run(ctx, image,
    ceph.WithClusterConfig(ceph.ClusterConfig{}.
        WithMonitorCount(3).
        WithOSDCount(5)),
    rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
    cephfs.WithFilesystems(cephfs.Config{Name: "shared"}),
    rgw.WithGateways(rgw.Config{Name: "s3"}),
)

// Stop an OSD while your application is running.
osds, err := cluster.OSDs(ctx)
osds[0].Stop(ctx, nil)

// ... exercise your application with one OSD offline ...

// Restart the OSD and wait for the cluster to recover.
osds[0].Start(ctx)
observer, err := ceph.Observe(cluster)
observer.WaitForClean(ctx)
```

The modules have no dependency on go-ceph, librados or cgo. The default
cluster runs without dedicated host disks or privileged containers.

## Getting started

You need Go 1.26 or later and a Docker engine that runs Linux containers.
Docker Desktop works too. The engine needs access to pull the Ceph and Ryuk
images.

```sh
go get github.com/JSYoo5B/ceph-testcontainers-go/ceph@latest
```

All packages belong to one Go module.

To see a complete test first, try the [Walkthroughs](walkthrough/README.md).
Each one runs a familiar client against a disposable cluster and checks the
result in Ceph.

Whichever service you use, we recommend starting with [ceph](ceph/README.md).
It covers cluster configuration and lifecycle, daemon control, client
connections and state observations shared across services.

| Package | What you can test |
| --- | --- |
| [ceph](ceph/README.md) | Cluster operations, RADOS and combinations of Ceph services |
| [rbd](rbd/README.md) | RBD block storage |
| [cephfs](cephfs/README.md) | CephFS file storage |
| [rgw](rgw/README.md) | Object storage through S3 and Swift |

Each package guide includes examples and links to related features.
You can start each service on its own or combine several on one cluster.

Additional packages: [`capture`](capture/README.md) · [`config`](config/README.md) · [`dashboard`](dashboard/README.md) · [`fault`](fault/README.md) · [`override`](override/README.md)

## Documentation

Browse [all documentation](docs/README.md) or jump to
[connecting a client](docs/guides/host-network.md),
[reproducing and undoing a fault](docs/guides/fault-injection.md) or
[handling a partial startup](docs/guides/contexts-and-cleanup.md#handles-returned-with-errors).

- [User guides](docs/guides/README.md) cover test setup, scenarios, observations, assertions and troubleshooting.
- [Best practices](docs/best-practices/README.md) show how to combine features in a test.
- [Ceph releases and images](docs/guides/releases-and-images.md#choosing-an-image) helps you choose a supported release and image layout.
- [API design principles](docs/concepts/api-purpose.md) explain what the library is for and how that shapes its API.
- [Versioning and compatibility](docs/contributing/releasing.md#stable-versions-and-public-apis) explains when deprecated APIs can be removed, including within v1.

For documentation matching a published version, browse its Git tag.
See the [release notes](https://github.com/JSYoo5B/ceph-testcontainers-go/releases)
for changes in each version.

## Contributing

We welcome bug reports, ideas for features and test scenarios, and code
contributions. The [contributing guide](CONTRIBUTING.md) explains how to
find your way around the project, write tests and verify your changes.

## License

Like Testcontainers for Go, this project uses the [MIT License](LICENSE).

The modules do not contain or link against Ceph. The container images pulled
at test time and the software they contain retain their respective licenses.

## Related projects

### [ceph-testcontainers-images](https://github.com/JSYoo5B/ceph-testcontainers-images)

This project provides smaller role images derived from official Ceph images
and extension images for fault injection. You can also check whether your
own images meet the requirements of these modules.
