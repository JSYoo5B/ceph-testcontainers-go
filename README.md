# ceph-testcontainers-go

Testcontainers for Go modules that run a real, disposable Ceph cluster for
integration tests. The cluster runs the official Ceph daemons in containers:
one MON, one MGR and two OSDs by default, plus RBD pools, CephFS filesystems
with MDS daemons, and RGW gateways when you ask for them. Tests prepare and
change the server side through typed Go APIs. Your application talks to the
cluster with its own client: go-ceph, librados, librbd, libcephfs, the Ceph CLI
or an S3 SDK.

The modules control Ceph through the CLIs inside the containers. They have no
go-ceph, librados or cgo dependency and build with `CGO_ENABLED=0`. The Ceph
daemons need no privileged mode, host disks, LVM or systemd: each OSD stores
its data in a sparse BlueStore file inside its container by default. MemStore
and memory-backed BlueStore are also available for faster disposable fixtures.

Release tags have the semantic versioning form, with one deliberate
difference from Go module convention: a deprecated public API can be removed
in a later feature release of the same v1 line once its announced grace
period has passed, so such a release is a breaking change for code that still
uses the removed API. The [release guide](docs/contributing/releasing.md#stable-versions-and-public-apis)
describes the grace period, and the release notes name every removal.
Final release notes are available with the
[published releases](https://github.com/JSYoo5B/ceph-testcontainers-go/releases).

Documentation for a published release is available at its Git tag.

## Packages

- [`ceph`](ceph/README.md): the cluster. MON, MGR and OSD topology, pools,
  Cephx identities, configuration and health, retained offline stores and
  independently bounded daemon filesystems.
  - [`ceph/diagnostics`](ceph/diagnostics/README.md): read-only diagnostics
    reports, crash metadata and secret redaction for a cluster.
  - [`ceph/expect`](ceph/expect/README.md): pure evaluations of captured
    observations against a test's stated conditions, with mismatch
    explanations.
  - [`ceph/finalize`](ceph/finalize/README.md): one ordered cleanup path with
    post-test checks, log and crash verification, a failure archive and
    `Terminate`.
  - [`ceph/preflight`](ceph/preflight/README.md): a shareable report, before
    any fixture starts, of Docker engine prerequisites and operation-specific
    image requirements. Engine checks cover block I/O and network faults, zone
    boundaries, CPU, I/O and memory limits, host networking, packet capture,
    IPv6 bridges and the RBD immutable object cache.
  - [`ceph/kernelclient`](ceph/kernelclient/README.md): the owner records of
    kernel RBD mappings and CephFS kernel mounts, and their recovery after
    the owning process is gone.
- [`rbd`](rbd/README.md): RBD pools and namespaces, image watchers and locks,
  backup and restore.
  - [`rbd/expect`](rbd/expect/README.md): pure evaluations of captured image
    lock and watcher observations and `rbd-mirror` receiver and image replay
    observations, with mismatch explanations.
  - [`rbd/mirror`](rbd/mirror/README.md): `rbd-mirror` replication between two
    clusters.
  - [`rbd/krbd`](rbd/krbd/README.md): an image mapped through the engine
    kernel's RBD client, handed to the system under test as a block device.
- [`cephfs`](cephfs/README.md): filesystems, MDS topology and data pools.
  - [`cephfs/expect`](cephfs/expect/README.md): pure evaluations of captured
    MDS rank and standby observations, with mismatch explanations.
  - [`cephfs/subvolume`](cephfs/subvolume/README.md): subvolume groups and
    subvolumes, snapshots and clones, subvolume principals and pins.
  - [`cephfs/quiesce`](cephfs/quiesce/README.md): quiesce sets over owned
    subvolumes.
  - [`cephfs/session`](cephfs/session/README.md): client sessions and session
    timeout overrides.
  - [`cephfs/snapschedule`](cephfs/snapschedule/README.md): snapshot schedules
    and their retention.
  - [`cephfs/mirror`](cephfs/mirror/README.md): snapshot mirroring between two
    clusters.
  - [`cephfs/kernelmount`](cephfs/kernelmount/README.md): a directory mounted
    through the engine kernel's CephFS client, handed to the system under test
    as a bind mount.
- [`rgw`](rgw/README.md): S3 and Swift gateways, users, tenants and quotas.
  - [`rgw/expect`](rgw/expect/README.md): pure evaluations of captured
    storage accounting and multisite data sync observations, with mismatch
    explanations.
  - [`rgw/account`](rgw/account/README.md): accounts, their quotas and root
    users.
  - [`rgw/placement`](rgw/placement/README.md): placement targets, storage
    classes and user default placement.
  - [`rgw/notification`](rgw/notification/README.md): persistent bucket
    notification queues of SUT-created topics.
  - [`rgw/multisite`](rgw/multisite/README.md): realms, zonegroups and zones,
    period transfer, sync status and sync policy.
- [`dashboard`](dashboard/README.md): the Ceph Dashboard of a cluster whose
  managers ship it, with an owned HTTPS listener and account, and the Object
  Gateway pages of one owned gateway.
- [`fault`](fault/README.md): container pause, CPU, I/O and memory limits,
  network delay, loss, rate, packet faults and endpoint interruption, zone-boundary profiles
  and damaged replicas on existing fixtures.
  [`fault/blockio`](fault/blockio/README.md) prepares an owned disposable OSD
  main device for bounded delay and EIO faults.
- [`override`](override/README.md): reversible cluster-wide changes with
  restoration handles (blocklist, full ratios, MGR modules, OSD flags, debug
  levels, central configuration, messenger policy).
- [`capture`](capture/README.md): opt-in packet capture on one container
  endpoint.

Every fixture package is a Testcontainers for Go module with one
`Run(ctx, image, opts...)`. In `ceph` and the service packages it returns a
`Container` that embeds `testcontainers.Container`; the service packages build
on `ceph`: their `Container` embeds `*ceph.Container`, and their options can be
passed to `ceph.Run` together. The two-cluster fixtures start their daemons as
Testcontainers containers on two existing clusters: `rbd/mirror` and
`cephfs/mirror` return a `*Container` that owns the whole daemon cohort and
embeds the first mirror daemon's `testcontainers.Container`, and
`rgw/multisite` returns a `*Fixture` whose `Source` and `Destination` gateways
are containers, while the `Fixture` itself embeds none. `fault`, `override`, `capture`, `ceph/diagnostics`, `ceph/preflight` and
`ceph/finalize` start no fixture of their own; they act on or observe containers that already
exist.

## Requirements

- Go 1.26 or later; use a patched toolchain. The
  repository selects Go 1.26.10 for its own checks. A consumer must select its
  own toolchain; the toolchain line of this repository does not set it.
- A Docker engine that runs Linux containers. Docker Desktop works. Host
  networking has extra requirements, described in
  [the host network guide](docs/guides/host-network.md).
- Access to pull the Ceph image and the Ryuk image.

Choose the Ceph image for your test and pass it to `Run`. The examples use
`ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all`,
a published, pruned Tentacle 20.2.4 aggregate for AMD64 and ARM64. A compatible
rebuild is published under the same tag; pass a digest reference to `Run`
when a test needs one exact build.
Explicit `ceph.ImageSet` selections use essential + client for ordinary
RADOS/RBD and add CephFS, mirror/cache or RGW images only for those features.
Runtime CI uses these dependency roles directly. Umbrella 21.2.x and Squid
19.2.x are supported too, with the differences listed in
[the releases guide](docs/guides/releases-and-images.md) and the native
defects listed in [Known release issues](docs/guides/known-release-issues.md).

## Installation

```
go get github.com/JSYoo5B/ceph-testcontainers-go/ceph@latest
```

The repository is one Go module, so this makes every package available,
`rbd`, `cephfs` and `rgw` included.

## Quick start

```golang
package app_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

func TestWithCeph(t *testing.T) {

	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := t.Context()
	cluster, err := ceph.Run(ctx, image,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "app"})),
	)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	// Give a native client the cluster's ceph.conf and an admin keyring.
	cfg, err := cluster.ConnectionConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = cfg
}
```

The service packages start a cluster with their own defaults: `rbd.Run`
creates an initialized RBD pool named `rbd`, `cephfs.Run` the filesystem
`tc-cephfs` with one active MDS, and `rgw.Run` one S3 gateway with a generated
test user. Like `ceph.Run`, each returns a partially started fixture together
with its error, so register its cleanup before checking the error:

```golang
const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
objects, err := rgw.Run(ctx, image)
testcontainers.CleanupContainer(t, objects)
if err != nil {
	t.Fatal(err)
}
gateways, err := rgw.Gateways(ctx, objects.Container)
if err != nil {
	t.Fatal(err)
}
gateway := gateways[0] // AccessKey, SecretKey and Region
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
```

To serve several services from one cluster, pass their options to `ceph.Run`:

```golang
const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
cluster, err := ceph.Run(ctx, image,
	rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	cephfs.WithFilesystems(cephfs.Config{Name: "shared"}),
	rgw.WithGateways(rgw.Config{Name: "s3"}),
)
```

## Documentation

Guides for tasks that span packages:

- [API purpose and purpose tags](docs/guides/api-purpose.md): what the API is
  for, what each purpose tag means, and how an API declares its tags.
- [Ceph cluster configuration](docs/guides/ceph-configuration.md) and
  [Ceph cluster operations](docs/guides/ceph-operations.md): the `ceph`
  concepts that span several APIs; each API is documented in its godoc.
- [Fault injection](docs/guides/fault-injection.md): stopping, pausing and
  disconnecting daemons and clients, limiting resources, delaying or dropping
  messages, fencing, full clusters and damaged replicas.
- [Offline daemon stores](docs/guides/offline-stores.md): detach an OSD or MON,
  run native tools on its retained store, checkpoint an OSD and reopen it.
- [Host network](docs/guides/host-network.md): bridge and host networking, and
  connecting native clients from the test process.
- [Docker Desktop setup](docs/guides/desktop-setup.md): finding the engine the
  tests use on macOS and Windows, sizing its VM, and an opt-in script that
  plans, applies, verifies and undoes the settings.
- [Docker Desktop modules](docs/guides/desktop-modules.md): check and load
  operator-supplied modules for kernel clients and device-mapper targets.
- [Regional zones](docs/guides/regional-zones.md): one cluster with logical
  availability zones on a single Docker engine, and delaying or cutting the
  network between the zones.
- [Releases and images](docs/guides/releases-and-images.md): supported Ceph
  releases, role images and image requirements.
- [Known release issues](docs/guides/known-release-issues.md): native defects
  of particular Ceph releases by service, with affected releases, consumer
  impact, guidance and evidence.
- [Contexts and cleanup](docs/guides/contexts-and-cleanup.md): how contexts
  bound calls, what each fixture owns, and how to restore temporary changes.
- [Running native commands](docs/guides/native-commands.md): how to do anything
  the typed API does not cover with the Ceph CLIs inside the containers.
- [Fixtures for Messenger client tests](docs/guides/messenger-client-fixtures.md):
  the profiles, daemon controls and differences for testing a Messenger client
  implementation against native daemons.
- [Classified errors](docs/guides/errors.md): telling a refused request, a
  feature the release lacks, a missing image tool, an engine limit and a
  failed native command apart with `errors.Is` and `errors.As`.
- [Bug compatibility](docs/guides/bug-compatibility.md): the registered
  `ceph_bug_<id>` tags.

For contributors:

- [Contributing](CONTRIBUTING.md): reporting a problem, proposing a change,
  the first checks without Docker and when native evidence is needed.
- [Testing](docs/contributing/testing.md): running and writing unit and
  integration tests.
- [CI](docs/contributing/ci.md): the GitHub Actions workflows and how to read a
  failing batch.
- [Preparing a release](docs/contributing/releasing.md): the scope, evidence
  and publication checks for a candidate.
- [Bug compatibility tags](docs/contributing/bug-compatibility.md): the
  policy for adding, selecting and retiring a `ceph_bug_<id>` tag.

## Related projects

[ceph-testcontainers-images](https://github.com/JSYoo5B/ceph-testcontainers-images)
checks Ceph images against the requirements of these modules and publishes
smaller role images (essential, client, cephfs, rbd-aux, rgw, and the aggregate all) extracted from the official
images.

## License

The modules are licensed under the [MIT License](LICENSE), like Testcontainers
for Go.

They do not contain or link Ceph. Tests pull the Ceph container images at run
time and run the daemons and CLIs inside them; Ceph in those images is under
its own licenses, mainly LGPL-2.1 and LGPL-3.0 with some GPL-2.0 parts. Any
image a test selects, through the image argument of `Run` or an image option,
keeps the licenses of whoever publishes it.
