# Running a Ceph cluster

A cluster starts with one MON, one MGR and two OSDs on an isolated Docker
network. Each OSD uses a sparse BlueStore file. The daemons need neither
systemd nor LVM. The application uses its own client, while the test can
independently inspect the state left in Ceph.

For [remote Docker Engine or Podman](remote-docker-and-podman.md), check client reachability and helper prerequisites before choosing a network.

## Usual order of use

1. Choose an [image](releases-and-images.md#choosing-an-image) and the
   [topology and services](ceph-configuration.md) your test needs. Register
   cleanup immediately, including for a [partial start](contexts-and-cleanup.md#handles-returned-with-errors).
2. Create the pools and identities the application expects. Wait for clean
   placement groups before the first client I/O. Give the application only
   the capabilities it needs.
3. [Connect the client](host-network.md) where it runs. A native client
   needs to reach the addresses advertised in the cluster maps.
4. Exercise the application and [observe the cluster](contexts-and-cleanup.md#watching-state).
   If the test needs a [fault](fault-injection.md), first capture a baseline
   so the test can distinguish recovery from a replacement. Compare the
   resulting evidence with [explicit expectations](ceph-expect.md).
5. [Collect evidence](ceph-diagnostics.md) while the client still exists.
   Remove clients before the cluster. Use [final checks](ceph-finalize.md)
   when teardown also needs to evaluate logs or retain an archive.

```go
func TestClientSetup(t *testing.T) {
	const image = "quay.io/ceph/ceph:v20.2.6"
	ctx := t.Context()
	cluster, err := ceph.Run(ctx, image,
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "app-data", Application: "rados"})),
	)
	testcontainers.CleanupContainer(t, cluster) // also owns a partial cluster
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil { // Run does not wait for clean PGs
		t.Fatal(err)
	}
	// The client image must contain the tools the test uses. WithClient joins
	// the cluster network and copies ceph.conf and the admin keyring.
	client, err := testcontainers.Run(ctx, image, cluster.WithClient(), ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, client) // registered later, so removed first
	if err != nil {
		t.Fatal(err)
	}
	// ... run the system under test against the client, then check the result,
	// for example with ceph.Observe(cluster) or the client's own reads.
}
```

Starting a cluster takes tens of seconds and pulls a large image the first time;
give `go test` a generous `-timeout` when several clusters run in one package.

Use [daemon operations](ceph-operations.md) to change topology,
[temporary overrides](override.md) for reversible settings and
[native commands](native-commands.md) when the typed API does not cover
a task. For small functional OSDs, consider [startup calibration](osd-startup-benchmark.md).
To direct a fault at a serving OSD, see [placement and faults](fault-injection.md).

## Concepts and limits

- **Isolation.** By default, call `Run` for each test and create the pools,
  namespaces and identities it needs. Stop clients the test attached before the
  cluster is terminated, and use a fresh bounded context in cleanups:
  `t.Context()` has ended by then. Keep non-nil handles returned with errors;
  an uncertain operation may still own a resource. See
  [Contexts and cleanup](contexts-and-cleanup.md) and the explicit
  [shared cluster pattern](contexts-and-cleanup.md#sharing-one-cluster-across-tests).
- **Configuration composition.** A grouped value records which fields were set;
  a later call in one value replaces an earlier one, and two carriers that set
  the same field are refused, even when they agree.
- **Images.** One aggregate image supplies every role by default; an `ImageSet`
  selects essential, client, CephFS, RBD-aux and RGW images separately, and a
  missing optional role never falls back. Its MGR role is the one with a
  default: every manager runs the essential image unless `ImageSet.MGR`
  selects another, such as the official image or one with additional modules. See
  [Releases and images](releases-and-images.md).
- **Networks.** Bridge mode by default: only MON `a` (and RGW gateways, and
  the MGRs with `WithManagerPorts` for a host-side client of a module
  listener such as the Dashboard) publishes ports, so native
  RADOS, RBD and CephFS clients run in a `WithClient` container. Host mode lets
  a process on a Linux Docker host connect directly. IPv6, dual-stack and a
  separate cluster network are bridge-mode options.
- **Placement is logical.** All daemons share one Docker engine; CRUSH hosts,
  racks and zones test placement rules, not physical failure tolerance. Default
  OSD files are sparse; full ratios exercise Ceph admission policy. For actual
  filesystem ENOSPC, select an
  [independently bounded daemon filesystem](fault-injection.md#exhausting-an-isolated-daemon-filesystem).
- **Regional zones.** `WithZoneConfig` places one cluster's daemons and clients
  in logical availability zones with an owned routed boundary between them,
  which `fault.ApplyZoneProfile` delays or cuts and `Container.Zones` reports;
  `Container.WithZone` places a client or service daemon. See
  [Regional zones](regional-zones.md).
- **Fixture defaults** differ from a stock cluster (small pools, PG
  autoscaling off, replica-1 pools allowed, faster MGR stats); the
  [configuration guide](ceph-configuration.md#fixture-defaults-that-differ-from-a-stock-cluster)
  lists them.
- **Errors** carry categories (`ErrInvalidRequest`, `ErrUnsupported`,
  `ErrNotImplemented`, `ErrImageCapability`, `ErrEnvironmentUnavailable`, `ErrNativeFailure`) and
  `OperationError` / `NativeFailure` details. A failed daemon start carries a
  `StartupFailure` with the daemon's state and a redacted log tail; see
  [Errors](errors.md).

## Fixture configuration files

Import `github.com/JSYoo5B/ceph-testcontainers-go/config` to decode YAML or JSON.
See [Editing fixture files](fixture-files.md) for syntax and schema selection.
A document can also [name values that the test supplies in Go](fixture-files.md#supply-go-values-by-name) or [describe a mirror between two clusters](fixture-files.md#decode-a-mirror-document).
Copy a file from `config/examples` at your module's Git tag into your test package.
The module cache does not populate your working directory.
Each YAML file below has a JSON equivalent beside it, such as `hosts.fixture.json`.

| File | Expected cluster with ceph.Run |
| --- | --- |
| [minimal.fixture.yaml](../../config/examples/minimal.fixture.yaml) | One MON, one MGR, two OSDs and no requested service |
| [quorum.fixture.yaml](../../config/examples/quorum.fixture.yaml) | One MON only. Use `WaitForQuorum` because `WaitForClean` needs a manager. |
| [hosts.fixture.yaml](../../config/examples/hosts.fixture.yaml) | Three MONs, one MGR and three OSDs on logical CRUSH hosts h1 through h3, with app-data replicated 3/2 across hosts on one Docker engine |
| [regions.fixture.yaml](../../config/examples/regions.fixture.yaml) | Three MONs, two managers and three OSDs spread across east, west and central with separate public and cluster networks, zone replication 3/2 and a routing helper. Includes tc-cephfs with standby replay and two RGW gateways (default and edge). Supply CephFS and RGW role images alongside essential and client. |
| [stretch.fixture.yaml](../../config/examples/stretch.fixture.yaml) | Three MONs, two managers and two OSD hosts in each of east and west, with stretch mode enabled and MON c in the witness zone as tiebreaker. The objects pool is replicated 4/2 with two copies per site. |
| [volumes.fixture.yaml](../../config/examples/volumes.fixture.yaml) | Ordinary daemon counts and an initialized RBD pool named volumes |

Use a reachable Docker engine and a supported [aggregate image or role set](releases-and-images.md#choosing-an-image).
Supply Essential for the daemons and Client for client commands when using separate roles.
Add CephFS or RGW for those services.
Images, helper images, credentials and network access stay with the caller.
Use bridge mode for regional zones.

In a Go test with context ctx and caller image img, load volumes.fixture.yaml like this.

```go
data, err := os.ReadFile("volumes.fixture.yaml")
if err != nil {
	t.Fatal(err)
}
opt, err := config.Decode(data)
if err != nil {
	t.Fatal(err)
}
cluster, err := ceph.Run(ctx, img, opt)
if cluster != nil {
	testcontainers.CleanupContainer(t, cluster)
}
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
if _, err := rbd.ListNamespaces(ctx, cluster, "volumes"); err != nil {
	t.Fatal(err)
}
```

Rename volumes to images in both the file and the client call to test a different pool.
A generic pool with application rbd alone does not initialize its metadata.
Pass `ceph.WithConfigFile(path)` alongside opt for [native settings](ceph-configuration.md#reserved-bootstrap-keys).
Reserved keys still fail before startup.
Use disjoint Go options for omitted fields.
An explicit selection owns its setting even when equal to the default.
For example, adding `OSDCount: 3` beside InitialOSDs in hosts.fixture.yaml fails Decode with `$.Cluster: choose a positive OSDCount, NoInitialOSDs true or nonempty InitialOSDs`.

### Multiple zones

For one regional cluster, use regions.fixture.yaml with the same Decode and ceph.Run sequence.
Its `ZoneConfig` object declares the network boundaries, quorum zone and per-daemon placements.
Each OSD's Zone selects both its network and CRUSH bucket.
Use IPv4 bridge networking with the declared netem helper and NET_ADMIN support.
Attach each client with both `cluster.WithClient()` and `cluster.WithZone("east")` or another declared zone.
The regional pool can then serve a write from east and a read from west.

Zones and a quorum zone never enable Ceph stretch mode by themselves.
Set `ZoneConfig.StretchMode` to the name of the tiebreaker MON, as stretch.fixture.yaml does, for a layout that meets the [stretch mode requirements](regional-zones.md#stretch-mode).

For RGW multisite, start independent fresh storage clusters without gateways, using minimal.fixture.yaml once per site.
Register their cleanup first.
Read [realm.fixture.yaml](../../config/examples/realm.fixture.yaml) and bind its logical references to those handles.
This example creates two zonegroups, each with its own master, and makes us the metadata master group even though eu is declared first.

```go
data, err := os.ReadFile("realm.fixture.yaml")
if err != nil {
	t.Fatal(err)
}
opt, err := config.DecodeMultisite(data, config.MultisiteBindings{Clusters: map[string]*ceph.Container{
	"america": america,
	"europe":  europe,
}})
if err != nil {
	t.Fatal(err)
}
fixture, err := multisite.Run(ctx, gatewayImage, opt)
if fixture != nil {
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := fixture.Terminate(cleanup); err != nil {
			t.Error(err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
if len(fixture.Zones()) != 2 {
	t.Fatal("expected two zones")
}
```

For two zones sharing object data, put both in one zonegroup instead.

```json
{
  "cephtestcontainers": "v1",
  "RGWMultisite": {
    "TopologyConfig": {
      "Zonegroup": "global",
      "MetadataMaster": "east",
      "Zones": [
        {"Name": "east", "Cluster": "america"},
        {"Name": "west", "Cluster": "europe"}
      ]
    }
  }
}
```
