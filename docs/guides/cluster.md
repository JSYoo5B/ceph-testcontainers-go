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

```golang
func TestClientSetup(t *testing.T) {
	const image = "quay.io/ceph/ceph:v20.2.5"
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
  `ErrImageCapability`, `ErrEnvironmentUnavailable`, `ErrNativeFailure`) and
  `OperationError` / `NativeFailure` details. A failed daemon start carries a
  `StartupFailure` with the daemon's state and a redacted log tail; see
  [Errors](errors.md).
