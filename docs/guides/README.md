# User guides

Start with [a disposable cluster](cluster.md) or choose the operation you
need. For a test that combines several operations, see [best practices](../best-practices/README.md).
The [walkthroughs](../../walkthrough/README.md) are complete tests that you can run and change.

See [Purpose tags](../concepts/api-purpose.md#purpose-tags) for how to read the purpose of a public operation.

## Prepare the environment

- [Choose a release and image](releases-and-images.md#choosing-an-image) and check [which compatibility tags your build needs](bug-compatibility.md#choosing-tags-for-your-build).
- [Check the engine and images](ceph-preflight.md) before starting a fixture.
- [Choose a network for remote Docker Engine or Podman](remote-docker-and-podman.md).
- [Configure Docker Desktop](desktop-setup.md) and [load kernel modules](desktop-modules.md) when needed.

## Connect the application

- [Configure the cluster](ceph-configuration.md) and [combine services](ceph-configuration.md#service-packages).
- [Describe a fixture in YAML or JSON](fixture-files.md) and [decode it](cluster.md#fixture-configuration-files).
- Choose [a container on the bridge](host-network.md#bridge-mode-clients-in-containers) or [a native client in the test process](host-network.md#connecting-from-the-test-process).
- [Expose the Dashboard](dashboard.md) or [run native commands](native-commands.md).
- [Choose fixtures for a Messenger client](messenger-client-fixtures.md).

## Prepare storage and gateways

- **Block storage** — [RBD pools and clients](rbd.md), [kernel mappings](rbd-krbd.md) and [mirroring](rbd-mirror.md).
- **Filesystems** — [CephFS](cephfs.md), [subvolumes](cephfs-subvolume.md), [kernel mounts](cephfs-kernelmount.md), [sessions](cephfs-session.md), [quiesce sets](cephfs-quiesce.md), [snapshot schedules](cephfs-snapschedule.md) and [mirroring](cephfs-mirror.md).
- **Object storage** — [gateways](rgw.md), [accounts](rgw-account.md), [placement](rgw-placement.md), [notifications](rgw-notification.md) and [multisite](rgw-multisite.md).

## Change operating conditions

- [Manage daemons](ceph-operations.md), [inspect offline stores](offline-stores.md) or [override a setting temporarily](override.md).
- [Choose a fault and its recovery path](fault-injection.md), [apply it to a running fixture](fault.md) or [prepare an OSD for block I/O faults](fault-blockio.md).
- [Separate logical zones](regional-zones.md), [adjust daemon timing](daemon-timing.md) or [control OSD startup calibration](osd-startup-benchmark.md).

## Observe and verify

- [Watch changes](contexts-and-cleanup.md#watching-state) or [capture packets](capture.md).
- Compare captured observations with expectations for [the cluster](ceph-expect.md), [RBD](rbd-expect.md), [CephFS](cephfs-expect.md), [RGW](rgw-expect.md) or [a packet capture](capture.md#checking-one-segment).
- [Collect diagnostics](ceph-diagnostics.md) or [verify the cluster at teardown](ceph-finalize.md).

## Handle failures and cleanup

- [Classify an error](errors.md) and check [release-specific compatibility](bug-compatibility.md).
- When startup returns [a handle and an error](contexts-and-cleanup.md#handles-returned-with-errors), [collect evidence before teardown](contexts-and-cleanup.md#collect-diagnostics-before-cleanup).
- [Retry cleanup](contexts-and-cleanup.md#partial-failures-and-retries) or [recover orphaned kernel resources](ceph-kernelclient.md).
