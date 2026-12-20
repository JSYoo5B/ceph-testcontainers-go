# Remote Docker Engine and Podman on Linux

Choose the network for the client that will use Ceph.
An S3 client needs a route to one gateway.
A native Ceph client bootstraps through a monitor and then connects directly to the addresses in the cluster maps.

## Remote Docker Engine

Check three paths independently when the test process runs on a different machine from the daemon.

| Path | What to configure | What success tells you |
| --- | --- | --- |
| Engine API | Set `DOCKER_HOST` to the client endpoint or set `tc.host` in `~/.testcontainers.properties`, which takes precedence. | Testcontainers can manage containers on that engine. |
| Published ports | Allow connections from the test process to the mapped ports. Set `TESTCONTAINERS_HOST_OVERRIDE` to a reachable engine hostname or IP if discovery gives the wrong host. | In bridge mode the cluster can become ready and the test can write and read objects through the [RGW](rgw.md) mapped port returned by `gateway.S3Endpoint(ctx)`. |
| Ceph traffic | Make the advertised MON and OSD addresses reachable from the client, including in [host mode](host-network.md). | Reaching the MON lets the client bootstrap. Data I/O also needs the OSD routes. |

If you use a Docker context, compare the endpoint in `docker context inspect` with the one selected for the test.
The [Desktop setup script](desktop-setup.md#find-the-engine-your-tests-use) falls back to the current Docker context.
Make the test endpoint explicit to avoid selecting a different daemon.

When forwarding a Unix socket, point `DOCKER_HOST` at the forwarded socket URI on the client.
Set `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE` to the socket path **on the daemon host** so Ryuk, the cleanup container, can mount it.
The socket forward carries API calls only.

### Connecting a native client

In bridge mode the remote test process timed out on both advertised MON ports even though the cluster was ready and S3 requests succeeded.
The host override for mapped ports leaves the MON and OSD bridge addresses unchanged.
Unless you route that network, use these options together in `ceph.Run` for a native client in the test process.

```go
ceph.WithHostNetwork(),
ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithHostAddress("192.0.2.10")),
```

Replace the example IPv4 address with one assigned to the engine host and reachable from the test process.
Allow access to the reserved MON ports and the dynamic public ports that Ceph advertises for OSDs.
Use the same address for `preflight.Request.HostAddress` when checking host networking.

With the default loopback address the engine can bind a port while the test process dials its own network namespace.
[Run checks the path twice](host-network.md#run-time-verification-and-errhostnetworkunavailable).
Before creating `mon.a`, even with a volume-backed store, the test process must receive the reservation's unique banner on the reserved v2 port.
Once the MON starts, the test process checks its live messenger v2 banner.
Neither probe authenticates a client or tests an OSD route.

#### What worked across network namespaces

On Linux with Docker Engine 29.9.1 and Ceph 20.2.5, the Go test process and its Python librados client ran together in a bridge container.
The test selected the engine through its mounted Unix socket and used the bridge gateway for mapped ports.
Ceph daemons ran in the engine host's network namespace.

- With the default loopback address, the reservation probe returned `ceph.ErrHostNetworkUnavailable` before MON creation.
- With the engine host's bridge gateway IPv4 address explicitly advertised, the client used the configuration and keyring from `cluster.ConnectionConfig(ctx)` to authenticate with CephX.
  The client's FSID matched both the bootstrap configuration and the MON status.
  For a unique object in a single-replica pool, the client mapped the object to its acting OSD and reached both advertised public endpoints (v2 and v1) on that address over TCP.
  It wrote 4,096 random bytes and read back identical bytes with the same acting set.

After cleanup in each case, container, network and volume inventories returned to their starting state.
This check used separate namespaces on one Linux machine.
Native I/O across physical hosts or through a provider tunnel remains unverified.
An engine-side `WithClient` container shares the daemons' host network in this mode and cannot validate the remote route.
The earlier mapped S3 result covers only the HTTP path to RGW.

### Engine host requirements

The engine operator controls routes, host port access, helper privileges, kernel modules and devices.
For [kernel RBD](rbd-krbd.md) and [kernel CephFS](cephfs-kernelmount.md), the device tree and writable state directory for lease records must be available as bind sources on the engine host.
Creating those paths on the client cannot supply a remote bind mount.
Remote checks covered helper prerequisites only, without mapping an image or mounting a filesystem.

Testcontainers Cloud is unverified.
A tunnel for the API and published ports could cover RGW, but it does not supply MON and OSD routes, host networking or privileged kernel access.

## Podman on Linux

The tested setup used Podman 4.9.3 with Netavark and cgroup v2 on Linux.
Other Podman versions, SELinux in enforcing mode and Podman Machine are unverified.
Follow the [Testcontainers Go Podman setup](https://golang.testcontainers.org/system_requirements/using_podman/) with the system socket for rootful runs or the user socket for rootless runs.
Set `DOCKER_HOST` to the socket URI and `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE` to its path.
Ryuk stayed enabled in both modes.

| Operation from the local host | Rootful | Rootless |
| --- | --- | --- |
| Bridge cluster startup and RGW reads and writes through a mapped port | Works | Works |
| Connect to advertised bridge addresses | Both MON ports reachable | Bridge addresses unreachable from the host |
| Local host networking | Works | Works |
| Kernel RBD mappings and CephFS mounts | Works with the prerequisites below | Unsupported |
| Network fault injection | Unsupported | Unsupported |

Install an init binary such as `catatonit` for helpers that request an init process.
[Preflight](ceph-preflight.md) reports a missing init binary as unavailable with installation guidance.
Kernel clients also require privileged helpers in the initial user namespace, writable engine-side lease state, access to devices and the corresponding kernel modules.
Making the lease directory writable alone cannot grant a rootless helper those privileges.

### Network fault injection

In both modes Podman omits `NetworkSettings.SandboxID` on running bridge containers.
The fixture needs that identity to check that it still targets the same network namespace.
At `preflight.LevelHelper`, `network.helper-start` can be `observed` while `network.netem` is `unavailable`.
The netem check stops before probing loopback.
For [packet capture preflight](ceph-preflight.md#reading-a-report), the missing identity makes `capture.sandbox` and the `capture` verdict `unavailable`, but the helper still probes loopback and can report `capture.net-raw` as `observed`.
On a running bridge target with that missing identity, applying a [network profile](fault-injection.md) or starting [packet capture](capture.md) returns an error matching `ceph.ErrEnvironmentUnavailable` before changing the target.
