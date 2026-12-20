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
| Ceph traffic | Route the advertised MON and OSD addresses to the client or use [host networking](host-network.md). | Reaching the MON lets the client bootstrap. Data I/O also needs the OSD routes. |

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
Allow access to the leased host ports and use the same address for `preflight.Request.HostAddress` when checking host networking.
With the default loopback address the daemon can bind a port, but the test process dials its own machine.
In that case [Run checks reachability](host-network.md#run-time-verification-and-errhostnetworkunavailable) after starting the first MON.
With a reachable engine address, both MON ports accepted connections and S3 reads and writes succeeded.
Remote native librados I/O was not verified.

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
