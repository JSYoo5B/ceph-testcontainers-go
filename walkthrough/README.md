# Walkthroughs

Each walkthrough is one complete Go test that you can run and then change.
It starts a disposable Ceph cluster, uses a familiar client to do real work and asks Ceph what changed.
Look for `Your application code goes here` in the source to see where your own code would fit.

## Before you start

You need:

- A checkout of this repository
- Go 1.26 or later
- A Docker engine that runs Linux containers (Docker Desktop works too, except for the [go-ceph walkthroughs](#walkthroughs-with-go-ceph))

Pull the Ceph image first.
It is large, and a download during the test counts against the test's time limit.

```sh
docker pull quay.io/ceph/ceph:v20.2.6
```

Run the commands below from this directory, `walkthrough/`.
It is a Go module of its own, so `go test ./...` at the repository root does not run these tests.
The tests use the library in this checkout, which can have features that the latest release does not have yet.

## Upload an object to S3

[s3/upload_test.go](s3/upload_test.go) uploads an object with the AWS SDK for Go, then checks the upload without relying on the S3 client's answer.
It notes the identity of the bucket before the upload and waits until Ceph reports one object of the expected size in that same bucket.

```sh
go test -v -count=1 ./s3
```

The test passes when the output contains these lines:

```text
Ceph reports 1 object, 30 bytes in bucket "invoices"
--- PASS: TestUpload
```

The cluster is removed when the test ends, whether it passes or fails.

The object count and size do not show that the content is correct.
If your test depends on the content, read the object back and compare it.

To go further:

- [Checking gateway state](../docs/guides/rgw-expect.md#one-bucket) explains the bucket check and its mismatches.
- [S3 and Swift clients](../docs/best-practices/rgw-clients.md) covers several users, several gateways and TLS.
- [Object gateways](../docs/guides/rgw.md) describes the whole `rgw` package.

## Walkthroughs with go-ceph

The walkthroughs below use [go-ceph](https://github.com/ceph/go-ceph), which calls the native Ceph client libraries from the test process.
They need more than the S3 one:

- Linux, with the Docker engine on the same machine.
  Native clients connect to every Ceph daemon directly, so the cluster uses the [host network](../docs/guides/host-network.md#host-mode).
  Run the test on the host itself, not in a container on a bridge network.
- cgo: a C compiler, and `CGO_ENABLED` not set to `0`.
- The Ceph client libraries with their headers, preferably from the release of the cluster, 20.2 (Tentacle).
  Each walkthrough names the ones it needs.

[Ceph's package repositories](https://docs.ceph.com/en/latest/install/get-packages/) have that release.
Once the repository is set up, this installs everything on Debian and Ubuntu:

```sh
sudo apt-get install gcc librados-dev librbd-dev libcephfs-dev
```

The packages that Ubuntu 24.04 itself provides are older, and go-ceph's `rbd` package does not compile with them.

On other systems, or without cgo, Go refuses to run these tests with `build constraints exclude all Go files`.

Each test writes the connection settings of its cluster to a temporary directory and passes them to go-ceph.
A Ceph configuration that already exists on your machine is not used.

### Check the size and location of a provisioned disk

[rbd/provision_test.go](rbd/provision_test.go) asks for a 32 MiB disk in the pool `volumes` and creates it with go-ceph.
It then runs `rbd info` in a client container for exactly the requested pool and name, and compares the size in bytes.
A provisioner that reports success but used another pool, or passed MiB where the client expects bytes, fails this check.

The libraries it needs are `librados` and `librbd`.

```sh
go test -v -count=1 ./rbd
```

The test passes when the output contains these lines:

```text
Ceph reports 33554432 bytes for volumes/disk
--- PASS: TestProvision
```

To see it fail, change `conn.OpenIOContext(wantPool)` to `conn.OpenIOContext("rbd")`.
The disk is still created, but in the wrong pool, and the test reports `no usable disk at volumes/disk`.

The size is the capacity that a consumer sees.
It does not show how much space is allocated or whether data on the disk is intact.

To go further:

- [RBD pools and clients](../docs/guides/rbd.md) describes the whole `rbd` package.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.

### Read a CephFS export from a second client

[cephfs/export_test.go](cephfs/export_test.go) writes a small report into a CephFS subvolume with go-ceph and closes that client.
A new process in a client container then opens the agreed path in its own session and prints the file, and the test compares every byte.
Neither side mounts CephFS on the host, so the test needs no kernel client, FUSE or extra privileges.

The libraries it needs are `libcephfs` and `librados`.

```sh
go test -v -count=1 ./cephfs
```

The test passes when the output contains these lines:

```text
A second client read all 34 bytes of 2027-01.csv
--- PASS: TestExport
```

To see it fail, change `mount.Open(path.Join(volume.Path, name)` to `mount.Open(path.Join(other.Path, name)`.
The export still succeeds, but in another subvolume, and the test reports `the second client cannot read`.

To go further:

- [Mounts, quotas and restricted principals](../docs/best-practices/cephfs-access.md) covers more ways to access a filesystem, including a client that is restricted to one subvolume.
- [CephFS subvolumes](../docs/guides/cephfs-subvolume.md) describes the directory that the test creates.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.

### Read an object while an OSD is down

[rados/outage_test.go](rados/outage_test.go) stores an object in three copies and stops the OSD that serves it.
It waits until Ceph reports that OSD as down and the object's placement group as active and degraded, then reads the object with go-ceph.
Only after the read does it restart the OSD and wait for recovery, so a read that needs the OSD back cannot pass.

The library it needs is `librados`.

```sh
go test -v -count=1 ./rados
```

The test passes when the output contains lines like these.
The OSD, the placement group and its exact state can differ:

```text
Outage: osd.2 is down, PG 2.5 is active+undersized+degraded
Read all 39 bytes while osd.2 was down
Recovered: osd.2 is back and every PG is active+clean
--- PASS: TestReadDuringOutage
```

To see it fail, change `MinSize: 2` to `MinSize: 3`.
Two remaining copies are then not enough to serve I/O, and the test reports `no degraded service`.

One successful read shows that this object was available during this outage.
It does not cover writes, other objects or requests that are in flight when the OSD fails.

To go further:

- [OSD availability, relocation and placement](../docs/best-practices/fault-osd.md) covers longer outages, frozen OSDs and slow OSDs.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.
