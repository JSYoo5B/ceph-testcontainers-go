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

## Refuse an overwrite by another S3 user

[s3access/overwrite_test.go](s3access/overwrite_test.go) gives two S3 users a client each.
The owner stores an object in a private bucket, and the other user tries to replace it with different content of the same length.
The test accepts only `AccessDenied` as the answer, then reads the object as its owner and compares every byte.
It also asks Ceph whether the bucket is still the same one and holds one object of the original size.

It has the same requirements as the upload above.

```sh
go test -v -count=1 ./s3access
```

The test passes when the output contains these lines:

```text
the gateway refused the overwrite: AccessDenied
the owner still reads the original bytes
Ceph reports 1 object, 30 bytes in bucket "invoices"
--- PASS: TestUnauthorizedOverwrite
```

To see it fail, change `other.PutObject` to `owner.PutObject` below `Your application code goes here`.
The overwrite then succeeds, and the test reports `the other user overwrote the owner's object`.

The object count and size are the same before and after a successful overwrite of the same length.
Only the comparison of the content can detect it.

To go further:

- [S3 and Swift clients](../docs/best-practices/rgw-clients.md) covers more users, bucket policies and TLS.
- [Checking gateway state](../docs/guides/rgw-expect.md#one-bucket) explains the bucket check and its mismatches.

## Read stale data from a second S3 zone

[s3replication/stale_test.go](s3replication/stale_test.go) joins two Ceph clusters into one S3 service with the zones `east` and `west`, and uploads a file that is copied to both.
It then cuts only the link between the zones and uploads a new version of the same length in `east`.
Both endpoints still answer, but `west` returns the old content without an error.
At the end the test restores the link and waits until `west` returns the new version.

In addition to the requirements above, this test needs:

- Docker bridge networks, the default of the library.
  The link between the zones cannot be cut in host network mode.
- Room for two Ceph clusters at the same time.
  On Docker Desktop, start with the 16 GiB of the [`ci-parity` profile](../docs/guides/desktop-setup.md#example-workloads).

Starting both clusters and joining the zones takes a few minutes, so the command raises Go's time limit:

```sh
go test -v -count=1 -timeout 20m ./s3replication
```

The test passes when the output contains these lines:

```text
both zones have v1: "disk: 100 EUR\n"
link down: east returns "disk: 120 EUR\n", west still returns "disk: 100 EUR\n"
link restored: west returns "disk: 120 EUR\n"
--- PASS: TestStaleRead
```

To see it fail, change `get(west)` to `get(east)` below `Your application code goes here`.
The read then returns the new version, and the test reports `want the stale "disk: 100 EUR\n"`.

To go further:

- [Interrupt replication between zones](../docs/best-practices/rgw-multisite.md#interrupt-replication-between-zones) explains the interruption and the sync lease that the test extends.
- [RGW multisite](../docs/guides/rgw-multisite.md) describes the whole `rgw/multisite` package.

## Recover S3 events after a webhook outage

[s3notifications/webhook_test.go](s3notifications/webhook_test.go) runs a webhook inside the test and subscribes it to new objects in a bucket.
It uploads an object while the webhook is offline and finds the event waiting in the gateway's persistent queue.
It then brings the webhook back, without another upload, and checks both sides: the webhook handled the event, and the queue is empty again.

In addition to the requirements of the upload, this test needs:

- A Docker bridge network, the default of the library.
  Testcontainers forwards the webhook's port from the test into that network through a small helper container, whose image it pulls on the first run.
- Ceph 18.2.5 or later, if you change the image.
  Earlier releases cannot list the events in the queue.

```sh
go test -v -count=1 ./s3notifications
```

The test passes when the output contains these lines:

```text
webhook offline: the upload succeeded and RGW holds its event
webhook online: the handler has the event
RGW's queue is empty again
--- PASS: TestWebhookOutage
```

To see it fail, change `range body.Records` to `range body.Records[1:]`.
The webhook then confirms the event but skips it, and the test reports `the webhook did not handle the event, and RGW still holds 0 events`.

RGW's queue is empty in that failure because the webhook answered with success.
Events also leave the queue when they expire or run out of retries.
An empty queue alone therefore does not prove that your handler did its work.
RGW can also deliver an event more than once, for example when the answer of the webhook is lost, so the handler should tolerate duplicates.

To go further:

- [Persistent notification queues](../docs/guides/rgw-notification.md) explains what the queue shows and what each Ceph release supports.
- [Lifecycle policies and bucket notifications](../docs/best-practices/rgw-events.md#pending-notifications-in-a-persistent-queue) covers event filters, Kafka and RabbitMQ.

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
Put your own code into the test itself, at the comment `Your application code goes here`.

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

### Read and write while an OSD is down

[rados/outage_test.go](rados/outage_test.go) stores an object in three copies and stops the OSD that serves it.
It waits until Ceph reports that OSD as down and the object's placement group as active and degraded.
Then it reads the object with go-ceph, replaces its content and reads the new content back.
Only after that does it restart the OSD and wait for recovery, so a call that needs the OSD back cannot pass.
At the end it reads the new content once more.

The library it needs is `librados`.

```sh
go test -v -count=1 ./rados
```

The test passes when the output contains lines like these.
The OSD, the placement group and its exact state can differ:

```text
Outage: osd.2 down is true, PG 2.5 is active+undersized+degraded
Read 39 bytes, then wrote and read back 33 while osd.2 was down
Recovered: osd.2 is back, every PG is active+clean and the update is intact
--- PASS: TestReadWriteDuringOutage
```

To see it fail, change `MinSize: 2` to `MinSize: 3`.
Two remaining copies are then not enough to serve I/O, and the test reports `no degraded service`.

The test shows that one stopped OSD out of three does not keep a client from reading and replacing this object, once Ceph has noticed the outage.
It does not cover other objects, requests that are in flight when the OSD fails, or the loss of a second OSD.
The OSD keeps its data while it is stopped, so this is not a lost disk either.

To go further:

- [OSD availability, relocation and placement](../docs/best-practices/fault-osd.md) covers longer outages, frozen OSDs and slow OSDs.
- [Regional zones](../docs/guides/regional-zones.md#distributed-control-daemons-and-whole-zone-faults) covers the loss or the isolation of a whole availability zone.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.

### Connect while a monitor is down

[monitoroutage/connect_test.go](monitoroutage/connect_test.go) starts three monitors, stores a record and closes the client.
It then stops the monitor that leads the quorum and waits until the other two have quorum.
A client that is already connected has a map of the cluster in memory, but a new one starts with only its configuration file and key.
The test connects a new client with the original settings, which still name the stopped monitor.
That client reads the old record and writes a second one before the monitor is started again.
At the end the test waits for all three monitors and reads both records.

The library it needs is `librados`.

```sh
go test -v -count=1 ./monitoroutage
```

The test passes when the output contains lines like these.
The stopped monitor can differ:

```text
Outage: mon.a is stopped, monitors [b c] have quorum
A new client connected, read job-1 and wrote job-2 without mon.a
Recovered: monitors [a b c] have quorum and both records are intact
--- PASS: TestConnectDuringMonitorOutage
```

To see it fail, change `WithMonitorCount(3)` to `WithMonitorCount(1)`.
The test then refuses to start the outage and reports `want one of three`, because nobody could connect without the only monitor.

Only a monitor is down.
The OSDs and the manager keep running, so the test does not show what the loss of a whole host or zone does.

To go further:

- [Inject faults into daemons](../docs/guides/fault-injection.md) lists the daemons that a test can stop, and how.
- [Regional zones](../docs/guides/regional-zones.md#distributed-control-daemons-and-whole-zone-faults) covers a zone that loses its monitor, manager and OSDs at once.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.

### Finish publishing a file after an MDS failure

[mdsfailover/publish_test.go](mdsfailover/publish_test.go) writes the first half of a file with go-ceph, then kills the active metadata server (MDS) while the file is open.
It waits until a different daemon holds the same rank and the writer's original session is open there.
The writer then appends the second half through the same open file, syncs, closes and renames it, and a second client compares every byte.
A writer that quietly mounts again after the failure has another session and fails this check.

The libraries it needs are `libcephfs` and `librados`.

```sh
go test -v -count=1 ./mdsfailover
```

The test passes when the output contains lines like these.
The daemon names, the numbers and the address can differ:

```text
Before: mds.jobs-0 (GID 4213) holds rank 0, the writer is client.4257 at 127.0.0.1:0/658707523
After: mds.jobs-1 (GID 4219) holds rank 0, client.4257 at 127.0.0.1:0/658707523 is still open
A second client read all 34 bytes of result.csv
--- PASS: TestPublishAcrossFailover
```

To see it fail, add the lines `mount.Unmount()` and `mount.Mount()` right before the call to `target.Stop`.
The filesystem recovers as before, but the test reports `the original session is not open` with the reason `missing-session`.

The session check is a sample from after the takeover.
It does not prove that the session was open all the time: during the takeover the watch reports gaps, in which nothing was observed.

To go further:

- [MDS failover](../docs/best-practices/cephfs-mds.md#fail-over-an-mds-and-replace-a-stopped-mds) covers more ways to fail and replace an MDS.
- [Client sessions after a takeover](../docs/guides/cephfs-expect.md#client-sessions-after-a-takeover) explains the session check and its mismatches.

### Retry a CephFS write after ENOSPC

[cephfsfull/append_test.go](cephfsfull/append_test.go) appends records to a log with go-ceph and makes the cluster report itself full before the second one.
The writer has to get `ENOSPC` for that record.
Once there is room again it retries on the same open file, and a second client checks that the log holds both records once and in order.

The test does not fill a disk.
It lowers the share of a device at which Ceph treats an OSD as full, in the disposable cluster only, so the free space of your machine or CI runner stays as it is.

The libraries it needs are `libcephfs` and `librados`.

```sh
go test -v -count=1 ./cephfsfull
```

The test passes when the output contains these lines:

```text
The writer got ENOSPC: cephfs: ret=-28, No space left on device
A second client read both records once, 44 bytes
--- PASS: TestAppendAfterNoSpace
```

To see it fail, change the last `appendRecord(second)` to `appendRecord(slices.Concat(second, second))`.
The retry succeeds, but the record is in the log twice, and the test reports `the second client read` with the whole content.

A full disk on the host is a different failure: it can stop the OSDs themselves.
This test shows only how the writer handles the answer that Ceph gives when the cluster is full.

To go further:

- [Full ratios](../docs/best-practices/fault-storage.md#fill-the-cluster-with-low-full-ratios) covers the warnings before a cluster is full and RADOS clients.
- [Mounts, quotas and restricted principals](../docs/best-practices/cephfs-access.md) covers CephFS clients, including quotas, which fail with another error.

### Find a bad replica behind a successful read

[radosrepair/integrity_test.go](radosrepair/integrity_test.go) stores an object in two copies and makes the copy that clients do not read return an error.
The client still reads the object correctly, but a deep scrub, which reads every copy, reports a `read_error`.
The test then repairs the placement group, scrubs it again and requires that nothing is left to repair.

The error exists only in the memory of the OSD process.
The data on the disk is not touched.
The object has to be in a replicated pool on BlueStore OSDs, which are the default.

The library it needs is `librados`.

```sh
go test -v -count=1 ./radosrepair
```

The test passes when the output contains lines like these.
The OSD can differ:

```text
The client read all 38 bytes while the copy on osd.1 was bad
Deep scrub of PG 2.0: read_error for "invoice" on osd.1
Repaired: a new deep scrub of PG 2.0 found nothing, and the client read all 38 bytes
--- PASS: TestRepairBadReplica
```

To see it fail, change `cluster.RepairPG` to `cluster.DeepScrubPG`.
The client reads the object as before, but the test reports that the placement group `is still inconsistent`.

To go further:

- [Scrub and repair](../docs/best-practices/fault-storage.md#reproduce-a-scrub-inconsistency-and-repair-it) covers the health checks that report the damage.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.

## Walkthroughs with RBD mirroring

The walkthrough below copies an RBD image to another Ceph cluster with snapshot-based mirroring and asks which write the copy holds.
The mirror transfers whole snapshots.
A write that no snapshot covers is not at the destination, even when the client has its acknowledgment and the mirror reports no problem.
The test takes the snapshots by hand, so that each one is a known recovery point.

### Find the last write that a recovery site has

[rbdcheckpoint/checkpoint_test.go](rbdcheckpoint/checkpoint_test.go) writes record A with go-ceph, takes a mirror snapshot and waits until the destination has all of it.
It then overwrites A with B on the source, without another snapshot.
The mirror still reports `up+replaying`, the source reads B, and the destination reads A.
Only after a second snapshot has arrived does the destination read B.

The test follows each snapshot by its identity on the source and reads the bytes separately, because neither check replaces the other.

It has the [requirements of the go-ceph walkthroughs](#walkthroughs-with-go-ceph): Linux with the Docker engine on the same machine, cgo and the Ceph client libraries.
The libraries it needs are `librados` and `librbd`.
It also needs room for two Ceph clusters at the same time.

```sh
go test -v -count=1 -timeout 20m ./rbdcheckpoint
```

The test passes when the output contains lines like these.
The snapshot numbers can differ:

```text
Source snapshot 4 is complete at the destination
The destination reads "balance=100"
The mirror reports up+replaying
The source reads "balance=250"
The destination reads "balance=100"
Source snapshot 5 is complete at the destination
The destination reads "balance=250"
--- PASS: TestRecoverableWrite
```

To see it fail, change `recordA` to `recordB` in the line below `expectRecord("source", link.SourceRBD, recordB)`.
The test then expects the acknowledged write at the destination before a snapshot covers it, and reports `incorrect bytes: the destination reads "balance=100", want "balance=250"`.

The destination stays a read-only secondary.
The test does not promote it or show that an application can start there.

To go further:

- [Mirror snapshot checkpoints](../docs/guides/rbd-mirror.md#mirror-snapshot-checkpoints) explains the snapshot identity and what a complete copy does not prove.
- [Fail over and fail back between two sites](../docs/best-practices/rbd-mirror.md#fail-over-and-fail-back-between-two-sites) covers the promotion.
- [Replication and site faults](../docs/guides/regional-zones.md#replication-and-site-faults) covers a lost link between the two sites.
- [Host network and native clients](../docs/guides/host-network.md#connecting-from-the-test-process) explains the connection settings.
