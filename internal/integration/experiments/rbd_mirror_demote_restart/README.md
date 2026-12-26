# RBD mirror demotion copy resumed after a receiver restart

Owner: RBD mirroring. Kind: upstream bug reproducer (`native_regression`).
Test: `TestRBDMirrorDemotionResumesAfterReceiverRestart`, optional batch
`rbd_demote_restart`.

## Use case and native contract

A planned failover demotes the primary image; the receiver (`rbd-mirror`)
copies the demotion snapshot to the destination. When the receiver is killed
during that copy and its container is started again, the same snapshot must
complete, the destination must hold the primary's exact bytes and must then be
promotable without force. The replica of a demoted primary that was removed
while the receiver was down must be removed too.

Two native defects are involved:

1. Squid 19.2.3 (and Tentacle 20.2.0) classify an incomplete non-primary
   demotion snapshot as orphaned (`calc_promotion_state` in
   `src/librbd/mirror/GetInfoRequest.cc`), so the restarted receiver never
   resumes the copy. 19.2.4, 20.2.1 and later resume it.
2. On every qualified image that resumes (19.2.4, 19.2.5, 20.2.4, 21.2.0) the
   resumed copy reports complete while the object numbered
   `last_copied_object_number` at the kill keeps the previous snapshot's
   bytes. An ordinary mirror snapshot copy shows the same loss, so it is not
   specific to demotion. No upstream issue records this one yet.
   [`rbd_mirror_resume_checkpoint`](../rbd_mirror_resume_checkpoint/README.md)
   reproduces it on an ordinary mirror snapshot with a verified positive
   checkpoint and explains the mechanism.

Upstream references for the first defect:

- [tracker 73528](https://tracker.ceph.com/issues/73528), fix
  [ceph/ceph#65953](https://github.com/ceph/ceph/pull/65953), Squid backport
  [ceph/ceph#66165](https://github.com/ceph/ceph/pull/66165), Tentacle
  backport [ceph/ceph#66164](https://github.com/ceph/ceph/pull/66164).

The case reports the two defects as two units, `demotion-resume` and
`resumed-bytes`. No image reproduces both: `resumed-bytes` can be judged
only after the copy resumed, which an image with defect 1 never does.

## Requirements

- Two clusters, one OSD each, bridge mode only; forward and reverse
  `rbdmirror.Run` links in snapshot mode. The clusters, their clients and
  both receivers run the package's `image`, one aggregate image.
- The netem helper image (`CEPH_TEST_NETEM_IMAGE`, default
  `fault.NetemHelperImage`) limits only the source OSD's packets to the
  forward receiver to 2 Mbit/s, so each 16 MiB image (256 KiB objects) takes
  about a minute to copy.
- The case's steps share a 25-minute deadline that starts before cluster
  startup. Startup (`harness.NewSingleImageCluster`, once per cluster) runs on
  the test context, so the deadline does not cut it short, but the time it
  takes is spent from the 25 minutes and the steps after it get what remains.
  In cleanup the restoration of the network limit has its own one-minute
  deadline, the link's termination its own two-minute one and each cluster's
  termination its own two-minute one, so cleanup is not bounded by the
  deadline and can take the test past 25 minutes. The outer bound is the
  batch's 30-minute `go test` timeout.

## Tier and triggers

Known-defect reproducer, optional batch `rbd_demote_restart` with a 30-minute
budget; no automatic run includes it. The default image is Squid 19.2.3,
which reproduces `demotion-resume`. Its given and when steps are steps 1 to 3
below. It prints the
[result line](../../../../docs/contributing/testing.md#experiment-result-lines)
`case=rbd_mirror_demote_restart/demotion-resume`, and, only when a verified interruption was followed by a completed copy, `case=rbd_mirror_demote_restart/resumed-bytes`. It is an
`Experiments` case; with the fixed image
`ghcr.io/jsyoo5b/ceph-testcontainers-all:official-19.2.4` the dispatch
requires `demotion-resume` to be `NOT_REPRODUCED` and can print `resumed-bytes`
without judging it, since only that run reaches it. `/ci run rbd_demote_restart`
runs the default image. The triggers, the result checks and the image injection
are the shared ones
of [Running an experiment case](../../../../docs/contributing/testing.md#running-an-experiment-case).

## Running it

On the default image, which must print `demotion-resume result=REPRODUCED`
and no `resumed-bytes` line:

```sh
CGO_ENABLED=0 go test -tags all,native_regression -count=1 -v -timeout=30m \
  -run '^TestRBDMirrorDemotionResumesAfterReceiverRestart$' \
  ./internal/integration/experiments/rbd_mirror_demote_restart
```

On another image. A release that fixes defect 1 (Squid 19.2.4 here; Tentacle 20.2.1 and later too) must
print `demotion-resume result=NOT_REPRODUCED`; with an interrupted checkpoint, every such release qualified
so far has printed `resumed-bytes result=REPRODUCED`, because no release fixes
defect 2:

```sh
CGO_ENABLED=0 go test -tags all,native_regression -count=1 -v -timeout=30m \
  -ldflags "-X github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/experiments/rbd_mirror_demote_restart_test.image=ghcr.io/jsyoo5b/ceph-testcontainers-all:official-19.2.4" \
  -run '^TestRBDMirrorDemotionResumesAfterReceiverRestart$' \
  ./internal/integration/experiments/rbd_mirror_demote_restart
```

The netem helper image
(`CEPH_TEST_NETEM_IMAGE`) is not a Ceph image and keeps its own selection.
The test logs the image and the clusters' Ceph versions.

## Observations and controls

1. Control: both images read back exactly on the destination before any
   fault.
2. Condition: the newest destination snapshot of each image is
   `type=mirror state=demoted complete=false` with a `primary_mirror_uuid`,
   observed before and again after the SIGKILL of the same receiver
   container. Without this the trigger is not established.
3. An export while the receiver is down checks that every object below the
   positive checkpoint has the new bytes and the checkpoint object still has
   the old bytes. While the receiver is down the demoted `removed` primary is force-disabled
   and deleted, the rate limit is lifted and the same container is started.
4. `demotion-resume` observes the original local snapshot ID and the source
   snapshot identity it copies, and separately checks whether the destination
   still lists the `removed` image.
5. `resumed-bytes`, only when the snapshot completed after interruption at a positive checkpoint within the image, compares a successful
   destination export with the source's exact bytes.
6. Only when both units were evaluated and neither reproduced: non-forced
   promotion succeeds, and the next write and snapshot replicate back through the reverse link. A
   failure here fails the test.

On a byte mismatch the `resumed-bytes` symptom classifies every 256 KiB
object as new, old or neither, so the skipped object number is in the log.

## Reading the result

- **`demotion-resume` REPRODUCED:** a fresh observation after the full
  five-minute window shows the original copy still incomplete or the
  destination still lists the `removed` replica. When the copy did not
  complete, `resumed-bytes` is not evaluated (`resumed-bytes not evaluated`).
- **`demotion-resume` NOT_REPRODUCED:** the same snapshot completed and the
  `removed` replica is gone.
- **`resumed-bytes` REPRODUCED:** the copy completed and a successful
  export after four minutes still differs from the demotion snapshot's
  bytes. The symptom reports the export length or its object classes.
- **`resumed-bytes` not evaluated:** the checkpoint was absent, zero, outside the
  image, or the export at the kill did not prove an interrupted object.
- **`resumed-bytes` NOT_REPRODUCED:** the destination holds the exact bytes.
  No published image does this today.
- **Test failure before the affected result:** a setup, control or trigger
  fails, a command or export cannot be observed, a listing is malformed,
  the tracked snapshot disappears or changes identity, or the parent
  deadline interrupts the observation window.

Native results (Linux amd64 host, Docker, aggregate images, one run each):

| Image | `demotion-resume` | `resumed-bytes` | Time |
| --- | --- | --- | --- |
| Squid 19.2.3, `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.3-all` (the default image when recorded) | `REPRODUCED`: copy never completed (`up+unknown`, "remote image is not primary"); the `removed` replica stayed | not evaluated | 760 s |
| Squid 19.2.4, `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.4-all` | `NOT_REPRODUCED` | `REPRODUCED`: object 37 old, 63 new | 426 s |
| Tentacle 20.2.4, `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all` | `NOT_REPRODUCED` | `REPRODUCED`: object 44 old, 63 new | 430 s |

So the default image reproduces `demotion-resume` only. A run on a release
that fixes it prints a `resumed-bytes` result only after an interruption at a
positive checkpoint; both such runs in the table printed
`resumed-bytes result=REPRODUCED`. Without that interruption the run ends
after the `demotion-resume` result and skips the promotion.

The Experiments workflow compares a fixed image with the default run by
result name. The default run reproduces `demotion-resume` alone, so that is
the comparison target: a fixed image passes when it prints
`demotion-resume result=NOT_REPRODUCED`. `resumed-bytes`, which only the
fixed run can reach, is not judged when printed, so the dispatch says nothing
about defect 2:

```sh
gh workflow run Experiments -f case=rbd_mirror_demote_restart \
  -f image=ghcr.io/jsyoo5b/ceph-testcontainers-all:official-19.2.4
```

The table above is from separate `go test` runs. The scripted pair (19.2.3,
then 19.2.4, through `run_experiment.py`) has not been run for this case;
its comparison is covered only by the script's unit tests with simulated
logs.

## Cleanup and limits

The network profile lease is restored before the restart; the links,
clusters and helper containers are terminated by their cleanups. Not run:
arm64, Tentacle 20.2.0/20.2.1 (source boundary only), a graceful stop,
journal mode, object-map/fast-diff images, and the promotion and reverse
replay steps after a correct resume.
