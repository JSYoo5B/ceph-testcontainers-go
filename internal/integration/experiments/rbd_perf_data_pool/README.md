# Image iostat with an erasure-coded RBD data pool

An operator filters image statistics by the pool receiving I/O. An image whose metadata lives in a replicated pool and data lives in an erasure-coded pool must remain identifiable by metadata pool and image name when the caller selects its data pool.

## Observe the pool filter

The case creates three OSDs with one replicated metadata pool, a k=2/m=1 EC data pool using OSD failure domains and a second replicated pool for a single-pool control. It verifies the EC-backed image's data pool with `rbd info`. Two Python clients write and flush 4 KiB blocks to the two 8 MiB images throughout collection.

Unfiltered `rbd perf image iostat` must report positive writes to both identified images. Selecting the single-pool control's pool must report its image with positive writes. At the same time the case reads the native `rbd perf image stats` MGR reply used by iostat, selecting the EC pool. This direct observation allows the case to read a successful empty response. The CLI waits indefinitely for its first nonempty result. An error or a timeout cannot establish that the image was absent.

Three consecutive qualifying samples at least six seconds apart must agree. If the filter returns the EC-backed image, the caller also checks that the CLI reports positive writes for that exact pool and image. A missing control, malformed reply or failed writer fails the test. The probe checks a 130-second deadline between observation rounds and limits each `subprocess.check_output` call to 60 seconds. Test teardown stops both writers and removes the cluster, clients and disposable storage.

## Tier and triggers

Known-defect reproducer, optional batch `rbd_perf_data_pool` with a 20-minute budget; no
automatic run includes it. It is an `Experiments` case, and its fixed image
there is `quay.io/ceph/ceph:v19.2.7`. The triggers, the result checks and the image
injection are the shared ones of
[Running an experiment case](../../../../docs/contributing/testing.md#running-an-experiment-case).

## Run and interpret the result

`TestRBDPerfDataPool` starts its 12-minute step deadline before
cluster startup. Startup uses the test context and consumes part of that
budget. Each `harness.ExecOutput` call, including the entire Python probe,
has a three-minute limit within the remaining time. The outer `go test`
timeout is 20 minutes including cleanup.

MON, MGR, three OSDs and the admin client run on one aggregate image (essential and client roles). On the default 19.2.5 aggregate the EC filter returns no active image while both controls report writes, and the case prints `REPRODUCED`. With upstream 19.2.7, the selected EC pool returns the image under its original metadata-pool name, and the case prints `NOT_REPRODUCED`. Either way it prints one [result line](../../../../docs/contributing/testing.md#experiment-result-lines) and passes. This characterizes the native stats query and requires no fixture API change.

```sh
pkg=github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/experiments/rbd_perf_data_pool
go test -run '^TestRBDPerfDataPool$' -tags=all,native_regression -count=1 -v -timeout=20m "$pkg"
go test -run '^TestRBDPerfDataPool$' -tags=all,native_regression -count=1 -v -timeout=20m \
  -ldflags "-X ${pkg}_test.image=quay.io/ceph/ceph:v19.2.7" "$pkg"
```

Measured on Linux amd64, Docker 29.9.1, bridge networking, one run per image:

| Image | Result | Test time |
| --- | --- | --- |
| `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.5-all` | `REPRODUCED` | 53.31 s |
| `quay.io/ceph/ceph:v19.2.7` | `NOT_REPRODUCED` | 62.34 s |

[Ceph Tracker 75480](https://tracker.ceph.com/issues/75480) · [Correction](https://github.com/ceph/ceph/commit/47472df795ced490e757d974e6d5e9117f5b7a9b)
