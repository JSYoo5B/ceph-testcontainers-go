# Testing

This page explains how the test suite is organised, how to run it locally and
how to add tests that CI picks up. What the workflows do with these tests is
described in [Continuous integration](ci.md).

## How the suite is organised

| Layer | Location | Needs Docker | Selected by |
| --- | --- | --- | --- |
| Unit tests | Next to the code, no build tags | No | `go test ./...` |
| [Go examples](documentation.md#go-example-tests) | `Example...` functions in package test files | No (Docker examples are only compiled) | `go test ./...` |
| Ceph integration tests | `internal/integration`, its `rbd`, `cephfs` and `rgw` test packages and its `experiments/<case>` packages, plus `*_integration_test.go` in `ceph`, `rbd/mirror`, `internal/debugoverhead` and `internal/capturearchive` | Yes, plus Ceph images | Build tags |
| Docker environment tests | `internal/dockerbridge` and `capture`, `*_integration_test.go` | Docker only | Build tags |
| CI tooling tests | `.github/scripts/test_*.py` | No | `python3 -m unittest` |
| Desktop setup tests | `scripts/desktop/test_*.py` | No | `python3 -m unittest` |
| go-ceph consumer check | `internal/integration/goceph` | Yes, prepared Linux images | `goceph` tag and a harness |

Repository tooling that CI or a maintainer runs, release tooling included,
lives flat in `.github/scripts/`, so one `unittest discover` covers its tests
and its modules import each other by name. Top-level `scripts/` holds only
host tools that a guide under `docs/guides/` documents for library users,
such as `scripts/desktop/`.

Integration tests are excluded by build tags, not by `t.Skip`. The skips that
exist only report a missing environment prerequisite of a local run, for
example an undeclared `CEPH_TEST_NETWORK` mode (`harness.NetworkModes`), an
engine without NBD (`TestDesktopRBDOverNBD`) or without the kernel RBD or
CephFS client (`krbd_fixture`, `krbd_filesystem`, `cephfs_kernel_mount`,
`kernel_client_diagnostics`, `kernel_client_recovery`), or the cgroup controls, memory or
filesystem headroom of a resource scenario, or a host without `python3` for a
pure fixture that compiles a script. CI counts every skip as a
failure; see [CI](ci.md). A plain
`go test ./...` never starts a container, and a tagged run without Docker
fails instead of passing. An `Example...` that starts a cluster has no
`// Output:` comment, so it is compiled but not run.

For unit tests of `ceph.Run` admission, use `admit` and `wantRefused` in
the `ceph` test package. `Run` checks options before it checks cancellation.
An already canceled context stops valid input before Docker and exposes a
missing validation as `context.Canceled`. Require `ErrInvalidRequest` for
invalid input and check the specific reason if another rule could refuse it.

## Prerequisites

The checks without Docker need:

- GNU make (or a compatible `make`).
- Go 1.21 or newer. It downloads the `toolchain` that `go.mod`
  names (go1.26.10, which `make vulncheck` needs) when the installed one is
  older, unless `GOTOOLCHAIN=local` is set.
- A C toolchain that cgo can use (`gcc` or `clang` as `CC`) on a platform the
  race detector supports, such as linux/amd64, linux/arm64, darwin/amd64 or
  darwin/arm64. Only `make race`, which `make check` runs, needs it: it sets
  `CGO_ENABLED=1`, and every other target builds with `CGO_ENABLED=0`.
- Python 3.11 or later for `.github/scripts`. The desktop scripts support Python 3.9.
- [golangci-lint](https://golangci-lint.run/) v2, at the version that the
  Code checks workflow pins (`.github/workflows/code.yml`, also named in the
  Makefile's `lint` comment).

Integration tests also need:

- A Docker engine for Linux containers that testcontainers-go can reach, with
  pull access to the `ghcr.io/jsyoo5b/ceph-testcontainers-<role>` repositories
  (the default image is their `all` aggregate), `quay.io/ceph/ceph` for official or Squid
  images, and the Ryuk image.
- The suite is sized for a 4 GiB Docker VM. Tests run one at a time unless
  `CEPH_TEST_PARALLEL` is set (see
  [Running tests in parallel](#running-tests-in-parallel)). To find the engine
  your tests use, size a Docker Desktop VM and verify it, see
  [Docker Desktop setup](../guides/desktop-setup.md).

If testcontainers-go cannot find the Docker Desktop socket:

```sh
export DOCKER_HOST="unix://${HOME}/.docker/run/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

`TestHostNetwork...` variants need a Linux Docker engine, or Docker Desktop
4.34 or later with host networking enabled. Otherwise `Run` returns an error
wrapping `ceph.ErrHostNetworkUnavailable` and the test fails. When the test
process runs inside a container, set `TESTCONTAINERS_HOST_OVERRIDE` to the
Docker host address (CI uses `127.0.0.1`). See
[Host network](../guides/host-network.md).

The Docker Desktop VM kernel decides a few more tests. It is the kernel of the
Linux VM, not of macOS, and its configuration is readable from any container
in `/proc/config.gz`. Observed with kernel 7.0.14-linuxkit (arm64), before
external module preparation:

| Need | In the Desktop kernel | Effect on the suite |
| --- | --- | --- |
| netem, `prio`, u32 | built in | network fault tests run |
| loop, device-mapper `linear` and `error` | built in | `TestBlockDeviceFault` runs its attachment, error and recovery windows; `TestBlockDeviceControlSupervision` runs entirely |
| device-mapper `crypt` | built in | `TestEncryptedBlockDeviceOSD` (optional batch `osd_encrypted_store`) is eligible by configuration; it has not been run there |
| device-mapper `delay` and `flakey` | not built | the delay window of `TestBlockDeviceFault` is recorded as not eligible; it runs on GitHub-hosted runners |
| FUSE | built in | `TestCephFSFuseMount` runs |
| NBD | built in | `TestDesktopRBDOverNBD` (optional batch `desktop_capabilities`) maps an RBD image through `rbd-nbd` |
| kernel RBD and kernel CephFS clients | not built | `rbd/krbd` and `cephfs/kernelmount` work after you load your own modules; their optional batches `krbd_fixture`, `krbd_filesystem`, `cephfs_kernel_mount`, `kernel_client_diagnostics` and `kernel_client_recovery` run then |

No test or fixture operation loads a kernel module or changes a Desktop
setting. To load modules that you build and supply, use the explicit
[module setup](../guides/desktop-modules.md); on the investigated Desktop
target only a VM restart removes them. This repository does not build or
distribute kernel modules: preparing `.ko` files that match your Desktop VM,
and reassessing them after every Desktop update, is up to you.

## Local checks without Docker

Run `make pre-push` from the repository root with the
[prerequisites](#prerequisites) above. It starts no containers and stops at
the first failed stage. To diagnose a failure, rerun the corresponding
command below. These are the stages in execution order:

```sh
make check        # make test, make race, make vet and make tag-compile
make lint         # golangci-lint with the build tags listed in .golangci.yml, as Code checks runs it
golangci-lint run --build-tags all ./...   # lint of the plain all build alone
python3 -m unittest discover -s .github/scripts -p 'test_*.py'
python3 -m unittest discover -s scripts/desktop -p 'test_*.py'
python3 -m unittest discover -s internal/integration/goceph -p test_run.py
python3 .github/scripts/tag_scenarios.py plan --verify --output artifacts/tag-plan.json
```

To rerun just one part of `make check`:

```sh
make test         # CGO_ENABLED=0 go test -mod=readonly ./..., then ./rgw/multisite/ under each bug tag and both
make race         # CGO_ENABLED=1 go test -mod=readonly -race ./...
make vet          # CGO_ENABLED=0 go vet -mod=readonly ./...
make tag-compile  # test-only-code and test-double checks, then compile the tag unions below
```

Run `make vulncheck` separately for the [vulnerability scan](ci.md#vulnerability-check).
[Code checks](ci.md#code-checks) describes the hosted jobs.

Some changes need additional checks outside `make pre-push`:

- A public API change: regenerate and approve its catalogue and run
  `go run ./internal/tools/apinaming check` (see
  [Package layout and the export inventory](#package-layout-and-the-export-inventory)).

- An image requirement change: compare the library's operation registry with
  the images repository's documented contracts, as
  [Image requirement checks](../internals/image-requirements.md) describes:

  ```sh
  python3 .github/scripts/check_image_requirements.py --images-root ../ceph-testcontainers-images
  ```
- A change under `.github/workflows`: run actionlint as Code checks does:

  ```sh
  go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 \
    -shellcheck= -pyflakes= -ignore 'property "check_run_id" is not defined' \
    -ignore 'unexpected key "cache-mode" for "(workflow|job)" section'
  ```

- A change to what a fixture does to a cluster or observes: an integration
  run of the affected tests (see
  [Running integration tests](#running-integration-tests)).

`make test`, `make race` and `make vet` see only untagged files.
`make tag-compile` compiles (`-run '^$'`, nothing executes) the module with
`integration` alone, so shared helpers cannot require an unrelated capability
tag, and then the `all` union and the opt-in unions listed in the Makefile.
Files gated on `integration && ... && ci_optional && ci_batch_<name>` (most
optional batches, the role-image batches included) are not in these unions,
because none of them sets `integration` together with a batch tag, and
`make lint` does not see them either.
`make tag-compile` cannot check every CI batch's helper dependencies;
[`plan --verify`](#verify-batch-profiles-before-pushing) compiles every
required and optional profile, which takes several minutes.

The standard and calibration lint configurations cover the default compatibility branches.
They exclude the [tagged variants](../guides/bug-compatibility.md#registered-tags).
The tags are independent and compose.
`make tag-compile` compiles each tagged variant separately and together and checks the test-support boundary for each.

## Build tags

| Tag | Selects |
| --- | --- |
| `integration` | Base tag of every Ceph integration file. Alone, the tests that need no capability tag. |
| `features` | Server fixtures and client recipes. |
| `auth` | Client identity and Cephx capability tests. |
| `topology` | MON/MGR/MDS/RGW composition and node lifecycle. |
| `multicluster` | RBD/CephFS mirroring and RGW multisite between clusters. |
| `hostnetwork` | Host-network-only scenarios. |
| `diagnostics` | Diagnostics collection. |
| `all` | The whole normal suite, regardless of capability or CI tags. |
| `native_regression` | Opt-in experiments for known upstream Ceph defects. Pair it with `all` to compile these cases. |
| `goceph` | The Linux go-ceph consumer test. Not part of `all`. |
| `cephfs_fuse` | The `ceph-fuse` mount and fcntl lock tests. Not part of `all`. |
| `cephfs_fscrypt` | The CephFS fscrypt experiment case (kernel and `ceph-fuse` clients). Not part of `all`. |
| `osd_encrypted_store` | The OSD on a test-owned LUKS2 dm-crypt backing store (`TestEncryptedBlockDeviceOSD`). Not part of `all`. |
| `role_images` | Constrained role-image routing tests. Not part of `all`. |
| `debug_overhead`, `debug_ms_window` | Debug-level overhead measurements in `internal/debugoverhead`. Not part of `all`. |
| `capture_archive` | The native capture-archive test in `internal/capturearchive`. Not part of `all`. |
| `ci`, `ci_<category>`, `ci_batch`, `ci_batch_<name>`, `ci_optional`, `ci_sdk` | Set only by the CI runner. Do not pass them by hand. |

Most constraints begin with `all || (...)`, so `all` overrides capability and
CI tags there: `-tags=all,ci,ci_short` filters nothing. The exceptions are
optional and opt-in files (`native_regression`, `cephfs_fuse`, `cephfs_fscrypt`,
`osd_encrypted_store`, most `ci_optional` batches), which add their own tag and
are not selected by `all`, and recovery tests split into a parent file and
per-batch copies (for example `rbd_receiver_readiness`): the parent drops out
under any CI batch and the copies need their exact batch tags. To run one
batch, use the [tag runner](#one-ci-batch-exactly-as-ci-runs-it). The `all` tag is unrelated
to the Ceph `all` role image.

`ceph_bug_` tags for [bug-ID compatibility](../guides/bug-compatibility.md) are not test
selectors: `all` never selects them, and the CI runner takes them only through
an explicit `--bug-compatibility` selection (see
[Bug compatibility selection](ci.md#bug-compatibility-selection)).

## Test-only code

Test-only code is bounded by imports, one seam and declaration rules, not by a
build tag. It stays ordinary untagged source that `go build ./...` compiles.

- Code that only one package's tests use is a `_test.go` file of that package.
- Code that tests of several packages share (a synthetic `ceph.Container`,
  lock and registry access, fake CLIs, accessor wrappers) lives in
  `internal/testhelper`, `internal/clustertest` or `internal/clusteraccess`.
  Fixtures that the tests of `cephfs` or `rgw` and their feature packages
  share live in `cephfs/internal/fstest` or `rgw/internal/gwtest`.
  Only `_test.go` files import them.
- Unexported `ceph` state is reachable only through `ceph/unit_access.go`,
  which sets `hookreg.Test` to an unexported `unitAccess` value.
  `internal/testhelper` is its only caller.
- No public package has a `Test*` function or method, or a test-config or
  test-state type, in a non-test file.

`make tag-compile` enforces this with
`go run ./internal/tools/testsupportcheck`, driven by
`internal/tools/testsupportcheck/manifest.json`. Add a new shared test helper
package to that manifest in the same change. The next step,
`go run ./internal/tools/testdoublecheck`, requires each exported declaration
of the package, except the `harness_packages` (`internal/integration/harness`),
to carry a `//testdouble:<class>` directive (see the
[test-double inventory](test-double-inventory.md)).

The check reads source and `go list` metadata only. It limits who imports the
helpers and who reads the seam; it makes no claim about which symbols a linked
binary contains.

## Running integration tests

Always pass `-count=1` to Docker-backed runs.

### One test

`-tags=all` compiles every normal test:

```sh
CGO_ENABLED=0 go test -tags=all -count=1 -v -timeout=30m \
  -run '^TestRGWS3$' ./internal/integration/rgw
CGO_ENABLED=0 go test -tags=all -count=1 -v -timeout=90m \
  -run '^TestMultiClusterRBDReceiverReadiness$/^bridge$' ./internal/integration/rbd
```

Optional tests also need their opt-in tag, for example
`-tags=all,native_regression`. A test that declares network modes runs in each
of them; `CEPH_TEST_NETWORK=bridge` (or another mode) selects one (see
[Network modes](ci.md#network-modes)).

### The whole suite

```sh
make test-all                       # -tags=all -count=1 -v -timeout=180m ./...
ALL_TEST_TIMEOUT=6h make test-all
```

It runs the default suite, the tests that build with `-tags=all`, one package
at a time (`-p 1`), and takes hours. Tests within a package still run
concurrently when they opt in and `CEPH_TEST_PARALLEL` is set (see
[Running tests in parallel](#running-tests-in-parallel)). The optional
batches need their own tags and are not part of it (see
[Optional tests](#optional-tests) and
[Native regressions](ci.md#native-regressions)). Prefer one test, a
[Make target](#make-targets) or one CI batch.

### One CI batch, exactly as CI runs it

List the batches and their budgets without Docker, then run one entry:

```sh
python3 .github/scripts/tag_scenarios.py plan --output artifacts/tag-plan.json
python3 .github/scripts/tag_scenarios.py run \
  --category short --batch default --package ./internal/integration \
  --directory artifacts/local-short-default
```

`run` compiles the batch profile, checks the compiled test list against the
source, runs the batch with its timeout and writes `native.log` and
`report.json` into `--directory`, which must not exist yet. It applies the CI
pass rules ([How a batch passes](ci.md#how-a-batch-passes)), fixes
`CGO_ENABLED=0`, `GOWORK=off` and `GOFLAGS=-mod=readonly`, unsets
`CEPH_TEST_RBD_CLIENT_IMAGE` and passes every other variable through.
`artifacts/` is git-ignored.

Optional batches use the `optional` subcommand:

```sh
python3 .github/scripts/tag_scenarios.py optional \
  --batch native_rgw_translation \
  --package ./internal/integration/experiments/rgw_sync_policy_translation \
  --directory artifacts/local-native-rgw
```

Other optional batches include `native_shuffle`, `cephfs_fuse`,
`cephfs_fscrypt` and `osd_encrypted_store`. Native experiments report
`REPRODUCED` or `NOT_REPRODUCED` after their prerequisites and observations
succeed. See [Experiment result lines](#experiment-result-lines) for how to
interpret the result.

#### CephFS mount prerequisites

`cephfs_fuse` needs `/dev/fuse`,
`CAP_SYS_ADMIN` and `apparmor=unconfined`, which a rootful engine whose kernel
has FUSE allows: a Linux Docker Engine, or Docker Desktop (see
[Native regressions](ci.md#native-regressions)). `cephfs_fscrypt` needs the same
privileges and, for its kernel subtest, a host kernel with the ceph filesystem
type already registered.
Both batches report the missing requirement and fail without loading modules or skipping.

#### Block I/O faults

`block_io` (`TestBlockIOMainDeviceRecovery`, `TestBlockIOReleaseAfterFailedAttach`
and `TestBlockIORecoveryReadDeadline` in `internal/integration`) qualifies
`fault/blockio` through its public API. It runs `blockio.HelperImage`, pulled
by tag like any other test image; `CEPH_TEST_BLOCKIO_HELPER_IMAGE` selects
another contract-1 helper instead. The engine host must already have loop
devices and device-mapper with the `linear` and `error` targets. A missing
`delay` target is recorded as not eligible, and fails the batch when
`CEPH_TEST_BLOCKIO_REQUIRE_DELAY=1`, as CI sets it. See the
[Block I/O faults](../guides/fault-blockio.md).

#### Encrypted OSD store

`osd_encrypted_store` (`TestEncryptedBlockDeviceOSD` in `internal/integration`)
runs one BlueStore OSD on a linear device-mapper node over a LUKS2 dm-crypt
mapping of a loop device whose backing file lives on a privileged keeper's
tmpfs. The keeper runs the client role image, which ships `cryptsetup`, and
binds the engine host's `/dev`. The test holds the key and passes it to
`cryptsetup` on standard input only. It locks the store (the OSD stops, the
node gets an `error` table, the mapping closes), checks that a start of the OSD
fails, that a missing or wrong key is refused without a mapping or a header
change, then unlocks with the right key and requires the original OSD ID, UUID,
store, device number and acknowledged bytes. The release removes a mapping or
loop only while it still has the DM UUID, device number or backing inode the
test recorded when it created it, and keeps anything that only shares the
test's name; `TestEncryptedBlockStoreKeepsACollidingMapping` creates such a
mapping first and checks that it survives. The OSD has no separate DB or WAL
device, so BlueFS shares the encrypted main device; the OSD data directory in
its container (keyring, fsid, `block` link) is not encrypted. The key is an
external test secret, not ceph-volume `--dmcrypt` provisioning or lockbox key
retrieval. The engine host's kernel must have the device-mapper `crypt` target
registered (`modprobe dm_crypt` on the host); the test reads the registered
targets first and fails naming the target, and never loads a module, except
that a GitHub-hosted runner may load it on demand. The Docker Desktop kernel
builds the target in (table above), but the test has not been run there.
Outside the tag runner:

```sh
CGO_ENABLED=0 go test -tags all,osd_encrypted_store -count=1 -v -timeout=30m \
  -run '^TestEncryptedBlock(DeviceOSD|StoreKeepsACollidingMapping)$' ./internal/integration
```

#### Kernel client owner loss

The controller kills a separate owner with SIGKILL during creation, after creation and after SUT hand-off.
Ryuk removes the victim's helpers, consumers and clusters.
The test checks that a conflicting allocation is refused and a busy device is retained.
A later process calls [kernelclient.Recover](../guides/ceph-kernelclient.md#recovery) and verifies each release independently in the engine kernel.
Live mappings and mounts in both the controller's and the victim's cluster must survive, as must a replacement using a released device number.
Fresh I/O checks that the surviving clients still work.

#### Fixture process interruption

The child process receives SIGKILL during container creation or after a successful RADOS write and read.
Other runs end after I/O through a Go test timeout or an unrecovered panic.
The controller records the child's session and its labeled containers, networks and volumes.
Ryuk must remove them within two minutes without child cleanup.
The controller fails on leftovers and removes them by recorded identity only.
A foreign-session bystander must survive, a fresh fixture must start and the runtime cleanup check must find no leftovers.

This probe covers one Ryuk-enabled engine.
Workflow cancellation, runner loss, daemon or VM restart and [kernel state](../guides/ceph-kernelclient.md#three-kinds-of-cleanup) require separate evidence.

### Running tests in parallel

Tests whose first statement is `harness.ParallelWhenEnabled(t)` run concurrently when
`CEPH_TEST_PARALLEL` is an integer of 2 or more; at most that many run at once,
each holding its slot until its cluster is terminated. Unset or `1` keeps every
test sequential. Any other value fails the test. CI uses `2`.

## Choosing images

CI supplies the published role tags through `CEPH_TEST_ESSENTIAL_IMAGE`,
`CEPH_TEST_CLIENT_IMAGE`, `CEPH_TEST_CEPHFS_IMAGE`, `CEPH_TEST_RBD_AUX_IMAGE`,
`CEPH_TEST_RGW_IMAGE` and `CEPH_TEST_MGR_MODULES_IMAGE`, only for the roles
the batch declares. A missing selected role never falls back to essential.

Without role variables a local run uses the internal test aggregate for every role, or
the aggregate image in `CEPH_TEST_IMAGE`. The internal default is
`ghcr.io/jsyoo5b/ceph-testcontainers-all:official-20.2.6`, a release
tag: an engine that already has it keeps its local image, so run
`docker pull` on it to pick up a republished build. Every image variable
takes whatever reference you give it (a tag, a local image, a digest
reference when you want one exact build) and passes it on unchanged; which
build runs is your choice, and the repository keeps none. For split images,
set essential and the roles the test needs:

```sh
CEPH_TEST_ESSENTIAL_IMAGE=registry.example.com/ceph:essential \
CEPH_TEST_CLIENT_IMAGE=registry.example.com/ceph:client \
  CGO_ENABLED=0 go test -tags=all -count=1 -v -run '^TestRBDLifecycle$' ./internal/integration/rbd
```

Tentacle 20.2.x is the default. For Squid, set
`CEPH_TEST_IMAGE=quay.io/ceph/ceph:v19.2.8`, the patch CI runs; other patches
are covered only as far as
[Supported releases](../guides/releases-and-images.md#supported-releases)
says. For upstream Quincy 17.2.2 use `-tags=all,ceph_bug_55304`.
For RGW multisite on 19.2.6 use `-tags=all,ceph_bug_74579,ceph_bug_79803`
for bootstrap and forwarded creates (see
[Bug compatibility](../guides/bug-compatibility.md#registered-tags)).

`scenario-default` and `scenario` default to `SCENARIO_IMAGE_LAYOUT=all`, which unsets
the role variables and runs the internal test aggregate even if `CEPH_TEST_IMAGE` is
exported. To use your own images, set all five role variables and
`SCENARIO_IMAGE_LAYOUT=roles`; a missing variable stops Make.

### Reproducing CI's role images

CI uses the published `ghcr.io/jsyoo5b/ceph-testcontainers-<role>:official-<release>`
tags and runs the tests by those tags (see
[CI](ci.md#role-images-of-a-run)). Pull them locally without running a test:

```sh
python3 .github/scripts/run_image_matrix.py --variant official --layout roles \
  --release 20.2.6 --prepare-only --output-dir artifacts/role-preparation
```

Use `--release 21.2.2` for Umbrella or `--release 19.2.8` for Squid, and `--roles essential` (or another list) to
prepare only some roles. The script pulls only missing images, never builds,
and refuses an existing `--output-dir`. An engine that already has a role
tag keeps that image: `docker pull` the tag first to run what the registry
publishes now. `summary.json` lists the `CEPH_TEST_*` values, which are the
role tags, under `prepared_environment`; export them for a test or the tag
runner. Under `images` it records what the engine reported for each tag
(image ID, any registry digests, platform). That is a record of the
preparation and no input: to run another build, set the variables to the
references you choose.
`make scenario` with `SCENARIO_IMAGE_LAYOUT=roles` needs all five role
variables, so use it only after preparing every role; with a subset, run the
batch with `tag_scenarios.py run` or `optional` instead.

### Image compatibility checks

`make image-compatibility` runs nine representative lifecycle, service and
multicluster tests with the selected images.
It compiles the normal suite with `-tags=all` and selects the nine tests with the Makefile’s `-run` expression.
`make image-matrix` selects one published combination and runs the same tests:

```sh
make image-matrix IMAGE_VARIANT=debian IMAGE_LAYOUT=roles IMAGE_PLATFORM=linux/arm64
```

`IMAGE_VARIANT` is `official`, `debian` or `ubuntu`; `IMAGE_LAYOUT` is `all`
or `roles`; `IMAGE_PLATFORM` must be the engine's native architecture. Call
`run_image_matrix.py` directly with `--release 19.2.8` for Squid. Whether an
image satisfies the role contract is checked by ceph-testcontainers-images,
not by this suite.

### What features may rely on in images

Features may rely only on what the official `quay.io/ceph/ceph` image ships,
split into the roles that ceph-testcontainers-images defines (its
[role contract](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/IMAGE_REQUIREMENTS.md#roles)
is the authority): `essential` (MON, MGR, OSD, `ceph` CLI),
`client` (`rados`, `rbd`, Python bindings), `cephfs` (MDS, `cephfs-mirror`),
`rbd-aux` (`rbd-mirror`, caches) and `rgw` (`radosgw`, `radosgw-admin`). The
control container runs the `ceph` CLI from the essential image; `rados` and
`rbd` run in the client toolkit and `radosgw-admin` in the rgw role.

- The image has no `tc`, `ip`, `iptables`, `nft` or external `timeout`.
  Inject network faults with Ceph messenger options or Docker network
  operations (see [Fault injection](../guides/fault-injection.md)).
- Server images need no compilers, headers, go-ceph, kernel mount tools or
  Vault. Those go in client or service containers that the test starts.
- The module supplies FSID, keys, configuration, daemon IDs and entrypoints at
  run time. Do not depend on a distribution, package names or image labels.

## Make targets

Every Docker target takes a timeout override, for example
`MULTICLUSTER_TIMEOUT=90m make multicluster`. The targets run
`./internal/integration/...` with `-p 1`, one test package at a time, because
each package starts its own clusters.

| Target | What it runs | Timeout variable (default) |
| --- | --- | --- |
| `test-all` | `-tags=all ./...` | `ALL_TEST_TIMEOUT` (180m) |
| `integration`, `scenario-default` | `-tags=integration` | `INTEGRATION_TIMEOUT` (20m) |
| `scenario` | One CI batch through the tag runner | the batch's own budget |
| `multicluster` | `-tags=all -run ^TestMultiCluster` | `MULTICLUSTER_TIMEOUT` (60m) |
| `hostnetwork` | `-tags=all -run ^TestHostNetwork` | `HOSTNETWORK_TIMEOUT` (40m) |
| `image-compatibility`, `image-matrix` | Representative tests with chosen images | `IMAGE_COMPATIBILITY_TIMEOUT` (40m) |
| `goceph-linux` | go-ceph consumer check | set by the harness |

`make scenario` runs one batch with the tags, budget and pass rules that CI
uses. The tag runner takes the batch's tests from the build tags and metadata
of the test sources, so the Makefile keeps no list of test names and a new
test joins its batch without a Makefile change:

```sh
python3 .github/scripts/tag_scenarios.py plan --output artifacts/plan.json
make scenario SCENARIO_CATEGORY=recovery SCENARIO_BATCH=container_pause
```

`plan.json` lists every category, batch and package. A batch that several
integration packages have (such as `short`/`default`) also needs
`SCENARIO_PACKAGE`, for example `./internal/integration/rbd`. The run's logs
and report go to
`SCENARIO_DIRECTORY` (default `artifacts/scenario-<category>-<batch>`), which
must not exist yet. To run one test, use `go test -tags=all -run` (see
[One test](#one-test)).

`make goceph-linux` needs two images prepared on the local engine: a client
with `/usr/local/bin/go-ceph-probe` and the native libraries, and a runner
with the `integration,goceph` test binary. The harness never builds or pulls
them and needs host networking:

```sh
CEPH_TEST_GOCEPH_CLIENT_IMAGE=ceph-testcontainers-goceph:20.2.6-client \
CEPH_TEST_GOCEPH_RUNNER_IMAGE=ceph-testcontainers-goceph:20.2.6-runner \
make goceph-linux
```

The default selection requires completed `TestGoCephLinux/bridge` and
`TestGoCephLinux/host` runs and a passing parent test. A custom `--test-run`
selection must complete at least one supported mode and every mode it starts.
Its result covers only the modes in `execution.completed_modes`, recorded
alongside the selection. A missing test or wrong build tag is `no_execution`;
skipped modes, an empty mode selection and unfinished runs are `incomplete`;
a failing scenario is `native_failure`. These outcomes cannot report PASS,
even when Docker exits zero and container cleanup succeeds.

The harness compares the probe's linked go-ceph version with the probe
module's `go.mod`, so rebuild the client image after a go-ceph update.

`TestRGWS3KeyRotation`, `TestRGWOwnedRole`, `TestRGWWebIdentity`,
`TestRGWPublicSDKConsumer` and `TestRGWStableEndpoint`
(`internal/integration/rgw`) play the S3 and STS SUT
with the AWS SDK probe in `internal/integration/awssdk/probe`, a separate
pure-Go module. The test builds it with the `go` command that runs the test,
outside the workspace, so the runner needs that toolchain and access to the
probe's module downloads; it needs no prepared image. `-ca-file` makes the
probe trust an HTTPS endpoint through that CA only, and it reports a
certificate it cannot verify as `untrusted`, apart from an S3 refusal.
`TestRGWPublicSDKConsumer` builds its fixture through public entry points
only and logs the Ceph version, images and S3 SDK version it ran with.

`TestConsumerEvidenceIPCFixture` (`internal/integration`) builds the
`internal/consumerevidence/ipcfixture` command with the `go` command that runs
the test and drives it as a separate fixture process; that example imports no
internal package, which `TestImportsOnlyPublicPackages` checks without Docker.

## Writing a new integration test

### Files

A scenario lives in the test package of its area: `internal/integration/rbd`,
`internal/integration/cephfs` or `internal/integration/rgw` when it is about
that service, and `internal/integration` (package `integration_test`) for the
cluster and everything else. Each package compiles and runs alone, so a change
in one area does not edit or rebuild the others. Cross-build
characterizations and upstream bug reproducers are the exception; see
[Experiment cases](#experiment-cases).

Code that tests of more than one of these packages call lives in
`internal/integration/harness`. Go lets a test of another package see only
non-test files, so the harness is a non-test package that only test files may
import (`internal/tools/testsupportcheck` enforces that), and what other
packages use is exported. Keep a helper in its test package while only that
package uses it, and move it into the harness when a second package needs it.

In the test package, the scenario takes two files:

1. `<topic>_integration_helpers_test.go` holds the scenario body as a plain
   function such as
   `testMyFeature(t *testing.T, opts ...testcontainers.ContainerCustomizer)`.
   Its constraint has no CI terms (`//go:build all || integration`, optionally
   narrowed by capability tags) and it has no `//ci:` line.
2. `<topic>_integration_test.go` holds only the `Test...` functions, the CI
   category and batch in its constraint, and exactly one `//ci:` line before
   `package`.

```golang
//go:build all || (integration && (!ci || (ci_short && (!ci_batch || ci_batch_default))))

//ci: timeout=20m job-timeout=35

package integration_test

func TestMyFeature(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	testMyFeature(t)
}

func TestHostNetworkMyFeature(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	testMyFeature(t, ceph.WithHostNetwork())
}
```

`all ||` puts the test in the normal suite (the planner rejects a required
test that `all` does not compile). `integration` and capability tags select it
in capability runs. `!ci ||` keeps it there, while under `ci` it compiles only
for `ci_<category>`, and `(!ci_batch || ci_batch_<name>)` limits a batch run
to its own files.

### Categories

| Category | Use it for |
| --- | --- |
| `code` | Docker-free helper tests in a Docker test package |
| `environment` | Docker behaviour without Ceph |
| `short` | Basic bootstrap, services and client fixtures |
| `topology` | Cluster composition, node lifecycle, diagnostics |
| `multicluster` | Independent clusters, zones and peers |
| `recovery` | Faults, partitions, removal and recovery |

The tag is `ci_<category>`. `short` is a selection, not a time limit. Which
batches a pull request, a push to `main` and Periodic run is described
in [Pull request scope](ci.md#pull-request-scope) and
[Periodic runs](ci.md#periodic-runs). A test must pass on every release in
[Supported releases](ci.md#supported-releases).

### Runtime cache writes

GitHub scopes a cache write to the event ref. A checkout override selects
the code that runs inside that scope. Plan may save the shared Go module and
build caches on a miss when the selected revision belongs to that run:

| Caller | Checkout and cache policy |
| --- | --- |
| Push, scheduled run or dispatch without an override | Plan uses the event commit and can populate the event ref's caches. A pull request uses its merge ref and can populate that PR's caches. |
| Manual Short, ARM64 or Periodic storage run | The dispatcher can select another checkout. An empty override or the exact event SHA permits a save. A different SHA or symbolic name is restore-only, even if the name currently points to the event commit. |
| Periodic representative campaign | Pin resolves the selected ref once. Plan can save only when that resolved SHA equals the event SHA. |
| Periodic sample plan and sequential sample | The scheduled event or a dispatch selects the source; the sample uses the SHA frozen by its plan. Both jobs only restore caches. |
| CI command | An authorized command selects a PR head. Validation only restores caches and its tagged-runtime call explicitly disables saves. The manual dispatch in this workflow republishes a structural report without running tagged-runtime. |

The reusable runtime jobs only restore. The switches above govern the workflow's
explicit cache-save steps. Selecting a revision for a privileged manual run
still requires trusting the code it will execute.

### Batches and the `//ci:` line

- To join a batch, copy its constraint and `//ci:` line exactly. All files of
  a batch declare the same values, and the new test shares the batch timeout.
- To create a batch, pick a new `ci_batch_<name>` (`[a-z][a-z0-9_]*`). CI
  discovers it from source; do not edit workflows, matrices or the Makefile.
- `//ci: timeout=<duration> job-timeout=<minutes>`: `timeout` is the Go
  `-timeout` for the batch process (at most 6h); `job-timeout` is the job limit
  in minutes (1 to 360) and must exceed `timeout`. Leave at least ten minutes
  between them for checkout, compilation, image pulls and cleanup checks.
- `checker=` and `case=` are reserved for the strict completion checkers of
  the CephFS quiescence/recovery and RBD receiver batches.
- `image-roles=` lists the role images the batch needs (`essential`, `client`,
  `cephfs`, `rbd-aux`, `rgw`, `mgr-modules`; `essential` required). Without it
  CI prepares the five dependency roles. RADOS/RBD uses `essential,client`,
  CephFS adds `cephfs`, mirrors and caches add `rbd-aux`, gateways add `rgw`.
  `mgr-modules` is optional and never a default: it is the official MGR
  module bundle with the modules outside the essential baseline, such as
  prometheus, and only the official variant publishes it. A test reads it with
  `harness.MGRModulesImage` and puts it in `ImageSet.MGR`.
- `representative=<theme>` (`topology`, `auth`, `mirroring`, `recovery`,
  `flaky`) adds the batch to the periodic campaign (see
  [Representative campaign](ci.md#representative-campaign)). Choose short
  batches; use `flaky` for a known intermittent failure to keep measuring.
- `architecture=arm64` adds the batch to the native ARM64 cohort that Ceph
  arm64 runs on a native ARM64 runner (see
  [Native ARM64 cohort](ci.md#native-arm64-cohort)). Keep the cohort small:
  startup, helper and tool execution, native observation and cleanup. A batch
  whose host prerequisites (cgroup controllers, device-mapper) are not
  established on that runner stays out of it.
- When a batch approaches its budget, move a long independent test into its
  own batch instead of raising the limit. Keep short related tests together.
- A batch is one CI job, and each job pays about two minutes before and after
  its tests (compilation, freeing runner storage, image pulls, the cleanup
  check) plus the wait for a runner. So add a short test to an existing batch
  of its package and image roles rather than creating a batch for it. The
  short category groups its quick tests this way: `daemon_basics`,
  `daemon_operations`, `network_faults`, `address_families`, `cephfs_clients`,
  `cephfs_fixtures_admin`, `cephfs_fixtures_data`, `rbd_fixtures_basic` and
  `rbd_fixtures_mirror` each run several tests that keep their own clusters
  in one job, about ten minutes of tests each.

### Suites that share one cluster

A batch shares a job, not a cluster: every test starts and terminates its own.
A `testify/suite` may serve several cases from one cluster when they need the
same topology, create and name their own resources, change no daemon and
restore what they override. `TestRADOSPoolCases`
(`rados_pool_suite_integration_test.go`) is the example: one single-OSD
cluster per network mode for the pool-level RADOS cases.

- `SetupSuite` starts the cluster under the suite's test, so its cleanup ends
  the cluster after the last case. Each case uses `s.T()` and its own context.
- The suite's `sharedClusterGate` checks the cluster before every case and
  after a failed one. Once the cluster is not clean, every later case fails at
  once, naming the case that broke it; nothing is reset or retried.
- No case may depend on another having run or passed. Run one case alone with
  `-run '^TestRADOSPoolCases$/^bridge$/^TestObjectReceipts$'`.
- Cases that stop, kill or pause daemons, change topology or fault the network
  keep their own clusters.
- `testify/suite` runs its cases one at a time; do not move tests that use
  `harness.ParallelWhenEnabled` into a suite without accepting that.
- Methods may live in other files of the batch. The catalog records each
  `Type.Method` and the types each test passes to `suite.Run`. The planner
  counts a methods-only file as a source of the batch, and the completion proof
  requires every method to run and pass as a leaf of the test that runs its
  suite.

### Shared helpers must compile in every batch

CI compiles each batch alone, with only its own `ci_batch_<name>` tag, so a
helper defined in batch A's file does not exist when batch B compiles. `go
vet`, `make tag-compile` and `-tags=all` compile everything at once and miss
this. Put any helper used from more than one file into a helper file without
CI terms.

### Verify batch profiles before pushing

Run this after adding, moving or renaming an integration test file, or making
a test call a helper from another file:

```sh
python3 .github/scripts/tag_scenarios.py plan --verify --output artifacts/tag-plan.json
```

It needs no Docker but compiles each profile, so it takes several minutes. It
fails on a file outside `all`, a missing or duplicate category or batch, a
missing, duplicate or malformed `//ci:` line (or one in a helper file),
differing budgets within a batch, and any build whose compiled test list
differs from the source. Code checks runs it for every pull request.

### Writing the test body

- Start clusters with `harness.NewServiceCluster(t, opts...)`, or
  `harness.IntegrationImages(t)` plus `harness.NewServiceClusterWithOptions` for a custom
  first image. These honour the image variables, attach a client container
  and register cleanup that prints daemon log tails on failure.
- When calling `Run` yourself, register cleanup as soon as it returns a
  non-nil container, even with an error.
- Bound each phase with `context.WithTimeout(t.Context(), ...)`. In
  `t.Cleanup`, derive from `context.Background()`, because `t.Context()` is
  already cancelled. See [Contexts and cleanup](../guides/contexts-and-cleanup.md).
- Prove the effect with a real client: bytes read back, a denied request, an
  arrived replica. A CLI exit code alone is not evidence.
  `harness.ExecCommand(t, ctx, client, args...)` fails the test on a non-zero exit. See
  [Native commands](../guides/native-commands.md).
- Add a `TestHostNetwork...` variant when the feature touches addresses, ports
  or client connectivity.
- Never call `t.Skip` to leave out a test; CI counts skips as failures. The
  only skips report a missing local prerequisite (see
  [How the suite is organised](#how-the-suite-is-organised)). When a release lacks a
  capability, assert the classified refusal from the shared table (see
  [Release differences](#release-differences)):

  ```golang
  if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWAccountUserModePipe) {
      harness.RequireCapabilityRefused(t, err, cluster, harness.CapabilityRGWAccountUserModePipe, detail)
      return
  }
  ```

- Call `harness.ParallelWhenEnabled(t)` only if the test touches nothing but its own
  clusters and containers: not for tests that inspect engine-wide Docker
  resources or events, need fixed host ports, or call `t.Setenv`.
- To collect evidence on failure, call `diagnostics.Collect` from
  cleanup with a short background context.

### Optional tests

An optional known-defect experiment uses `native_regression` and
`ci_optional`. Require successful setup and trigger controls, and report the
observed defect outcome with an experiment result line. Declare an opt-in
build constraint:

```golang
//go:build (all || (integration && multicluster)) && native_regression && (!ci || (ci_optional && (!ci_batch || ci_batch_my_regression)))
```

The source is the inventory of optional batches: each is the
`ci_batch_<name>` of a file whose constraint names `ci_optional`, and no
document lists all of them.

### Experiment cases

A test whose assertion characterizes a native behaviour across Ceph builds,
or reproduces a known upstream defect, is an experiment case: its pass means
"the native behaviour was recorded" or "the defect is absent", not "the
fixture works". Each case is its own test package in
`internal/integration/experiments/<service>_<case>/` (package
`<service>_<case>_test`), named for the service it belongs to, for example
`rbd_schedule_remove` or `mon_log_ack_peon`. Ordinary fixture tests and
established fixture regressions stay in their area's package even when they
run on several releases; classify by what the assertion means, not by the
releases it runs on. An assertion about native Ceph behaviour stays a
characterization when it passes on every supported image, and a release
guide entry that documents the behaviour does not change that. When one test
mixes fixture coverage with native characterization, split it by subtest:
`TestCephFSRemovalKeepsSurvivorAffinity` and `TestRGWExternalKMS` keep the
fixture parts, and `cephfs_authorization_isolation` and
`rgw_kms_failure_modes` hold the native ones.

Each case has a tier that decides where it runs (see
[Experiment case tiers](ci.md#experiment-case-tiers)):

| Tier | Build constraint | Runs |
| --- | --- | --- |
| Docker-free unit tests of a case (judgement, readers) | the `code` category, batch `pure` | Code checks, every change |
| Cheap deterministic case, a characterization or a reproducer | a required batch of a non-`short` category | a pull request that changes a file of the case, `ci:full`, Periodic |
| Known-defect reproducer reserved for explicitly requested runs | an optional `native_regression` batch | only on request |
| Case with privileges or host prerequisites no required runner has | an optional batch with its own opt-in tag (`cephfs_fscrypt`) | only on request |

- Its `_test.go` files keep the usual build constraints, `//ci:` lines and
  batches. A case directory does not make a test manual-only, and moving a
  case changes its package path, so run
  [`plan --verify`](#verify-batch-profiles-before-pushing) and update every
  `--package` that names it.
- A case that reproduces a known defect is a standalone test written at
  consumer-code level as given, when and then, with nothing shared between
  cases:
  - A failure in the given or when steps (setup, controls, preconditions,
    the trigger) fails the test. That is a real problem with the case or the
    fixture.
  - The then step decides whether the documented symptom occurred and only
    reports it, in one [result line](#experiment-result-lines) per
    independently evaluated defect. The result never fails the test.
  - The image is the only input that changes the given step's premise. It is
    a package-level string variable, `image`, whose default is the release
    tag of an image that reproduces the defect: the published aggregate
    (`ghcr.io/jsyoo5b/ceph-testcontainers-all:official-<release>`),
    or the upstream tag (`quay.io/ceph/ceph:v<release>`) of a release that
    has no published aggregate. The default never names a digest
    ([image references](module-contracts.md#image-references)); the manual and
    its examples name images by tag too. An image that no longer reproduces
    the defect is one where the defect is resolved. The result comes from the
    symptom and the prerequisites observed on the image that ran, never from
    which build it is. Every container the case starts from a Ceph image
    (cluster, admin client, mirror daemon, gateway) runs that image: a case
    starts its cluster with `harness.NewSingleImageCluster` or the package
    `Run` functions, never with a helper that reads the batch's role images.
- Helpers the case alone uses stay in its `_test.go` files. A helper that the
  case shares with another package moves to `internal/integration/harness` as
  usual. A case does not get a bug tag, a weakened ordinary contract or a
  release-prefix branch because it exists.

#### Experiment case manuals

The case directory holds a `README.md` manual with what is specific to the
case, and links to [Running an experiment case](#running-an-experiment-case)
for the shared conventions instead of repeating them:

- the use case, the native contract and the trigger, with the upstream issue
  and fix links;
- the topology, image roles and other prerequisites, and the resource and
  time bounds;
- the tier, the batch and its budget, the measured run times, and the
  triggers that differ from the shared ones (for example the releases a
  `/ci run` makes sense on, or no `Experiments` entry);
- at least one directly runnable command, with the case's own `-run`,
  timeout, environment and flags, and for a reproducer the fixed image to
  inject, if any;
- the observations and controls, what each result or failure means for this
  case (observed bug, not reproduced, unavailable prerequisite, condition not
  established), and the releases and images it ran on with their results;
- cleanup and limits.

It describes the current reproduction, not a diary; logs and full reports
stay in issues and artifacts. Upstream Ceph issue and fix links go in this
manual; code comments, test messages, commits and pull requests describe the
mechanism instead.

#### Running an experiment case

Run a case from the module root. Its manual names the test, the batch and
any prerequisite of its own.

- **Build tags.** A case in a required batch needs `-tags=all`, one in an
  optional `native_regression` batch `-tags=all,native_regression`, and an
  opt-in case its own tag (`-tags=all,cephfs_fscrypt`). The Docker-free tests of a case
  run with a plain `go test` of its package.
- **Images.** A known-defect reproducer runs every Ceph container from its
  package variable `image` and ignores the image variables of
  [Choosing images](#choosing-images), including the role images that a CI
  batch exports. Another image is injected at link time, with any reference
  you choose:

  ```sh
  name=rgw_empty_sse_header   # the case directory
  go test -tags=all,native_regression -count=1 -v -timeout=20m \
    -ldflags "-X github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/experiments/${name}_test.image=quay.io/ceph/ceph:v20.2.6" \
    "./internal/integration/experiments/${name}"
  ```

  A case without that variable reads the image variables like any other
  integration test; its manual says so.
- **The tag runner.** `tag_scenarios.py` runs a case's batch exactly as CI
  does (see [One CI batch](#one-ci-batch-exactly-as-ci-runs-it)):
  `optional --batch <batch>` for an optional batch, `run --category
  <category> --batch <batch>` for a required one, each with
  `--package ./internal/integration/experiments/<case>`. It refuses an
  existing `--directory`, so give every run, such as each release of a
  comparison, its own (for example with a timestamp).
- **CI triggers.** A required case runs on a pull request only when a file of
  its directory changes, or with `ci:full`, and a Periodic sample can draw
  it. Any case's batch runs on a pull request's head with
  `/ci run <batch> [on <release>]` (see
  [Running chosen batches from a comment](ci.md#running-chosen-batches-from-a-comment)).
  The release selector sets the batch environment. A reproducer with its own
  `image` still runs its default image. The `image=` field in its result
  line identifies the image used for the observation.
  A known-defect reproducer that has an entry in `experiments.yml` runs
  through `Experiments`, which checks its results:

  ```sh
  gh workflow run Experiments -f case=<case> [-f image=<fixed image>]
  ```

  Every result line must be `REPRODUCED` on the default image. With a fixed
  image the case then runs again with it injected, and every result the
  default run reproduced must be printed again as `NOT_REPRODUCED`.
  `gh workflow run "Native regressions" --ref develop -f batch=<batch>` and `/ci run` run
  the batch and take only its pass or failure.

##### Experiment result lines

A known-defect reproducer that passes its given and when steps prints one
line per independently evaluated defect, and passes whatever it found:

```text
EXPERIMENT_RESULT case=<case>[/<subtest>] result=REPRODUCED|NOT_REPRODUCED image=<image> symptoms=[...]
```

`REPRODUCED` means the documented symptom occurred on the image that ran,
`NOT_REPRODUCED` that it did not; `symptoms` names what was observed. A
failure of a given or when step (a condition not established, an unavailable
prerequisite, a failed control) fails the test, which then prints no result
for that defect. The manual says what each result means for the case.

### Messenger coverage manifest

`messenger_coverage.json`
maps the environment requirements of a Messenger client to the tests that
prove them; the
[Messenger client fixtures guide](../guides/messenger-client-fixtures.md#coverage-manifest)
describes its rows and statuses.

`TestMessengerCoverageManifest` checks the manifest without Docker: every
named test and symbol exists, covered and partial rows have cases, every test
the daemon-to-daemon table cites is mapped, and a cited `TestName/subtest`
runs through `t.Run` in the test, a helper or another subtest. The validator
follows subtest names that are string literals, literal table fields in the
same function, or `harness.NetworkModes` modes; cite the top-level test otherwise. A
receipt marker must be in code the cited test reaches. Regenerate the reference from
a Ceph checkout at the pinned commit:

```sh
python3 .github/scripts/messenger_reference.py generate --source ~/ceph \
  --commit ed27c686770872022f4c1de04f6b0ac5d5384ded --release 20.2.5 \
  --output internal/integration/testdata/messenger_reference.json
```

The declaration/native-case evidence join, which connects reference
declarations to validated receipts, is documented in
`messenger_evidence.py`.

### OSD startup policy tests

The consumer side of these policies is the
[OSD startup calibration guide](../guides/osd-startup-benchmark.md).

The internal integration harness sets `osd_mclock_skip_benchmark = true` in its
bootstrap configuration before the initial OSDs start. The same configuration
reaches later OSDs and retained starts. Functional tests avoid calibration I/O
without changing the library default. Explicit storage policy takes precedence;
a later configuration file can replace the harness default key by key.

Calibration controls explicitly select Native or provide their comparison
configuration. Tests of unselected-policy precedence use image selection without
the harness default, so native calibration and central configuration remain
covered independently.

#### Native verification

The opt-in benchmark qualifier compares native/skip on fresh disk-backed and
tmpfs-backed BlueStore fixtures and keeps MemStore as an applicability control.
It records initial startup, later OSD addition and same-container restart
separately, with effective scheduler/skip/force/capacity settings, calibration
receipts, allocated bytes, tmpfs usage and daemon RSS where observable. Client
writes, recovery and owned cleanup remain assertions in both cohorts.

The startup-policy integration test separately exercises the public typed API,
contradictory local/central settings, initial/add/restart/retained-reopen paths
and exact-byte I/O. Native controls retain calibration; unselected policy still
honors existing central configuration. These tests require Linux and the
appropriate native build tags.
Compilation, live settings, observed calibration and full CI are different
validation layers.

### Release differences

Where the expected outcome differs between releases, the test selects it from
`ReleaseCapabilities` in
`internal/integration/harness/release_capabilities_integration_helpers.go`,
never from a release prefix of its own. `CapabilitySupported` first requires every
daemon to run the essential image's release, then answers from a probe or the
release row. Unsupported cases assert the error with
`RequireCapabilityRefused` and return. A mixed-release cluster, an unparsable
version, or a new major release without a row fails the test; an unlisted
patch uses its major release's row. `TestReleaseCapabilityTable` checks these
rules without a cluster.

Command-form differences that every supported release supports (the cluster's internal
`cephBefore`, reached through `internal/servicehook`, and
`multicluster.CephBefore`) belong to the fixtures and their own tests, not to
this table.

## Debugging a failing local run

- Read the `-v` output from the top: tests log the phase they reached, and the
  fixture helpers print daemon log tails on failure.
- A Go timeout prints `panic: test timed out after ...` with the running
  tests. Raise the timeout only after checking that the test was progressing.
- Ceph reports health and placement changes with a delay. Use the fixture's
  `Wait...` methods (see [Ceph](../guides/cluster.md)).
- To check that a run leaked nothing (the checker deletes nothing and assumes
  no other testcontainers-go session on the engine):

  ```sh
  python3 .github/scripts/check_runtime_cleanup.py snapshot --directory artifacts/cleanup-1
  # ... run the test ...
  python3 .github/scripts/check_runtime_cleanup.py check --directory artifacts/cleanup-1
  ```

  `check` waits up to 30 seconds for Ryuk, then fails on containers, networks
  or volumes labelled `org.testcontainers=true` that were not in the snapshot.
- Reproduce a CI failure with the tag runner and the same images; see
  [Reading a failing batch](ci.md#reading-a-failing-batch).

## What "done" means for a feature

A server-side fixture feature is done only when:

1. a public typed API, or a documented runnable combination of public APIs,
   achieves it;
2. tests check native server state and identity, not only command success;
3. tests check the real client effect (success, denial, failure and recovery,
   or replicated data) through a client;
4. tests check that the original state is restored or that owned resources and
   disposable clusters are cleaned up.

Unit tests, tag compilation, or the ability to run the commands through `Exec`
do not close an item. An implementation that cannot survive a partial failure
or lost reply, or that adopts or deletes resources it did not create, is not
done. Wrapping every client CRUD call is not a goal: the API prepares what a
client needs, and the test exercises the client.

Verify the changed public path with a representative bridge and host-network
run, plus unit tests, race, vet and `plan --verify`. CI runs the full set.

## Unit tests with fake containers

A real-cluster test is the primary verification. Use fake-container unit tests
only for branches a real cluster cannot produce on demand: the second of two
commands failing, a lost reply, an ID replaced under the same name, a
concurrent caller.

- Model a small piece of Ceph state (store what `fs set` changes, answer
  `fs get` from it) and refuse what Ceph refuses.
- Inject faults by condition ("the next run of this command fails"), not by
  position in a script.
- Assert the final state and the kind of error, not exact command strings or
  their order.
- Parse tests use output captured from a real cluster.

## Test doubles

The [test-double inventory](test-double-inventory.md) defines the classes; the
boundary rules are in [Test-only code](#test-only-code). Write tests so that
the reader sees what is substituted and what is proved.

1. Prefer the real implementation, or a real cluster in `internal/integration`.
2. Otherwise prefer a small fake whose behaviour and state are visible in the
   test or one short declaration next to it.
3. Use a mock (configured expected calls and canned replies) only when the
   substituted dependency, its configured behaviour and the purpose of the
   check are short and explicit at the reading site, and easier to review than
   a real implementation or a small fake.

Do not grow a parallel implementation of Ceph or Docker semantics; change the
boundary instead. Asserting an interaction is right when the interaction is
the contract (a refused operation issued no native command, an uncertain write
was not replayed). Avoid long expectation scripts that rebuild a normal
scenario, call-order or call-count assertions on implementation details, and
expectations hidden in distant helpers.

A fake or mock passing is unit evidence only. Do not word a result, pull
request or document as if it showed native Ceph, Docker or client behaviour;
only a real-cluster run shows that.

Name a double for its role (fake, recorder, counter), not like the real thing.
A double shared across packages lives in a test-only package under
`internal/`; a single-package double is in a `_test.go` file; none is exported
from a public package. Add it to the inventory in the same change when it is
in a test-only package or when a runtime file gets a new injection seam
documented as replaced in tests; `testdoublecheck` fails otherwise.

## Checking that a test rejects a wrong result

A rerun that passes shows that a symptom did not recur. It does not show that
the test fails when the contract it names is broken. For a test that guards an
event order, an ownership rule or an evidence rule, check that by hand with one
deliberate fault. This is a review step on a local checkout, not a CI job, and
its result is a statement about that one test.

### When to use it

Use it when there is a specific reason to doubt one test:

- the same operation fails again after a fix whose test was green;
- a regression is reported while the test that names the contract passes;
- a fake, a retry or the final cleanup may produce the result that the test
  reads: a fake that commits every command before it fails the reply, a poll
  that repeats until it succeeds, a teardown that removes whatever the
  operation left behind.

In these cases, check the test before relying on another narrow fix or on a
clean rerun. First write the contract in one sentence and the suspected blind
spot in another, for example "a successful `Remove` leaves no container of
that daemon" and "the test reads only the manager map, and teardown removes
every container with the owner label". While the blind spot cannot be stated,
there is nothing to inject: keep diagnosing from the failure message.

The scope is that one suspected gap, at the investigator's discretion.
Mutation runs over the repository, a kept list of faults, a registration per
test, a CI job or gate and a periodic audit of every test are not part of it.

### Procedure

1. Name the invariant and the assertion that must fail when it breaks. Run the
   selected test unmodified with `-count=1` first; a failing baseline ends the
   check.
2. Break one thing at a time: a fault that an existing fake offers, an event
   barrier, or a temporary change of the production check (drop a guard, use a
   failed read as an empty value, skip a removal). Add a `println` on the
   changed line, so that the run shows whether the test reached it.
3. Force the order instead of waiting for it. Hold a callback behind a channel,
   use a fake's hook at the boundary (`stateHook` of the native target fake
   fences an instance between its validation and its admission), and run code
   that only waits on timers and channels in `testing/synctest`. A sleep, or a
   loop that repeats until a branch was taken, does not select an order. Bound
   every wait and release every barrier when the test fails.
4. Classify the run:

   | Result | Condition |
   | --- | --- |
   | Detected | The marker was printed and the selected test failed at the assertion of step 1. |
   | Surviving | The marker was printed and the selected test passed. Run the packages that call the changed code before calling it a gap: a consumer's test may hold the assertion. |
   | Not reached | The marker was not printed. No selected test drives that path; the fake usually lacks the state that leads there. |
   | Inconclusive | A build failure, a test that was not selected, another assertion, the deadline of the operation or of the whole test, or a guard test that fails on the marker itself (the lock-contract guards list every call of the functions they cover). |

5. For a gap, add the focused test or the fake state, apply the same fault
   again and require the failure of step 1. Then remove the fault:
   `git diff` shows no change outside test files, and the temporary change is
   never committed.
6. In a native run, put the fault behind a condition that the test observed
   on its own (an owned container exists, a daemon generation changed), and
   make sure a bounded outer cleanup exists before the fault: the cluster's
   `testcontainers.CleanupContainer` removes every container that carries its
   owner label. Check the physical effect without the fixture method that
   reported it, by the identity recorded before the operation
   (`docker inspect` of a container ID, `docker events` for the order of
   `create`, `die` and `destroy`). Only Docker's not-found answer is absence;
   a failed inspection observes neither state. Run the baseline once without
   and once with the extra recorder, and compare the order of events, not
   only the verdict.

### What makes a verdict meaningful

A verdict counts only together with its evidence:

- **A passing baseline** of the same selection on the same source, images and
  engine. Without it a failure under the fault may be the test's own.
- **Reach evidence.** The marker line of the run shows that the changed line
  ran. A test that passes without the marker did not exercise the fault; that
  is "not reached", never "surviving".
- **The intended assertion.** The failure message is the one named in step 1.
  A failure elsewhere (a later operation that trips over what the fault left
  behind, a deadline, a counter on a wrapped handle) shows that something
  fails; name the assertion that failed and decide whether it states the
  contract or only happens to depend on it.
- **One fault per run**, so that the failure belongs to it.
- **An independent observation at the operation boundary** for a native
  effect. Ask the engine right after the operation returns and before
  anything else can remove the resource. An observation after teardown, or
  one that goes through the fixture method under test, cannot tell a removal
  by the operation from a removal by the cleanup.

### From the verdict to the fix

The check is part of the ordinary fix, not a separate deliverable.

| Verdict | What follows |
| --- | --- |
| Detected | The test guards the contract. Look for the cause of the failure elsewhere; add nothing. |
| Surviving, not reached | The test has a gap. Add the focused assertion or the fake state (step 5), show with the same fault that it fails at that assertion, and remove the fault. |
| Inconclusive | Change the fault or the fake until a run can end at the assertion, or record that the fault has no verdict. |

A gap is closed in the pull request of the product fix when there is one. It
is also worth closing alone: the check can expose a test gap while the
original intermittent failure stays unexplained. Say so then, and do not
close the diagnosis of that failure with the new assertion.

### What to keep

Keep the regression assertion or the fake state, committed, and the record of
the check in the issue or pull request it belongs to: the source commit, the
selected test and tags, the fault as a diff, the marker line, the expected
assertion, the verdict and the cleanup result. The fault, the marker and the
recorder's output are not kept, and the repository holds no list of faults.
One checked test says nothing about how often other tests miss a defect.

### Example: a removal that leaves its container

The contract is that a successful `ManagerContainer.Remove` leaves no
container of that manager. The suspected blind spot is that a test which
reads the manager map, the owned handles and the identities never asks the
engine, and that the cluster's teardown removes every container with its
owner label.

- Fault: in `retireManager`, stop the manager's container instead of
  terminating it, with a marker that prints the container ID. The daemon
  stops, the map update, the identity deletion and the roster drop proceed,
  and `Remove` returns nil.
- Without an engine check, `TestManagerLifecycle` prints the marker and
  passes. `docker events` shows the removed manager's `die` during the
  operation and its `destroy` only at teardown: surviving.
- The assertion that closes the gap is `harness.RequireContainerAbsent` on a Docker
  inspection by the container ID recorded before `Remove`. Only Docker's
  not-found answer passes; `TestContainerAbsenceRejectsPresentAndFailedInspection`
  pins that without Docker.
- With the same fault the test fails at `still exists after its removal`,
  and without it the test passes. The fault is then removed.

## Measuring mutations of selected code

`make mutation` is an optional, automated measurement of whether the unit
tests of selected Go files fail when a condition in them is negated. It runs
the pinned Gremlins release (`internal/tools/mutationmeasure`, which keeps the
version and the SHA-256 of each platform's release archive; the engine is not
a module dependency) with the conditional-negation operator only. It is
opt-in: no check, CI job, score threshold, kept baseline or periodic audit
uses it. It does not replace the
[manual check](#checking-that-a-test-rejects-a-wrong-result), and it needs
neither Docker nor Ceph.

```sh
make mutation MUTATION_TARGET=internal/naming MUTATION_FILES=internal/naming/uuid.go
make mutation MUTATION_TARGET=ceph/expect MUTATION_FILES=ceph/expect/osd.go MUTATION_TIMEOUT=15m
```

Both variables are required; there is no module-wide default. The target is
one package directory: Gremlins runs the tests of `TARGET/...` for coverage
and each mutated file's own package tests for its mutants, so pick a target
whose subtree is small. Every non-test Go file of the subtree that is not in
`MUTATION_FILES` is excluded from mutation, and the report names the tested
packages and the files. The JSON report goes to `MUTATION_OUTPUT` (default
`artifacts/mutation/report.json`, which Git ignores) and a short summary to
standard error. `go run ./internal/tools/mutationmeasure -h` lists the
other bounds; the package documentation describes each step.

### Cost and bounds

The run copies the tracked and untracked, not ignored, files of the checkout
to a temporary directory, so uncommitted edits are measured, and never writes
to the checkout; the report records the revision and the dirty paths and
checks that the checkout did not change. A symbolic link is copied only when
it resolves to a copied file or directory. An absolute link, a link out of
the checkout or one to an ignored or missing file (a shared fixture outside
the tree, for example) makes the run incomplete before any command runs,
because a test that writes through it would change files outside the copy. In the copy it runs an uncached
`go test -count=1 ./TARGET/...` as the baseline, a Gremlins dry run that lists
the candidate sites, and the Gremlins run with one worker and one test CPU.
Each mutant's timeout is the coverage run's duration times 10, and at least
5 seconds. `MUTATION_TIMEOUT` (default 10m) bounds the whole measurement,
including the engine download: at that limit, or on Ctrl-C, the running
command and every process it started are killed. The temporary directory,
with the mutants, the engine and its logs, is removed in every case. A small
file with its package's unit tests takes seconds to a minute with a warm Go
build cache; the cost grows with the number of sites times the package's test
time.

### Reading the result

Only a `complete` verdict exits 0. It needs a passing baseline, engine runs
that exit zero with a report that parses, has consistent counts and names
only the selected files and the enabled operator, and the same sites in the
dry run and the run. Gremlins v0.7.0 can exit zero from a canceled run
without a report, so its exit status alone never completes a run.
`unmeasured` means no candidate site, or none that a test covers: it is not
a pass. `incomplete` (a failing baseline, a missing, partial or inconsistent
report, an engine error, the deadline, an interruption, a changed checkout)
says nothing about the tests.

The sites keep the engine's statuses apart:

| Status | Meaning |
| --- | --- |
| KILLED | The mutant's package tests exited with status 1. This is the engine's classification, not a verified detection: any failure counts, including a build failure or an unrelated assertion. |
| LIVED | The package tests passed with the condition negated. A review candidate, not a defect. |
| TIMED OUT | The tests ran past the mutant's timeout. Neither a detection nor a survivor. |
| NOT VIABLE | The mutant did not build. |
| NOT COVERED | No test of the target subtree reached the site, so no mutant ran. |
| SKIPPED | A `//nomutant` directive turned the site off. |

A percentage computed from these counts applies only to the generated
conditional-negation mutants of the selected files. It is not a measure of
test quality and is never a gate.

For a LIVED site, apply the same negation by hand and follow the
[procedure](#procedure) of the manual check: the marker shows whether the
selected test reached it, and the tests of the packages that call the code
may hold the assertion that the target's own tests lack, in which case the
site is consumer-observed rather than a gap. A survivor can also be an
equivalent mutant, or a known gap that its issue already records; say which
when the site is reviewed. To claim that a KILLED site is detected, replay
the mutant by hand and name the assertion that failed.

Generic condition negation cannot produce many of the faults that the
repository's tests exist for: a wrong native command or argument that a
permissive test double accepts, a wrong order of events, ownership or
cleanup, or behavior that only a native run shows. Those still need the
targeted faults of the manual check and independent native evidence, and a
clean mutation report says nothing about them.

### Calibrating the pinned release

When the pinned release changes, show that it still tells the tests apart
before relying on it, and record the result in that pull request:

1. Measure a small helper and a public evaluator at the same revision, for
   example `internal/naming/uuid.go` and `ceph/expect/osd.go`, and keep the
   per-site records with the revision.
2. Remove the result assertions of the helper's test in the checkout and
   measure again: the sites that were KILLED must now be LIVED.
3. Restore the test and measure again: the per-site statuses must match the
   first run.
4. Replay one KILLED mutant by hand on the restored source and confirm that
   the intended named test assertion fails; then remove the change.

## Package layout and the export inventory

Each public package holds its own implementation. `rbd`, `cephfs` and `rgw`
reach non-public cluster parts (mutex, owned service containers, Run-time
provisioning) through `internal/servicehook` and keep per-cluster state in an
extension registry on the cluster. Shared helpers live in
`internal/clusterutil`, shared CLI fakes and lock assertions in
`internal/clustertest`, and cross-cluster resource tracking in
`internal/multicluster`. No Go file of the module, test files included,
imports a client library (go-ceph, an S3 or Swift SDK) or cgo. A client
belongs to a separate Go module, such as `internal/integration/goceph/probe`
or `internal/integration/awssdk/probe`, or to a consumer repository; see
[Client dependencies](../concepts/api-purpose.md#client-dependencies).

`internal/apiinventory` checks that every exported function, type, method,
constant and variable of a public package has a godoc comment, and that each
package keeps its usage page, `<pkg>/README.md`.
See [Writing documentation](documentation.md)
for what belongs in the usage page and the Go doc for each export.

The same tests check the per-package catalogues in
`internal/apiinventory/catalogues/<package>/` (`declarations.json`, `members.json`,
`review.json`). Packages are discovered from the source tree; there is no
shared index, count or hash file. Never edit these files by hand. After a
public API change, run two separate steps and review each diff:

```sh
go run ./internal/tools/apinaming regenerate <package>   # declarations.json and members.json only
go run ./internal/tools/apinaming approve <package>      # review.json only
```

Regenerating never approves: a changed catalogue without a new receipt fails
`TestNamingReviewBindsCurrentSurface`. `approve` refuses a stale catalogue or
a pending rename proposal. `go run ./internal/tools/apinaming check` verifies
layout, catalogues and receipts as the tests do, and `aggregate` prints totals
without committing them. CI runs only the tests.

#### Merging the base branch into a branch that conflicts in these files

Two pull requests that change the same package's API conflict in its JSON
files even when the changes are independent. Resolve the Go sources first,
then run:

```sh
go run ./internal/tools/apinaming resolve            # packages that both parents changed
go run ./internal/tools/apinaming resolve <package>
```

`resolve` reads the merge base and both parents from Git (`HEAD` and
`MERGE_HEAD` by default; `-base`, `-ours`, `-theirs` override), so conflict
markers in the working tree do not matter. It rewrites a package's three files
only when both parents' receipts approve their own catalogues, the three-way
row merge has no row or receipt field that both parents changed differently,
the catalogue derived from the merged source equals the merged rows, and no
rename proposal is pending. It does not check that the two changes work
together; the merged source must still compile and pass the tests. Otherwise
it writes nothing and names the rows, and `regenerate` followed by a separate
`approve` is required. Commit the result with the merge.

## Structural metric triage

The Structural review evidence workflow publishes a combined type/lint report and updates one PR comment;
see [Structural review](structural-review.md) for scope, exclusions and delivery.
For a local report-only comparison, use `internal/tools/lintcalibration` with the
Code workflow's pinned golangci-lint executable. Build the command once, collect
both snapshots with the same binary and package patterns, and keep the output
outside the source tree:

```sh
go build -o /tmp/lintcalibration ./internal/tools/lintcalibration
/tmp/lintcalibration report -dir BASE_CHECKOUT ./ceph > base.json
/tmp/lintcalibration report -dir HEAD_CHECKOUT ./ceph > head.json
/tmp/lintcalibration pair -base base.json -head head.json \
  -base-ref BASE_SHA -head-ref HEAD_SHA \
  -base-dir BASE_CHECKOUT -head-dir HEAD_CHECKOUT > delta.json
/tmp/lintcalibration pair -base base.json -head head.json \
  -base-ref BASE_SHA -head-ref HEAD_SHA \
  -base-dir BASE_CHECKOUT -head-dir HEAD_CHECKOUT \
  -format markdown -limit 20 > summary.md
```

Start with `summary.md` and follow its locations; retain `delta.json`, `base.json`
and `head.json` with it as review evidence. The summary records provenance,
state counts and omitted row counts. Its inspection order puts newly reported
and changed messages first; it does not compare severity across metrics or
call a missing diagnostic an improvement. Dupl blocks stay unmatched, and
column zero means unspecified. The command's package documentation describes
identity, build constraints, exclusions and optional real-binary tests.

Do not commit these reports, regenerate a shared baseline, or run native suites
for structural measurement. Reports inform inspection; no quality threshold gates CI.
