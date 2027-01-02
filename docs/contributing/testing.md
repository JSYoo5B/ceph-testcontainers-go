# Testing

This page explains how the test suite is organised, how to run it locally and
how to add tests that CI picks up. What the workflows do with these tests is
described in [Continuous integration](ci.md).

## How the suite is organised

The file name says what a test needs. There are no build tags to remember:

| File | Needs | Runs |
| --- | --- | --- |
| `*_integration_test.go` | Docker and Ceph images | In CI by itself, and with `go test` |
| `*_manual_test.go` | Also a prepared host (kernel modules, block devices, spare memory) or a long run | Only when named, with `-run` or `/ci` |
| any other `*_test.go` | Only the Go toolchain | Always, in Code checks |

The directory says what a test is about: `internal/integration/rbd`, `cephfs`
and `rgw` for one service, everything else for the cluster. CI chooses tests
by these names only (see [CI](ci.md#what-a-pull-request-runs)).

Tests in the first two kinds of files start with `testgate.Docker(t)` or
`testgate.Manual(t)`. `Docker` skips the test under `go test -short`, and
`Manual` also when `-run` is not given. `internal/testgate` has a test that
compares the first statement of every test with its file name.

- `go test -short ./...` never starts a container. `make test` runs it.
- `go test ./internal/integration/rgw` runs every automatic RGW test.
- [Go examples](documentation.md#go-example-tests) that start a cluster have no
  `// Output:` comment, so they are compiled and not run.
- `.github/scripts` and `scripts/desktop` have Python tests. Tooling for CI and
  releases lives in the former. Top-level `scripts/` holds only host tools that
  a guide documents for users of the library.
- The go-ceph consumer check in `internal/integration/goceph` builds its own
  images and has [its own targets](#go-ceph-consumer-check).

A skipped test says why. A reason that starts with `not applicable: ` means
that the chosen Ceph release, image or network mode has nothing to test. Any
other reason names something the host lacks, and CI counts it as a failure.
CI takes the reason from the last message that the test logged. Containers can
print during cleanup, but a `t.Log` there would replace the reason.
CI rejects a reason that contains a further source position, such as
`x_test.go:3: `, because it cannot tell where the reason starts.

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
- [pipx](https://pipx.pypa.io/) 1.4.2 or later for `make container-scripts`.
- [golangci-lint](https://golangci-lint.run/) v2, at the version that the
  `golangci-lint` action pins (`.github/actions/golangci-lint/action.yml`, also
  named in the Makefile's `lint` comment).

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
wrapping `ceph.ErrHostNetworkUnavailable` and the test fails. On a Linux engine
of the same machine the test process must also reach every advertised MON, MGR
and OSD address and the RGW endpoint. With Docker Desktop or a remote engine
that result is only logged. When the test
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
| device-mapper `crypt` | built in | `TestEncryptedBlockDeviceOSD` is eligible by configuration; it has not been run there |
| device-mapper `delay` and `flakey` | not built | the delay window of `TestBlockDeviceFault` is recorded as not eligible; it runs on GitHub-hosted runners |
| FUSE | built in | `TestCephFSFuseMount` runs |
| NBD | built in | `TestDesktopRBDOverNBD` maps an RBD image through `rbd-nbd` |
| kernel RBD and kernel CephFS clients | not built | `rbd/krbd` and `cephfs/kernelmount` work after you load your own modules; `TestKRBD*`, `TestCephFSKernelMount*` and `TestKernelClient*` run then. `TestCephFSMixedClientMDSTakeover` needs [both kernel CephFS and FUSE](#cephfs-mount-prerequisites) |

No test or fixture operation loads a kernel module or changes a Desktop
setting. To load modules that you build and supply, use the explicit
[module setup](../guides/desktop-modules.md); on the investigated Desktop
target only a VM restart removes them. This repository does not build or
distribute kernel modules: preparing `.ko` files that match your Desktop VM,
and reassessing them after every Desktop update, is up to you.

## Local checks without Docker

Run `make pre-push` from the repository root with the
[prerequisites](#prerequisites) above. It starts no containers and stops at
the first failed stage. To diagnose a failure, rerun its stage:

```sh
make test           # unit tests, then the bug compatibility builds of the packages they change
make race           # unit tests under the race detector
make vet
make compile-check  # test-only-code and test-double checks, the bug compatibility builds, the AWS SDK probe and the walkthroughs without cgo
make lint           # golangci-lint: with tests, for product code alone, and the format
make python         # links between the documents, tests of the CI and desktop scripts
make container-scripts # Python and shell programs that run in containers
make actionlint     # syntax of the workflows
```

`make check` runs the first four. Run `make vulncheck` separately for the
[vulnerability scan](ci.md#vulnerability-check).
[Code checks](ci.md#code-checks) describes the hosted jobs.

Some changes need additional checks outside `make pre-push`:

- A change of a walkthrough or probe that uses go-ceph: `make goceph-vet`, which
  compiles them in a container with the Ceph libraries.
- A public API change: regenerate and approve its catalogue and run
  `go run ./internal/tools/apinaming check` (see
  [Package layout and the export inventory](#package-layout-and-the-export-inventory)).

- An image requirement change: compare the library's operation registry with
  the images repository's documented contracts, as
  [Image requirement checks](../internals/image-requirements.md) describes:

  ```sh
  python3 .github/scripts/check_image_requirements.py --images-root ../ceph-testcontainers-images
  ```
- A change to what a fixture does to a cluster or observes: an integration
  run of the affected tests (see
  [Running integration tests](#running-integration-tests)).

The only build tags that choose library code are the `ceph_bug_` tags of
[bug compatibility](../guides/bug-compatibility.md). They are independent and
compose, and they never choose tests. The lint configurations cover the build
without them.

## Python and shell programs in containers

The library and its tests run Python and shell programs inside Ceph
containers. The oldest Python there is 3.6, in the images of Reef 18.2.0 to
18.2.2. Your own `python3` is newer and accepts code that fails in them.

Write a program as a file and read it with `go:embed`:

- A program of a library package lies beside the Go file that embeds it. Those
  of `ceph` are in `ceph/internal/scripts`.
- A program of an integration test lies in `scripts/` below its test package or
  below `harness`. A unit test refuses a Python string of 60 lines or more in
  `internal/integration`.
- Pass values as arguments. A test that replaces text in a program tests
  nothing once that text changes.

`make container-scripts` checks every `.py` file outside `.github`, `scripts`
and `internal/integration/goceph`, whose programs run on the host. Each file
must parse with the grammar of Python 3.6 and use no newer library feature, so
`capture_output=` and `:=` are refused. It also runs `shellcheck` on
`ceph/internal/scripts/*.sh`. Give the reason after a directive that disables a
finding: `# shellcheck disable=SC2086 # split at the dots`.

A program that never runs on Python 3.6 says so in its first line, and is
checked against the version it names:

```python
# Requires Python 3.8: runs in kernelActorImage, not in a Ceph image.
```

The check reads files only. Shorter Python strings in Go code follow the same
limit, but nothing checks them. It also cannot see every newer feature of a
value whose type is unknown, so run a changed program on Reef 18.2.2 as well.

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

`make compile-check` enforces this with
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

```sh
go test -count=1 -v -timeout=30m -run '^TestRGWS3$' ./internal/integration/rgw
go test -count=1 -v -timeout=90m \
  -run '^TestMultiClusterRBDReceiverReadiness$/^bridge$' ./internal/integration/rbd
```

A test that declares network modes runs in each of them.
`CEPH_TEST_NETWORK=bridge` (or `host`, or `default`) selects one (see
[Network modes](ci.md#network-modes)).

### The way CI runs it

`tests.py` finds tests by name or area, pulls the images, runs `go test` with
the settings of CI and says what failed. It needs no package path:

```sh
python3 .github/scripts/tests.py list rgw                         # what would run
python3 .github/scripts/tests.py run TestRGWS3
python3 .github/scripts/tests.py run 'TestMultiClusterRGW*' --release 19.2.8 --network bridge
python3 .github/scripts/tests.py list --changed origin/develop    # what your pull request runs
```

A [test of two releases](#tests-of-two-releases) runs on each of its pairs, or on
the one you name:

```sh
python3 .github/scripts/tests.py run TestRollingUpgradeSquidToUmbrella
python3 .github/scripts/tests.py run TestCephFSStandbyFromAnotherImage --release 19.2.8+20.2.6
```

`make integration TESTS=rgw RELEASE=19.2.8` runs the same way. A selection is
`smoke`, `all`, the first word of a [topic](ci.md#reading-a-failing-run) such as
`rgw` or `osd`, `cluster` or name patterns. The areas `rgw`, `rbd`, `cephfs` and
`cluster` take one to six hours each on one machine, and all of them more than
twelve.

### Tests that need a prepared host

These patterns select the tests behind each host feature. `tests.py list '<pattern>'`
shows what a pattern holds.

| Host feature | Desktop profile | Tests |
| --- | --- | --- |
| The kernel RBD client | `kernel-clients` | `TestKRBD*` |
| The kernel CephFS client | `kernel-clients` | `TestCephFSKernelMount*`, `TestKernelClient*` |
| FUSE | `cephfs-fuse` | `TestCephFSFuseMount` |
| The kernel CephFS client and FUSE | `kernel-clients` with `--kernel-feature fuse` | `TestCephFSMixedClientMDSTakeover` |
| NBD | `rbd-nbd` | `TestDesktopRBDOverNBD` |
| `loop` and device-mapper with `delay` | `block-fault-delay` | `TestBlockIO*`, `TestBlockDeviceFault` |
| `loop` and device-mapper with `crypt` | `encrypted-osd` | `TestEncrypted*` |
| netem | `network-faults` | `TestNetwork*`, `TestRegional*`, `TestDualStackFamilyCut` |

#### CephFS mount prerequisites

`TestCephFSFuseMount` needs `/dev/fuse`,
`CAP_SYS_ADMIN` and `apparmor=unconfined`, which a rootful engine whose kernel
has FUSE allows: a Linux Docker Engine, or Docker Desktop. It reports a missing
requirement and fails without loading modules or skipping.

`TestCephFSMixedClientMDSTakeover` needs the same FUSE permissions and device plus the kernel CephFS client on the same engine.
It skips if the kernel has no registered `ceph` filesystem type.
Once the kernel mount succeeds, a missing FUSE device or refused FUSE admission fails the test.

A CI runner loads the kernel clients, the block-device targets and the
filesystems before a job that holds a manual test, so
`/ci run TestKRBD*` works on a pull request.

#### Block I/O faults

`TestBlockIO*` in `internal/integration` qualifies
`fault/blockio` through its public API. It runs `blockio.HelperImage`, pulled
by tag like any other test image; `CEPH_TEST_BLOCKIO_HELPER_IMAGE` selects
another contract-1 helper instead. For separate role images, set both
`CEPH_TEST_ESSENTIAL_IMAGE` and `CEPH_TEST_CLIENT_IMAGE`, as `tests.py run`
does; otherwise `CEPH_TEST_IMAGE` selects the aggregate image.

The engine host must already have loop
devices and device-mapper with the `linear` and `error` targets. A missing
`delay` target is recorded as not eligible, and fails the test when
`CEPH_TEST_BLOCKIO_REQUIRE_DELAY=1`.

`/ci run 'TestBlockIO*'` runs them on a pull request. The CI runner loads
`loop` and `dm_delay` and sets `CEPH_TEST_BLOCKIO_REQUIRE_DELAY=1`. See
[OSD block I/O faults](../guides/fault-blockio.md) for the fixture.

#### Encrypted OSD store

`TestEncryptedBlockDeviceOSD` in `internal/integration` runs one BlueStore OSD on a linear device-mapper node over a LUKS2 dm-crypt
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
Run both with `tests.py run 'TestEncryptedBlock*'`.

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
A foreign-session bystander must survive, a fresh fixture must start and no labeled resource may remain.

This probe covers one Ryuk-enabled engine.
Workflow cancellation, runner loss, daemon or VM restart and [kernel state](../guides/ceph-kernelclient.md#three-kinds-of-cleanup) require separate evidence.

### Running tests in parallel

Tests whose first statement is `harness.ParallelWhenEnabled(t)` run concurrently when
`CEPH_TEST_PARALLEL` is an integer of 2 or more; at most that many run at once,
each holding its slot until its cluster is terminated. Unset or `1` keeps every
test sequential. Any other value fails the test. CI uses `2`.

## Choosing images

`tests.py` sets the published image of every role by its release tag:
`ghcr.io/jsyoo5b/ceph-testcontainers-<role>:official-<release>`, or
`quay.io/ceph/ceph:v<release>` for each role with `--source upstream`. It
pulls the tags first, then prints and checks the version that each role image reports.
For both sources, the same pull step prepares the netem helper, the Ryuk image named by the project's testcontainers-go module and the [external images](#images-other-than-the-ceph-roles) of the chosen tests.
If the script cannot resolve Ryuk or pull a required image, it stops before `go test`.
Testcontainers starts Ryuk when a test first needs it.

A plain `go test` reads these variables:

| Variable | Image |
| --- | --- |
| `CEPH_TEST_<ROLE>_IMAGE` | One role: `ESSENTIAL`, `CLIENT`, `CEPHFS`, `RBD_AUX`, `RGW` or `MGR_MODULES` |
| `CEPH_TEST_IMAGE` | One aggregate image for every role |

Without them the tests use the internal test aggregate,
`ghcr.io/jsyoo5b/ceph-testcontainers-all:official-20.2.6`. That is a release
tag: an engine that already has it keeps its local image, so run
`docker pull` on it to pick up a republished build. Every variable
takes whatever reference you give it (a tag, a local image, a digest
reference when you want one exact build) and passes it on unchanged; which
build runs is your choice, and the repository keeps none. For split images,
set essential and the roles the test needs. A selected role that is missing
never falls back to essential:

```sh
CEPH_TEST_ESSENTIAL_IMAGE=registry.example.com/ceph:essential \
CEPH_TEST_CLIENT_IMAGE=registry.example.com/ceph:client \
  go test -count=1 -v -run '^TestRBDLifecycle$' ./internal/integration/rbd
```

Patches other than the [supported releases](../guides/releases-and-images.md#supported-releases)
are covered only as far as that page says. For upstream and pruned images,
`tests.py` selects the [bug compatibility build](../guides/bug-compatibility.md#registered-tags)
automatically. With plain `go test`, pass the corresponding tags.

- Use `-tags=ceph_bug_63373` for RGW multisite on 17.2.0–17.2.8, 18.2.0–18.2.2 and 18.2.4–18.2.8.
  On 17.2.2 use `-tags=ceph_bug_55304,ceph_bug_63373` to cover the MGR defect too.
- Use `-tags=ceph_bug_74579,ceph_bug_79803` for RGW multisite on 19.2.6.
- Use [`-tags=ceph_bug_72380`](../guides/bug-compatibility.md#ceph_bug_72380) for the Prometheus tests on 20.2.0.
  On arm64, combine it with the independent RBD mirror tag as `-tags=ceph_bug_72380,ceph_bug_76967`.
- Use `-tags=ceph_bug_76967` for RBD mirroring on 20.2.0 to 20.2.2 on arm64.
- Use `-tags=ceph_bug_68853` for CephFS mirroring on 17.2.8, 18.2.4–18.2.8 and 19.2.0–19.2.2.

Whether an image satisfies the role contract is checked by
ceph-testcontainers-images, not by this suite.

### Images other than the Ceph roles

A test that starts an image besides the Ceph role images, such as a broker, an
identity provider, a fault helper or a plain `busybox`, takes it from
`internal/integration/harness/external_images.go`. To add one, declare a
constant there and an entry in `externalImages` with the names of the tests
that start it. `tests.py` reads the entries and pulls the image before
`go test` when one of these tests is chosen. A new test that uses a declared
image needs its name in the entry too. The same file declares the official
Ceph image, which some tests start beside the role images.

A unit test fails when a Go file below `internal/integration` or `capture`
names another tagged image. Ceph images and names that no registry serves,
such as `ceph-offline-missing.invalid`, are exempt.

These variables replace a declared image, in a plain `go test` and in
`tests.py`:

| Variable | Image |
| --- | --- |
| `CEPH_TEST_VAULT_IMAGE` | Vault server |
| `CEPH_TEST_CAPTURE_IMAGE` | Packet-capture helper |
| `CEPH_TEST_BLOCKIO_HELPER_IMAGE` | Block I/O helper |
| `CEPH_TEST_CLOCK_HELPER_IMAGE` | Clock helper |

`tests.py` pulls the replacement instead of the declared image. Outside CI it
uses a replacement that the engine already has, so a local build works.

### What features may rely on in images

Features may rely only on what the official `quay.io/ceph/ceph` image ships,
split into the roles that ceph-testcontainers-images defines (its
[role contract](https://github.com/JSYoo5B/ceph-testcontainers-images/blob/main/docs/IMAGE_REQUIREMENTS.md#roles)
is the authority): `essential` (MON, MGR, OSD, `ceph` CLI),
`client` (`rados`, `rbd`, Python bindings), `cephfs` (MDS, `cephfs-mirror`),
`rbd-aux` (`rbd-mirror`, caches) and `rgw` (`radosgw`, `radosgw-admin`). The
control container runs the `ceph` CLI from the essential image; `rados` and
`rbd` run in the client toolkit and `radosgw-admin` in the rgw role.

- The image has no `tc`, `ip`, `iptables` or `nft`.
  Inject network faults with Ceph messenger options or Docker network
  operations (see [Fault injection](../guides/fault-injection.md)).
- Every role image (`essential`, `client`, `cephfs`, `rbd-aux`, `rgw` and
  `mgr-modules`) has `timeout`, because its base includes coreutils. The role
  contract does not promise it. Tests may use it; code outside the tests uses
  the supervised commands.
- Server images need no compilers, headers, go-ceph, kernel mount tools or
  Vault. Those go in client or service containers that the test starts.
- The module supplies FSID, keys, configuration, daemon IDs and entrypoints at
  run time. Do not depend on a distribution, package names or image labels.

## go-ceph consumer check

`TestGoCephLinux` runs a real go-ceph program with RADOS, RBD and CephFS against
two clusters, on bridge networks and on the host network. It needs a Docker
engine on Linux with host networking and Internet access, and no Ceph library on
the host. From a clean checkout:

```sh
make goceph-images goceph-linux
```

`make goceph-images` builds two images from
`internal/integration/goceph/Dockerfile`: a client with
`/usr/local/bin/go-ceph-probe` and the native libraries, and a runner that adds
the test binary of `internal/integration`. `make goceph-linux` runs the check with
them and never builds or pulls them. Both use the default release. For another
one, add for example `RELEASE=19.2.8`, which also selects the role images of the
clusters. Set `CEPH_TEST_GOCEPH_CLIENT_IMAGE` and `CEPH_TEST_GOCEPH_RUNNER_IMAGE`
to use images of your own, and the [image variables](#choosing-images) to
choose those of the clusters. A role that you do not name keeps the image of the
release; `CEPH_TEST_IMAGE` alone replaces all of them.

No CI job runs this check; the job go-ceph programs only compiles the probe
(`make goceph-vet`). Run it after every go-ceph update, after a change of the probe
or the harness, and [before a release](releasing.md#candidate-checklist). Build
the images again each time, because they hold the code of the checkout.

The default selection requires completed `TestGoCephLinux/bridge` and
`TestGoCephLinux/host` runs and a passing parent test. A custom `--test-run`
selection must complete at least one supported mode and every mode it starts.
Its result covers only the modes in `execution.completed_modes`, recorded
alongside the selection. A missing test is `no_execution`;
skipped modes, an empty mode selection and unfinished runs are `incomplete`;
a failing scenario is `native_failure`. These outcomes cannot report PASS,
even when Docker exits zero and container cleanup succeeds.

The harness compares the probe's linked go-ceph version with the probe
module's `go.mod`, so it refuses a client image from before a go-ceph update.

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
in one area does not edit or rebuild the others.
Before adding a scenario, check [what a fixture test verifies](#what-a-fixture-test-verifies).

Name the file `<topic>_<subject>_integration_test.go`. CI makes one job of each
topic and names it after the topic:

| File | Job |
| --- | --- |
| `internal/integration/rgw/sync_watch_integration_test.go` | `rgw sync` |
| `internal/integration/rgw/sync-owned_policy_integration_test.go` | `rgw sync owned` |
| `internal/integration/osd_storage_volume_integration_test.go` | `osd storage` |

In `rgw`, `rbd` and `cephfs` the topic is one word after the directory;
elsewhere it is the first two words of the file name. A hyphen joins words that
count as one, and the job name shows it as a space. Use a topic that exists
unless none fits; `tests.py list all` shows them. Start each test with its gate:

```go
package integration_test

func TestMyFeature(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) { testMyFeature(t, mode.Host) })
	}
}
```

That is all CI needs. Its helpers go to `<topic>_<subject>_helpers_test.go`
beside it: a pull request that changes either file runs these tests. Docker-free
tests of the helpers go to `<topic>_<subject>_fixture_test.go`. Test
names are unique in the repository, because CI finds a test by its name.

Code that tests of more than one of these packages call lives in
`internal/integration/harness`. Go lets a test of another package see only
non-test files, so the harness is a non-test package that only test files may
import (`internal/tools/testsupportcheck` enforces that), and what other
packages use is exported. Keep a helper in its test package while only that
package uses it, and move it into the harness when a second package needs it.
Start a harness file name with the area that uses it, such as `rgw_`, when only
that area does: a change then runs only that area.

A test must pass on every [supported release](ci.md#supported-releases), and
Periodic runs it on every published patch. When an older patch lacks what the
test is about, call `harness.NeedsCeph` with the first patch that has it. When
the release refuses an operation, assert the refusal instead (see
[Release differences](#release-differences)).

### Tests of two releases

A test that runs an older and a newer release together, such as an upgrade or a
daemon from another image, names its release lines right after its gate:

```go
func TestMyMixedFeature(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	testMyMixedFeature(t, older, newer)
}
```

[CI runs it](ci.md#tests-of-two-releases) once for each of these pairs, with the
supported patch of each line. Write the call on one line in the body of the `Test`
function, with literal pairs, because `tests.py` reads it from the source.

- Name the pairs of neighbours that the test is about. Add `"19+21"`, the widest
  pair, only when the distance matters to it, because each pair costs a run.
- Write a whole patch, as in `"20.2.3+20"`, only when the test is about what that
  patch has or lacks. Say why in a comment beside it and add it to `FixedPatches` in
  `test_release_defaults.py`. It does not move with the supported releases.
- `older` and `newer` hold the release, its name such as `squid`, and its role
  images. Start a cluster with `harness.NewPairCluster`, and change single images
  of the set for a role of the other release. `harness.NewServiceCluster` and
  the other helpers that read the image variables use the older release.
- Do not call `t.Skip`. In the job of a pair only the skip of a network mode passes.

With plain `go test` the first pair runs on the published role images.

### Manual tests

A test that needs a prepared host, or that is too long for every day, goes to
`<topic>_<subject>_manual_test.go` and starts with `testgate.Manual(t)`. It runs only
when someone names it, so say in its comment what the host needs and check for
it before starting a cluster. Prefer an automatic test: nobody notices when a
manual one stops working.

### Suites that share one cluster

Every test starts and terminates its own cluster.
A `testify/suite` may serve several cases from one cluster when they need the
same topology, create and name their own resources, change no daemon and
restore what they override. `TestRADOSPoolCases`
(`cluster_client_rados_pool_suite_integration_test.go`) is the example: one single-OSD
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
- Methods may live in other files of the package.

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
- Undo a change with `harness.RestoreOnCleanup(t, "noout", handle)`, and a fixture
  with `harness.TerminateOnCleanup`, before checking the error of the call that
  returned it. Both have their own time limit, skip a nil handle and fail the test
  when the undo fails.
- Prove the effect with a real client: bytes read back, a denied request, an
  arrived replica. A CLI exit code alone is not evidence.
  `harness.ExecCommand(t, ctx, client, args...)` fails the test on a non-zero exit. See
  [Native commands](../guides/native-commands.md).
- Add a `TestHostNetwork...` variant when the feature touches addresses, ports
  or client connectivity.
- Never call `t.Skip` to leave out a failing test. CI accepts only a skip whose
  reason starts with `not applicable: ` (see
  [How the suite is organised](#how-the-suite-is-organised)). When a release lacks a
  capability, assert the classified refusal from the shared table (see
  [Release differences](#release-differences)):

  ```go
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

### What a fixture test verifies

Keep tests of fixture behavior and regressions in the package for their area, even when they run on several releases.
For example, check that a secondary zone starts and forwards a bucket create, or that a fixture refuses an unsupported operation before changing state.

Reproducing an upstream defect or characterizing native Ceph behavior is out of scope.
If a passing test only tells you how Ceph behaved or whether a defect is present, it provides no coverage of the fixture API it called.
Add a test here that checks the API's own contract.

### Held session of Tentacle 20.2.5

`TestTentacleHeldSessionRecovery` is a manual test of one patch. Run it with
`python3 .github/scripts/tests.py run TestTentacleHeldSessionRecovery --release 20.2.5`
or `/ci run TestTentacleHeldSessionRecovery on 20.2.5`. On any other release it
skips before it starts a cluster.

It stops all MONs for 15 s, uses 48 s MON and service tickets
and keeps one librados handle idle for 98 s before and after the outage.
The longer lifetime leaves time to reconnect. The held client limits
`mon_client_hunt_interval_max_multiple` to 3.375 so that a pending hunt
timer delays the next check by at most 10.125 s at the 3 s base interval.

Prefix the local command with `CEPH_TEST_TENTACLE_RECOVERY=short-tickets` to
diagnose the timing. That keeps the 15 s outage, and uses
12 s tickets, 26 s idle intervals and native hunt defaults. A refusal on
reconnect or a delayed refresh can strand the held session even when
fresh commands work. Both modes fail on a lost or replaced session.

### Timing measurements

`TestCephFSPinTimingQualification`, `TestRGWIncrementalPollTimingQualification`,
`TestRBDJournalPollingTiming` and `TestCephFSCloneTimingQualification` measure the
waits behind the [timing profiles](../guides/daemon-timing.md) and the clone delay.
They keep the image, topology, data, concurrency and polling fixed, compare the
baseline with the profile, and report times, effective daemon settings, results and
cleanup. `TestRGWStartupPollTimingProfile`,
`TestRGWTopologyStartupTimingEffectiveValues` and `TestRBDJournalTimingProfile`
check the public profiles. On a patch that a profile refuses, they skip as not
applicable. `tests.py list 'Test*Timing*'` shows all of them.

Run them on Linux by name. They only count when the log shows that the test ran on
the patch in question. A faster success poll, a weaker assertion or a shorter fault
window is not a shorter wait of the daemon.

### Messenger coverage manifest

`messenger_coverage.json`
maps the environment requirements of a Messenger client to the tests that
prove them; the
[Messenger evidence page](messenger-evidence.md#coverage-manifest)
describes its rows and statuses.

`TestMessengerCoverageManifest` checks the manifest without Docker: every
named test and symbol exists, covered and partial rows have cases, every test
the daemon-to-daemon table cites is mapped, and a cited `TestName/subtest`
runs through `t.Run` in the test, a helper or another subtest. The source
analysis in `internal/tools/testreach` follows subtest names that are string
literals, literal table fields in the same function, or `harness.NetworkModes`
modes; cite the top-level test otherwise. A receipt marker must be in code the
cited test reaches. Regenerate the reference from a Ceph checkout at the pinned
commit:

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
honors existing central configuration. These tests require Linux.
Compilation, live settings, observed calibration and full CI are different
validation layers.

### Release differences

Where the expected outcome differs between releases, the test selects it from
`ReleaseCapabilities` in
`internal/integration/harness/release_capabilities_integration_helpers.go`,
never from a release prefix of its own. Unsupported cases assert the error with
`RequireCapabilityRefused` and return.

`Role` of a row names the part of the cluster that decides it, and
`CapabilitySupported` reads the release that this part runs now:

| `Role` | Choose it when the behavior is in | Release read from |
| --- | --- | --- |
| `roleActiveManager` | A MGR module, such as `fs subvolume` and `fs snap-schedule` commands | The active MGR |
| `roleGateway` | `radosgw` | The running gateways, which must agree |
| `roleClient` | A command of the client toolkit, such as an `rbd` option | The `rbd` of the client container |
| none | Any other daemon, several roles, or a part that nobody has determined | The essential image, and every daemon must run it |

Give a new row a role when the source or a run shows which part decides. Without
one the row cannot be used in a [test of two releases](#tests-of-two-releases):
a mixed-release cluster fails it. An unparsable version or a new major release
without a row also fails the test; an unlisted patch uses its major release's row.
`TestReleaseCapabilityTable` and `TestCapabilityIsJudgedByItsRole` check these rules
without a cluster.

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
- To check that a run leaked nothing on an engine without other work, run it
  with `CI=1 python3 .github/scripts/tests.py run ...`. It waits a minute for
  Ryuk, then fails on containers, networks and volumes that were not there
  before. It deletes nothing.
- Reproduce a CI failure with the command in the job summary; see
  [Reading a failing run](ci.md#reading-a-failing-run).

## What "done" means for a feature

A server-side fixture feature is done only when:

1. a public typed API, or a documented runnable combination of public APIs,
   achieves it;
2. tests check native server state and identity, not only command success;
3. tests check the real client effect (success, denial, failure and recovery,
   or replicated data) through a client;
4. tests check that the original state is restored or that owned resources and
   disposable clusters are cleaned up.

Unit tests, compilation, or the ability to run the commands through `Exec`
do not close an item. An implementation that cannot survive a partial failure
or lost reply, or that adopts or deletes resources it did not create, is not
done. Wrapping every client CRUD call is not a goal: the API prepares what a
client needs, and the test exercises the client.

Verify the changed public path with a representative bridge and host-network
run, plus `make pre-push`.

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
2. Otherwise prefer a small fake whose behavior and state are visible in the
   test or one short declaration next to it.
3. Use a mock (configured expected calls and canned replies) only when the
   substituted dependency, its configured behavior and the purpose of the
   check are short and explicit at the reading site, and easier to review than
   a real implementation or a small fake.

Do not grow a parallel implementation of Ceph or Docker semantics; change the
boundary instead. Asserting an interaction is right when the interaction is
the contract (a refused operation issued no native command, an uncertain write
was not replayed). Avoid long expectation scripts that rebuild a normal
scenario, call-order or call-count assertions on implementation details, and
expectations hidden in distant helpers.

A fake or mock passing is unit evidence only. Do not word a result, pull
request or document as if it showed native Ceph, Docker or client behavior;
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
   | Inconclusive | A build failure, a test that was not selected, another assertion, the deadline of the operation or of the whole test, or a guard test that fails on the marker itself (the lock-contract guards pin the functions that each method they cover calls, except builtins and the `fmt`, `errors`, `slices` and `maps` packages). |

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
belongs to a separate Go module, such as `internal/integration/goceph/probe`,
`internal/integration/awssdk/probe` or `walkthrough`, or to a consumer repository; see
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
golangci-lint release that CI pins. Build the command once, collect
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
