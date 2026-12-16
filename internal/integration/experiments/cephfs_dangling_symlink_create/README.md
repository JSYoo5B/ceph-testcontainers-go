# libcephfs creates through a dangling symlink at the new name

Owner: CephFS. Kind: upstream bug reproducer (`native_regression`).
Test: `TestCephFSCreateAtADanglingSymlink`, optional batch
`cephfs_dangling_symlink_create`. The judgement of the reports has
Docker-free tests in the same package (`code/pure`).

## Use case and native contract

A service makes a directory, a symlink, a hard link or a node through
libcephfs at a name it expects to be unused, and treats `EEXIST` as "someone
else has it". POSIX `mkdir`, `symlink`, `link` and `mknod` do not follow a
symlink in the last component of the new name: a name occupied by a symlink
is occupied, whether or not the symlink's target exists, and nothing is made
anywhere else.

The libcephfs client resolves the new name with its path walk
(`Client::path_walk`, `src/client/Client.cc`) and asks it to accept a
missing last component (`require_target = false`), but leaves the walk's
default of following a symlink in the last component (`followsym`) in
place: `Client::mkdirat`, `Client::_symlink` and `Client::_mknod` do so,
and `Client::_link` walks the new name with the defaults and treats
`ENOENT` as "free". When the name is a symlink whose target does not exist,
the walk follows it, ends at the missing target with the target's directory
as the parent, and the operation makes its entry there. The caller gets
success, the symlink is untouched, and an entry appears at a path the
caller never named. With a symlink whose target exists the walk ends at
that target and the operations report `EEXIST`, so only a dangling symlink
shows it. Opening with `O_CREAT|O_EXCL` disables the following
(`Client::create_and_open`) and is not part of the case.

Squid 19.2.3 and 19.2.5, Tentacle 20.2.4 and 20.2.5 and Umbrella 21.2.0
have these calls in the same form. Squid 19.2.2 and earlier resolve the
directory of the new name and look the last component up without following
it, and report `EEXIST`. Upstream reference:
[tracker 82376](https://tracker.ceph.com/issues/82376).

The defect is reproduced on Squid 19.2.3 and on every later release it ran
on, and not on Squid 19.2.2.

## Requirements

- One cluster with one filesystem (`cephfs.Run`) and its client toolkit,
  whose `python3` has the `cephfs` module of the same release. Every container uses the package's single aggregate `image`.
  Select another tag with `-ldflags -X` as shown below. The case ignores
  batch image variables.
- The client mounts as `client.admin` with its defaults. The kernel client
  and `ceph-fuse` are not used: the kernel resolves the last component
  itself before the filesystem is asked, which hides this path.
- The case's steps share a 15-minute deadline that starts before cluster
  startup. Startup (`harness.NewSingleImageCluster`) runs on the test context,
  so the deadline does not cut it short, but the time it takes is spent from
  the 15 minutes and the steps after it get what remains. In cleanup the
  removal of the cases has its own two-minute deadline and the cluster's
  termination its own two-minute one, so cleanup is not bounded by the
  deadline and can take the test past 15 minutes. The outer bound is the
  batch's 20-minute `go test` timeout.

## Tier and triggers

Known-defect reproducer, optional batch `cephfs_dangling_symlink_create` with
a 20-minute budget; no automatic run includes it. On its default image,
Tentacle 20.2.4, it prints `REPRODUCED` (33 s). No release is fixed, so its
`Experiments` dispatch has only the default run; Squid 19.2.2, before the
defect, prints `NOT_REPRODUCED` (39 s). `/ci run cephfs_dangling_symlink_create`
runs the default image. The judgement tests run
in `code/pure` with every change (under 1 s). The shared triggers, result
checks and image injection are in [Running an experiment case](../../../../docs/contributing/testing.md#running-an-experiment-case).

## Running it

On the default image, which reproduces the defect:

```sh
CGO_ENABLED=0 go test -tags all,native_regression -count=1 -v -timeout=20m \
  -run '^TestCephFSCreateAtADanglingSymlink$' \
  ./internal/integration/experiments/cephfs_dangling_symlink_create
```

No release is fixed. Squid 19.2.2, which predates the defect, shows what an unaffected client does:

```sh
CGO_ENABLED=0 go test -tags all,native_regression -count=1 -v -timeout=20m \
  -ldflags "-X github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/experiments/cephfs_dangling_symlink_create_test.image=ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.2-all" \
  -run '^TestCephFSCreateAtADanglingSymlink$' \
  ./internal/integration/experiments/cephfs_dangling_symlink_create
```

The test logs the client's `ceph --version` and the release its `cephfs`
module reports, and the `CEPHFS_DANGLING_SYMLINK_CREATE_RECEIPT` lines
give what each mount reported.

## Observations and controls

There are eight cases: each of `mkdir`, `symlink`, `link` and `mknod` (a
regular file) with a relative and with an absolute symlink target, which
the path walk resolves on different branches. One libcephfs client makes a
directory per case below `/dangling-symlink-create`, so no operation sees
what another left:

| Name | What it is |
| --- | --- |
| `there` | an empty directory |
| `link` | a symlink to `there/absent`, which does not exist |
| `kept`, `occupied`, `source` | regular files; `source` is what `link` links |
| `live` | a symlink to `kept` |

A second mount acts. Per case it reads `link` with lstat and readlink and
`there/absent` with lstat, and then runs the operation four times, keeping
each errno: at the unused name `fresh`, at `occupied`, at `live` and at
`link`. A third mount, made after the second is gone, reads every name
with lstat and readlink and lists `there`. It holds no state of the acting
client, so what it reads is what the filesystem holds.

1. Conditions: the three steps ran as three client instances; before its
   operation each `link` is a symlink with the case's target, and
   `there/absent` does not exist.
2. Control, unused name: the operation succeeds at `fresh`, and `fresh` is
   what the operation makes: an entry of its type that, for `link`, has the
   inode of `source` and, for `symlink`, the text the operation was given
   (`made-by-the-case`). The client can create in the directory.
3. Control, regular file: the operation reports `EEXIST` at `occupied`,
   which stays a regular file.
4. Control, symlink to an existing file: the operation reports `EEXIST` at
   `live`; `live` and `kept` stay as they are. A symlink at the new name is
   not refused or mishandled as such.
5. Trigger: the operation at `link` must report `EEXIST`; `link` must be
   the same symlink (inode and target), `there/absent` must not exist, and
   `there` must be empty.

## Reading the result

Standalone runs, Linux amd64 host, bridge networking, one run per image:

- Tentacle 20.2.4 aggregate `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all` (the default image when recorded): `REPRODUCED` in 33 s; all eight operations succeeded at
  the dangling symlink and made their entry at its target.
- Squid 19.2.2 aggregate `ghcr.io/jsyoo5b/ceph-testcontainers-images:official-19.2.2-all`:
  `NOT_REPRODUCED` in 39 s.

The following historical comparison predates the standalone case.
It used the earlier batch configuration. Those role tags cannot be
injected as a set into the current test.

The historical comparison ran on the 20.2.4 role images (`official-20.2.4-essential`, `official-20.2.4-client`, `official-20.2.4-cephfs`), the
19.2.5 role images (`official-19.2.5-essential`, `official-19.2.5-client`, `official-19.2.5-cephfs`), the 21.2.0 role images
(`official-21.2.0-essential`, `official-21.2.0-client`, `official-21.2.0-cephfs`) and the upstream aggregates of 20.2.5
(`quay.io/ceph/ceph:v20.2.5`), 19.2.3 (`quay.io/ceph/ceph:v19.2.3`) and 19.2.2 (`quay.io/ceph/ceph:v19.2.2`), each with the client module
of its own release.

Five releases showed the defect in all eight cases, after
every control held: Tentacle 20.2.4 in 34 s, Tentacle 20.2.5 in 34 s,
Umbrella 21.2.0 in 35 s, Squid 19.2.5 in 40 s and Squid 19.2.3 in 41 s. In
each case the operation at `link` returned
success, `link` stayed the same symlink, and `there/absent` was a directory
(`mkdir`), a symlink (`symlink`), a hard link of `source` (`link`) or a
regular file (`mknod`). Squid 19.2.2 did not (41 s): all eight
operations reported `EEXIST` and made nothing. The behaviour changes
between 19.2.2 and 19.2.3.

- **NOT_REPRODUCED:** every operation reported `EEXIST` at the dangling
  symlink and made nothing. Squid 19.2.2 does this; no later release that
  was run does.
- **REPRODUCED:** the symptom names each case in which the operation succeeded and what it makes is at the
  symlink's target, with the symlink unchanged. As at `fresh`, a file there
  counts for `link` only with the inode of `source`, and a symlink for
  `symlink` only with the given text.
- **NOT_REPRODUCED on a build claimed to be affected:** check in
  the receipts (`CEPHFS_DANGLING_SYMLINK_CREATE_RECEIPT`) that every
  `link_before` is a symlink with its target and every `target_before` is
  empty.
- **Unavailable prerequisite:** the failure starts with
  `unavailable prerequisite`: the cluster, the filesystem or the client does
  not start, or the client's `python3` cannot mount, prepare, act or
  observe.
- **Condition not established:** the failure starts with
  `condition not established`: a symlink was not dangling before its
  operation, or the steps did not run as separate mounts. It is not a
  reproduction and not a pass.
- **Control failed:** the failure starts with `control failed` and names
  the control of the list above that did not hold. The result at the
  dangling symlink then says nothing.
- **Another fault:** the failure starts with `another fault:`: at a
  dangling symlink the result is neither `EEXIST` with nothing made nor
  success with what the operation makes at the target, such as another
  errno, a replaced symlink, an entry of another type, a file that is not a
  link of `source` or a symlink with another text. It is not
  the defect of this case.

## Cleanup and limits

A fourth libcephfs mount removes everything below
`/dangling-symlink-create`, including what an operation made at a symlink's
target, and checks that the directory is gone, before the client and the
cluster are terminated, also after a failure. A failed removal is reported
in addition to the test's own failure.

Not covered: the kernel client and `ceph-fuse`, arm64, `open` with
`O_CREAT`, `rename` onto a dangling symlink, `mknod` of device nodes and
FIFOs, a symlink whose target's directory does not exist, chains of
symlinks, a client without permission to create in the target's directory,
and snapshots.
