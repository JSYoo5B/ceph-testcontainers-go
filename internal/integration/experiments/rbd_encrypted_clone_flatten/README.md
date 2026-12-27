# RBD encrypted clones: inherited, separately formatted and flattened

Owner: RBD. Kind: cross-build characterization of native librbd behaviour.
Test: `TestRBDEncryptedCloneFlatten`, batch `topology/rbd_encrypted_clone_flatten`.
The fixture's own contract for encrypted backups (an encrypted image travels
as its raw LUKS header and ciphertext) stays in `TestRBDClientFeatures`
(`encryption-backup-source`, `encryption-backup-restore`).

## Use case and native contract

A SUT that clones encrypted RBD images through its own librbd relies on:

- An unformatted clone of a LUKS2 parent opens with the parent secret and its
  writes stay copy-on-write.
- A clone formatted with its own secret opens only with `encryption_load2`
  and every formatted ancestor's secret; the child secret alone is refused
  with `EPERM`.
- The test flattens with the whole chain loaded. Afterwards the parent
  secret is refused, the child secret opens the exact bytes, the parent keeps
  its own bytes, and the clone survives the parent's removal.
- The fixture's `rbd.ExportBackup`/`RestoreBackup` of the flattened clone
  restores raw LUKS: no parent, the parent secret refused, the child secret
  opens the exact bytes, and the raw image hides the plaintext.

The Python binding's `encryption_load2` can fail with `EPERM` when the
passphrases are `str` (a freed temporary reused by an equal-length later
secret); the case passes `bytes`, so such an `EPERM` is not evidence about
encrypted clones.

No upstream defect is involved; the case records the native semantics found
when the backup recipe was qualified, and it passes on Squid 19.2.5,
Tentacle 20.2.4 and Umbrella 21.2.0.

## Requirements

- One cluster with one OSD, a replicated pool `tc-rbd-client-features` with
  namespaces `consumer` and `foreign`, and a principal limited to `consumer`
  (`harness.NewRBDClientFeatures`). Image roles `essential` and `client`;
  `CEPH_TEST_RBD_CLIENT_IMAGE` replaces the client image.
- The default network mode only; the behaviour is in librbd.
- The case's steps share a 15-minute deadline that starts before cluster
  startup. Startup (`harness.NewRBDClientFeatures`, through
  `harness.NewServiceCluster`) runs on the test context, so the deadline does
  not cut it short, but the time it takes is spent from the 15 minutes and the
  steps after it get what remains. The cluster's termination in cleanup has
  its own two-minute deadline, so cleanup is not bounded by the deadline
  and can take the test past 15 minutes. The outer bound is the batch's
  30-minute `go test` timeout.

## Tier and triggers

Cheap deterministic characterization, required `topology` batch
`rbd_encrypted_clone_flatten` with a 30-minute budget; one run takes about 75
seconds on 20.2.4. It is not an `Experiments` case. The shared triggers are
in [Running an experiment case](../../../../docs/contributing/testing.md#running-an-experiment-case).

- Pull request: only when a file of this directory changes, or with the
  `ci:full` label (a required `topology` batch).
- Comment: `/ci run rbd_encrypted_clone_flatten [on squid|umbrella]`.
- Periodic: `sample` can draw it on the supported releases. `targeted` runs
  it on demand.

## Running it

```sh
CEPH_TEST_IMAGE=quay.io/ceph/ceph:v19.2.5 \
CGO_ENABLED=0 go test -tags all -count=1 -v -timeout=30m \
  -run '^TestRBDEncryptedCloneFlatten$' \
  ./internal/integration/experiments/rbd_encrypted_clone_flatten
```

or exactly as CI runs the batch:

```sh
python3 .github/scripts/tag_scenarios.py run --category topology \
  --batch rbd_encrypted_clone_flatten \
  --package ./internal/integration/experiments/rbd_encrypted_clone_flatten \
  --directory "artifacts/rbd-encrypted-clone-flatten-$(date -u +%Y%m%dT%H%M%SZ)"
```

## Observations and controls

Each phase prints one JSON proof bound to the cluster FSID and pool ID. Key
refusals must be `rbd.PermissionError` with `EPERM`; any other error fails the
phase. The foreign and default namespace sentinels and the pool identity are
checked at the end, so nothing outside the client namespace changed.

## Reading the result

- **Pass:** the loaded-chain flatten and restore checks passed. No phase attempts a raw flatten.
- **Unsupported child format:** on Quincy clients (17.2.0 through 17.2.8),
  `OperationNotSupported` with errno 95 from the child's LUKS2 format
  records `inherited_clone=true` and `flatten_executed=false`. The inherited
  clone must first read the parent bytes and preserve the patched bytes.
  The parent bytes and namespace sentinels are verified before the test
  reports a skip. Flatten, backup and restore did not run.
- **Observed difference:** an assertion in a phase fails. The stderr tail names
  a step such as `child-secret-only-before-flatten` only when a secret
  unexpectedly opens the image.
- **Not reproduced:** not applicable; there is no known bad build.
- **Unavailable prerequisite:** the client image lacks the Python bindings,
  or the pool or principal cannot be created.
- **Condition not established:** the parent cannot be formatted or protected,
  so no clone was taken.

## Cleanup and limits

The first phase retains `encrypted-child` for backup. After verifying the restore,
the second removes both `encrypted-restored` and `encrypted-child`.
The harness terminates the cluster. LUKS1
clones, journaling, more than two formatted generations and arm64 were not
run.
