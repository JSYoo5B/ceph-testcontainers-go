# Public API naming

This page is the review note that the package receipts name. It describes the
package-scoped API catalogues and the naming convention for public API.

## Catalogues

The `declarations.json` file of each public package in `internal/apiinventory/catalogues`
is a source-derived catalogue of package-level exports and declared methods on exported receiver
types in the public packages. Every row names
the current identifier, kind, proposed identifier and decision. Functions and
methods include their **current** Go signature, including returned handles; methods also record their pointer/value receiver.
A proposal for a type also propagates to its declared method names in the
catalogue; signatures are not rewritten to pretend the proposed API exists.

The catalogue includes functions, methods on exported receiver types, types,
constants and variables. It scans all non-test Go source files, including
build-tag alternatives, and refuses conflicting duplicate declarations.
The separate per-package `members.json` catalogues record the
exported field/nested-record/embedding entries. They also scan
declared interface methods.
Promoted dependency methods are not duplicated. The catalogue does not rename
Testcontainers or standard-library APIs. Implementing a rename still requires
compilation of the resulting method sets and affected callers.

`baseline` means the current name was recorded. Each package's separately issued
receipt (`catalogues/<package>/review.json`) binds that package's two catalogues;
regenerating them cannot silently extend that review to future names. `proposal` means a candidate source
rename, not a compatibility alias or approval to change behavior.

An approved proposal for an API that a published release contains is still
subject to the
[compatibility policy](releasing.md#deprecation-and-grace-period): the new
name ships beside the old one, the old one gets a `Deprecated:` notice naming
the new one, and it is removed only after its grace period.
Before reusing a released name, apply the [change decision table](releasing.md#choosing-a-change-to-a-released-api) and [redefinition rule](releasing.md#redefining-a-released-name).
Catalogue approval follows the same process for a redefinition.

The API reference inventory test also checks this catalogue
against source names and signatures, catches stale proposal keys, and refuses
proposals that collide with each other or a retained declared name. Regenerate
only after inspecting a source/proposal change:

```sh
go run ./internal/tools/apinaming regenerate rgw/multisite
# equivalent test flag:
go test ./internal/apiinventory -run '^TestPublicNaming(Inventory|Members)$' -update-api-naming -api-naming-packages=rgw/multisite
```

Regeneration rewrites only the `declarations.json` and `members.json` of the
named packages (all packages when none is named) and never reads or writes a
receipt. Approval is a separate, explicit command that writes only the named
packages' `review.json`, and only for a catalogue that matches the source:

```sh
go run ./internal/tools/apinaming approve rgw/multisite
```

It refuses a stale catalogue, a pending `proposal` row, and a missing review
note or reference page. The receipt names the review note
(this page by default, `-review` selects another) and the usage page of the
package (`<package>/README.md`).
The other commands are `check` (what the tests verify), `resolve` (a
catalogue merge, see [Testing](testing.md)) and `aggregate` (the per-package
counts and totals, computed on demand and never committed).

Normal `go test ./internal/apiinventory` verifies without modifying files. The
proposal map is `catalogue.Proposals` in
`internal/apiinventory/catalogue/proposals.go`; rationale lives here.
Updating the map/catalogues does not implement any runtime rename. A changed
surface also requires reviewing the names and explicitly approving it; the
regeneration command never edits a receipt.

The public package list is discovered: every directory outside `internal`,
`testdata`, `vendor` and hidden directories with a non-test Go source is a
public package and needs a catalogue directory with all three files. Nested
modules, such as `walkthrough`, are not part of the library and are skipped. A
catalogue directory without a package fails as well.

## Purpose before naming

Naming applies to an API that belongs in the library at all. First give it its
purpose tags from [API purpose](module-contracts.md#api-purpose),
write them in its `//purpose:` directive, and check that it passes the
"belongs" test of at least one of them; an API that passes none, such as a
service-operation or convenience-only API, is refused before its name is
discussed.

## Naming convention

1. Read the full call, including the package and receiver. Use an operation
   verb for a mutation and a noun for its request, observation or returned
   handle. Keep a domain word where the package covers multiple fault or
   service kinds; do not remove every repeated word mechanically.
2. A reversible change of cluster-wide policy is an `override.SetX` function
   that saves the prior state and returns a handle with an explicit
   `Restore`. A reversible change of one service resource's policy is an
   `OverrideX` method of that resource's handle
   (`subvolume.Subvolume.OverridePin`), or, for a setting of a parent that a
   feature package owns, an `OverrideX` function of that package taking the
   parent handle (`session.OverrideTimeouts(ctx, fs, limits)`). Either form
   implies no expiry, context-cancellation rollback or scope-exit cleanup.
   `override.SetFullRatios` is the established example.
3. Use `AddX`, `StartX` or `ApplyX` when the operation owns a new resource or
   disruption rather than adopting arbitrary existing state. The returned
   lease records ownership; its documentation must say who restores it and
   when fixture teardown does so. `Lease` alone does not promise automatic
   restoration, a timer, or interchangeability with another lease type.
4. Keep `Temporary` where native time actually bounds the effect, and document
   that clock independently of explicit restoration. A Restore handle alone
   is insufficient reason for the prefix.
5. Preserve specific undo verbs. `Resume` thaws a process; `Restore` restores
   owned state; `Close` and `Terminate` describe resource or owner lifetimes.
   Do not add a generic cleanup interface or rename these methods into equivalence without reviewing their distinct contracts.
6. Keep native domain operations such as backup restore and one-shot error
   injection distinct from fixture rollback. An injection does not acquire a
   reversible handle merely to match the naming convention.
7. Name stateful management/restoration objects so callers can distinguish them
   from configuration input and observed values. The `override` operations
   return explicit `Handle` types retaining prior state, ownership and possibly
   partial or uncertain application. `Handle` promises no successful apply, timer
   or automatic cleanup. Verb-object operations and noun-phrase types are valid;
   shared words or their order alone are not defects. Do not force past-participle
   names or mechanically suffix unrelated Lease/resource types.
8. Keep standard Testcontainers `Run`, `Container` and functional `WithX`
   options unless a concrete conflict justifies a separate proposal. A
   descriptive query name does not need an added `Get` prefix by default.
9. Domain data-restore verbs such as `rbd.RestoreBackup` and
   `rbd.RestoreIncremental` consume input; they are not cleanup handles and must
   not be converted into a generic cleanup contract.
10. An operation that acts on one resource handle is a method of that handle,
    named without the resource word: `volume.Resize(ctx, n)`,
    `snapshot.Clone(ctx, cfg)`, `grant.Deauthorize(ctx)`, not
    `subvolume.Resize(ctx, fs, volume, n)`. The handle carries the identity its
    parent recorded, so a handle cannot be passed to a foreign parent.
    Creation, listing and name-based queries of a feature that has its own
    package are functions of that package that take the existing parent:
    `subvolume.Create(ctx, fs, cfg)`, `subvolume.Info(ctx, fs, name, group)`.
    They act on an existing fixture and start no container, so they are not
    entry points; the package's `Run` conventions are unchanged. Inside the
    feature package the names drop the package word (`subvolume.Create`, not
    `subvolume.CreateSubvolume`). A query whose name would collide with its
    returned type keeps the noun of the native observation, and the type takes
    another noun (`subvolume.Info` returns `*subvolume.Metadata`).
11. Keep an initialism in one case (`OSD` or `osd`, never `Osd`). A Ceph or
    kernel term that Ceph writes as one word is one word or one initialism:
    `FSID`, `PGID`, `FSCID`, `OMAP`, `CRUSH`, `RADOS`, `KRBD`, `UUID`,
    `OSDMap`, `MonMap`, `MgrMap`, `CephFS` (not `CEPHFS` or `Cephfs`),
    `Btrfs`, `Ext4`. Two initialisms must not touch, because the boundary
    between them disappears: put the word that relates them between them,
    usually a word the sibling names already use (`TestKRBDFilesystemXFS`,
    not `TestKRBDXFS`). Do not lower-case an initialism to make a boundary
    (`Xfs`, `Krbd`). A name copied verbatim from a native identifier is
    exempt (`errnoEOPNOTSUPP`), and a released public name keeps its spelling
    under the [compatibility policy](releasing.md#deprecation-and-grace-period).

## Condition handles

A condition refused before application normally returns a nil handle.
Keep a handle returned with an error for cleanup. Two exceptions matter.
Package `override`, RGW user rate-limit and bucket-quota overrides and
`rgw.Role.OverridePolicy` return a harmless handle even on refusal. An overlap matching `fault.ErrPreviousFault`
returns the earlier owner's handle. Leave cleanup to that owner.
A non-nil handle alone cannot establish whether a write ran.

## Expectation booleans

For new optional requirements, false leaves the condition unchecked. Use a
three-state value like `ceph/expect.HealthMuteState` when callers need to
require either state or skip the comparison. Document the zero value.

In v1, `ceph/expect` always compares `OSDs.Up`, `OSDs.In` and
`Managers.Available`, and `rbd/expect` always compares
`ReceiverDaemon.Running`. Omitting one requires false. For example,
`OSDs{Select: baseline, In: true}` requires every selected OSD to be down
and in. In `rbd/expect`, a false `MirrorImage.Replaying` requires only
that `ReplayReady` be false. A false `Receivers.Ready`,
`ImageClients.OwnerWatches`, `ImageClients.OwnerWatchInstance` or
`ImageClients.Unwatched` adds no requirement. A false
`MirrorSnapshot.Complete` requires a copy that is reported incomplete.

## Watch functions

A new watch function takes its configuration directly after the receiver or
parent, as `WatchImageClients` and `WatchTopicQueue` do.

## Expectation mismatches

The `expect` packages (`capture/expect`, `ceph/expect`, `cephfs/expect`,
`rbd/expect`, `rgw/expect`) do not share one mismatch shape yet. A new
expectation follows this one:

- The mismatch type carries a `Reason`, a field that names the target (an ID,
  a code, a daemon) and `Want, Observed string`, the texts that differ. It
  does not carry typed copies of the compared values.
- Reason values are lower case words joined by hyphens (`active-gid`,
  `member-count`), never spaces.
- The requirement type does not take the name of the observed type it is
  compared with: an expectation of one `ceph.HealthCheck` is not called
  `HealthCheck`.
- The evaluation's `String` writes its mismatch list with
  `internal/expectfmt`, so every evaluation bounds and joins the list the
  same way.
- An observation of another cluster, filesystem, pool or user is reported as
  that one mismatch, and the evaluation ends there. The remaining fields
  describe another object, so their differences mean nothing and would fill the
  bounded list.

Keep these released exceptions in v1. Do not copy them into new APIs.

- In `capture/expect`, the types are named `Mismatch`, `Reason` and
  `Evaluation`, without the name of the requirement. `Evaluation` holds no copy
  of the observed report.
- These evaluations go on after an identity mismatch: `Health`, `Monitors` and
  `PGs` in `ceph/expect`, `MDSs` in `cephfs/expect` and `UserUsage` in
  `rgw/expect`.
- In `ceph/expect`, `ManagerMismatch`, `MonitorMismatch` and `OSDMismatch`
  have typed fields. Some `HealthMismatch` and `PGMismatch` reasons contain
  spaces. The requirement `HealthCheck` shares the observed type's name.
- In `cephfs/expect`, `MDSMismatch` carries typed `Want` and `Observed`
  fields and numeric `WantValue` and `ObservedValue` fields.
  `MDSMismatchMaxMDS` uses the reason `max_mds`.
- In `rbd/expect`, `MirrorImageMismatch` and `ImageClientsMismatch` omit
  the target field.
- In `rgw/expect`, `UserUsage` evaluates `rgw.UserUsage`.
  `UserUsageMismatch` and `MultisiteDataSyncMismatch` omit the target field.
  Refer to service constants directly in new expectations. The package
  already re-exports `rgw.UsageScopeUser` and `rgw.UsageScopeAccount`
  as `UsageScopeUser` and `UsageScopeAccount`.
