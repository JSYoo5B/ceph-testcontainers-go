# Preparing a release

This page describes release preparation for the module. Completing the
fixture implementation, checking a candidate, publishing a tag and adopting
that tag in a consumer are separate steps. Do not treat a closed milestone
or a successful retry as evidence for all four.

Pull requests do not write release notes, fragments or upgrade guides. The
release notes are written once, at release time, as described below. Image
production and the authoritative image contracts remain in
ceph-testcontainers-images.

## Stable versions and public APIs

Project planning calls the three positions **product.major.minor**. In a Go
tag such as `v1.3.2` they are the Go major (1), minor (3) and patch (2).
A new stable feature release increments the middle number for new features
or compatible public APIs. A patch increments the last number for bug or
security fixes and may introduce deprecation notices while retaining the
existing APIs and their behavior. Reserve a new product for a substantial
redesign of the product itself. A planned API removal does not need one.

By default, preserve import paths, public signatures and documented behavior
throughout a product line. Move implementation behind the existing entry
point when possible. The exceptions below cover removal and redefinition after deprecation.

This is the project's compatibility policy, and it differs from conventional
[Go module semantic versioning](https://go.dev/ref/mod#versions), under which
every incompatible removal of a public API needs a new major version and
module path. Here an eligible removal ships in a stable feature release of
the same product line, so that release is a breaking change for consumers
that still use the removed API: they move to its replacement before
upgrading. Requiring a new product for each planned removal would turn
routine API maintenance into repeated major releases and module-path
migrations; the announced grace period gives consumers the time to move
instead.

### Comparability of exported types

Comparability is part of source compatibility.
Replacing a private pointer with a function can break callers that compare values with `==`, use them as map keys or pass the type to a generic function that requires `comparable`.
The same risk applies to a field held by value and to array elements, even when the exported declarations stay the same.

`make test` checks the recorded names against the Go value types in the public packages that the [export inventory](testing.md#package-layout-and-the-export-inventory) discovers.
It uses the current platform's build without extra tags and with cgo disabled.
Files excluded by build constraints are outside that check.
Every discovered package must build.
The check includes non-generic aliases such as `cephfs.MDSStatus` under their exported names.
It skips constraint-only interfaces and generic declarations, including generic aliases, because those declarations require a constraint context or type arguments.
A non-generic alias of an instantiated type is covered.

New comparable types and gains in comparability pass without an exception.
Record them so that later losses fail the check.
For a loss, first apply the released API policy below.
Recording a loss does not authorize a breaking change.
From the module root, refresh the record explicitly and review every added and removed name before committing it with the change.

```sh
CGO_ENABLED=0 go test -mod=readonly -count=1 ./internal/apiinventory -run '^TestPublicTypeComparability$' -update-comparability
git diff -- internal/apiinventory/comparable_record_test.go
```

Normal tests only read this record.
The update leaves catalogue regeneration and naming approval separate.

### Choosing a change to a released API

| Situation | Route |
| --- | --- |
| Behavior is correct but a convention or the documentation differs | Document what callers get today. Keep the API. |
| The implementation violates the documented contract | Fix the bug under the same name and record the correction in the GitHub Release notes. |
| Callers need a new capability or a corrected API shape | Add a new name and deprecate the API it replaces. |
| The released name must carry the new meaning and every old use fails to compile | Follow the [redefinition procedure](#redefining-a-released-name). |
| Any other change of meaning | Keep the current meaning and [track the change for the next product](#changes-for-the-next-product). |

### Redefining a released name

Within a product line, reuse a released name for a different definition only if **every use of the old definition fails to compile** against the new one.
Apply this test even if the name has already been removed.
Callers can skip the releases that carry the deprecation notice.
Once the name is redefined, Staticcheck SA1019 can no longer warn those callers.

A single surviving use rules out redefinition.
Swapping two string arguments can silently select another object.
Changing seconds from `float64` to `time.Duration` leaves `s.Timeout > 5` valid but changes the threshold to five nanoseconds.
Treating false as unspecified silently disables the check in `OSDs{Up: false}`.
Changing a JSON key changes stored output while the same marshal call still compiles.

1. In a stable feature release, introduce the new meaning under a temporary name.
   Keep the old definition and tests and state in its `Deprecated:` paragraph that the name will be redefined.
   Name the temporary replacement and follow the [notice and grace rules](#deprecation-and-grace-period).
2. Redefinition removes the old definition, so the stable feature release must also meet the [removal rule after the grace period](#removal-after-the-grace-period).
   If the old definition can stay as a thin layer, keep it until an eligible release raises the `go` directive.
   When redefining the original name, deprecate the temporary name in favor of it.
   Keep the temporary name equivalent through a type alias, a function or method wrapper, or by populating both result fields with the same value.
   Identify the redefinition in that release's GitHub Release notes.
   Use the ordinary [catalogue regeneration and approval process](testing.md#package-layout-and-the-export-inventory).
3. Start a fresh grace period for the temporary name at its own declaration of deprecation.
   Remove it only under the [ordinary removal rule](#removal-after-the-grace-period).

### Changes for the next product

Record the released API, intended change, surviving old use, interim v1 behavior and source issue in the [next product tracker](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1462).
Each entry points to every affected declaration.
In the same pull request that settles the v1 behavior, mark each affected type, field, function or method with `// TODO(v2):` followed by the intended change and the old use that would still compile in v1.
For example, a field declaration might read

```go
// TODO(v2): Use time.Duration. The expression s.Timeout > 5 would still compile but compare nanoseconds.

// Timeout is the interval in seconds.
Timeout float64
```

Keep the blank line so Go doc omits the marker.
Leave issue numbers, pull requests and release references out of the marker.
Use `grep -rn 'TODO(v2)' --include='*.go' .` to reconcile the declarations with the tracker.
Remove a marker only when the change ships in the next product or the tracker entry is dropped.

### Deprecation and grace period

To replace an API, ship the replacement alongside the old entry point, add a
Go `Deprecated:` paragraph naming the replacement to the old API's
documentation, and keep the old API, its documented behavior and its tests.

The paragraph starts with `As of vX.Y.Z,`, naming the actual stable declaration
release that ships the notice. A stable patch release may introduce a notice
while retaining the existing API and its behavior. The replacement follows,
as in `Deprecated: As of v1.2.1, supply your own Ceph image to Run, ...`. The
paragraph names no removal release or date, because removal eligibility
depends on later releases and is not a schedule.

The grace period starts at publication of the declaration release: the first
stable release that contains both the replacement path and the deprecation
notice. Issue creation, merge and an unreleased version label do not start
the period. The old API stays through the next two stable feature releases
of that product line. Removal becomes eligible in a later stable feature
release only when both conditions hold at that release's publication:

- three calendar months have elapsed since the declaration release was
  published, and
- two stable feature releases after the declaration release have already
  shipped with the old API still present.

Patches and prereleases do not count as feature releases, and a patch never
removes an API. Eligibility is not a schedule: it only permits the removal
decision below.

### Removal after the grace period

At an eligible stable feature release, the cost of keeping the compatibility
layer decides:

| The deprecated API | Removal |
| --- | --- |
| Materially blocks development, a needed correctness fix or a design change | May be removed in the first eligible stable feature release. Record the concrete blocker and the replacement in the GitHub Release notes. |
| Can stay as a thin compatibility layer | Stays until an eligible stable feature release raises the module's minimum supported Go version, the `go` directive in `go.mod`. A change of the `toolchain` directive or of the Go version that CI uses does not count. While the minimum is unchanged, the layer stays. |

A raised Go minimum never shortens the grace period: a release that raises
it before removal is eligible keeps the API. Record every removal in the
GitHub Release notes of the release that ships it.

### Worked example

An API is deprecated in the stable patch v1.1.1, the declaration release.
Its publication starts the grace period.

| Situation | Result |
| --- | --- |
| v1.1.1 (declaration) | The old API and its tests stay beside the replacement. |
| v1.1.2, v1.2.0-rc.1 | Patches and prereleases neither count nor remove anything. |
| v1.2.0 and v1.3.0 | The old API is still present in both. They are the two feature releases that must ship with it. |
| Three months have elapsed, but only v1.2.0 has shipped | Not eligible. v1.3.0 keeps the API. |
| v1.2.0 and v1.3.0 have shipped, but v1.4.0 would be published before three months have elapsed | Not eligible. v1.4.0 keeps the API; reconsider at v1.5.0. |
| v1.2.0 and v1.3.0 have shipped and three months have elapsed when v1.4.0 is published | v1.4.0 is the first eligible release. |
| v1.4.0 is eligible and the API blocks a needed change | v1.4.0 may remove it, with the blocker and the replacement in its release notes. |
| v1.4.0 is eligible, the API is a thin layer and `go.mod` keeps its `go` directive | v1.4.0 keeps it, and so does every later release until one raises the directive. |
| v1.4.0 is eligible, the API is a thin layer and v1.4.0 raises the `go` directive | v1.4.0 may remove it. |
| v1.3.0 raised the `go` directive | Not eligible yet, so v1.3.0 keeps the API. The raise is spent: a thin layer then waits for the next raise at or after v1.4.0. |
| v1.5.0 updates only the `toolchain` directive or CI's Go version | A thin layer stays. |

No v2.0.0 is needed for this removal. Published tags remain immutable.

## Maintained line and patches

Routine maintenance covers one line: the latest published stable release
line. It receives the applicable bug and security fixes. New features go to
ongoing development.

A line's routine maintenance ends when the next stable feature release or
product version is published. A prerelease, an open promotion PR or a
candidate of the next line does not end it.

| Moment | Line receiving routine fixes | Earlier lines |
| --- | --- | --- |
| v1.0.0 is the latest stable release; the v1.1 candidate is being stabilized | 1.0.x | None yet. |
| v1.1.0-rc.1 is published | 1.0.x | A prerelease changes nothing. |
| v1.1.0 is published | 1.1.x | 1.0.x stops receiving routine patches. Its tags stay usable. |
| v2.0.0 is published | 2.0.x | The final 1.N.x stops receiving routine patches. |
| An approved exception publishes v1.0.5 after v1.1.0 | 1.1.x, unchanged | 1.0.x got one patch. It is not the latest line and its routine maintenance is not reopened. |

This module is a test fixture library. Keeping an older line active can
need a separate implementation and a native qualification of its own once
the code has diverged. A consumer either stays on an existing tag, which
remains available and immutable, or adopts the maintained line under the
compatibility policy above. This section decides where fixes are published.
It changes neither the grace period of a deprecated API nor any published
API or tag.

For each fix, identify from the shipped code and tests whether the
maintained line is affected, and record the affected versions or the
evidence that the defect is absent. The correction and its regression
coverage land on `develop` when affected. The feature candidate advances
with its develop-to-main PR. A published-line patch starts at its published
tag or `support/X.Y` maintenance tip and carries only the reviewed correction,
excluding next-version features on develop. Verify the correction on the
line's candidate, including the original failing condition and the corrected
result, and publish a patch tag. The
[branch flow](git-flow.md#stabilization-hotfixes-and-propagation) describes
these PRs.

### A patch on an earlier line

A patch on a line that is no longer maintained is a maintainer's decision for
that one case, not a standing commitment. When one is approved, record the
affected version, the reason, the validation and the publication target in
the issue that asks for it and in the patch's release notes. Register the
line's `support/X.Y` branch from its latest stable tag if it does not exist, as the
[branch flow](git-flow.md#stabilization-hotfixes-and-propagation) describes,
adapt the correction to that line's API and dependencies, verify it on that
line's own candidate and publish it from there. The patch does not make that
line the latest (the GitHub Release is not marked as latest), and the next
fix again goes only to the maintained line unless it is approved the same
way.

## Candidate checklist

Before freezing the candidate, we recommend checking the guides and code
fragments affected by changes since the prior tag. Focus on paths a user
would follow differently. This review is advisory and adds no release gate.
The link and example checks below still apply.

1. Freeze the candidate's full commit SHA and confirm the worktree is clean.
   Review the diff from the prior tag, including exported signatures,
   `go.mod`/`go.sum`, bootstrap defaults and failure/cleanup contracts.
   Before freezing, confirm that every `Deprecated:` notice new since the
   prior tag names this stable declaration release in its `As of vX.Y.Z,`
   prefix, including when it is a patch. For a prerelease candidate, name its
   intended stable release; the grace period begins only when that stable
   release containing the notice and replacement path is published.
2. Write concise final release notes from the previous release and the final
   source. Describe the net changes users receive compared with the previous
   published release, not the intermediate states of unreleased work; a feature
   that was introduced and removed before the release has no entry. Write the
   notes directly in the GitHub Release; the repository never contains a
   `CHANGELOG.md`. Published tags and release notes remain immutable. Update
   the module pages and README links together, and state the Go minimum
   separately from this repository's toolchain and native clients' platform
   requirements.
3. Run the [local checks without Docker](testing.md#local-checks-without-docker)
   of the testing guide. Check local Markdown links
   and compile new examples. Compilation is not a native run.
4. Verify the checks for the exact commit that will receive the tag. Its pull
   request ran every [Code check](ci.md#code-checks) and every automatic
   integration test on every supported Ceph release and network mode (see
   [Release pull requests](ci.md#release-pull-requests)), and nothing runs again
   after the merge. `git_flow.py evidence` proves that the merge has the tree
   that these runs tested and names them. Record its output. A canceled or
   missing job cannot qualify a candidate.
5. Review failed attempts, not just their latest conclusion. Keep fixed
   cases linked to their correction and regression. Unresolved cases need
   a disposition and live owner; classify each as described in
   [Candidate failures](#candidate-failures).
6. The required checks include no [manual test](testing.md#manual-tests). Each
   selection below must have passed on every supported release. A run of
   Periodic counts if nothing that the tests use has changed since
   ([its table](ci.md#periodic-runs) shows the last run of each). Otherwise run
   the command as a comment on the promotion pull request, or run the workflow
   Tests by hand with the same names and release `all`.

   | Subject | Command |
   | --- | --- |
   | Kernel RBD | `/ci run TestKRBD* TestHostNetworkKRBD* on all` |
   | Kernel CephFS | `/ci run TestCephFSKernelMount* TestHostNetworkCephFSKernelMount on all` |
   | Kernel client preflight, diagnostics and recovery | `/ci run TestPreflightKernelClientsMatchRegistration TestKernelClient* TestHostNetworkKernelClientDiagnostics on all` |
   | FUSE | `/ci run TestCephFSFuseMount TestCephFSFcntl* TestCephFSMixedClientMDSTakeover on all` |
   | Block devices | `/ci run TestBlockIO* TestPreflightBlockIOMatchesOperation TestEncryptedBlock* on all` |
   | Zone boundaries | `/ci run TestZoneBoundary* on all` |
   | Timing profiles | `/ci run TestRBDJournalTimingProfile TestRGWStartupPollTimingProfile TestRGWTopologyStartupTimingEffectiveValues on all` |

   Run the [go-ceph consumer check](testing.md#go-ceph-consumer-check) on the
   candidate; no CI job runs it. Document the limits of the other manual tests
   instead of counting them as passes.
7. If the candidate changes, repeat candidate verification at the new SHA,
   including for a documentation-only change. Change the candidate only for a
   failure that blocks it.

## Candidate failures

Every failure of a candidate's validation is recorded in an issue with its
run, job, release, images and the artifact of its first attempt, whether or not a
second attempt passed. The kind of failure decides whether it blocks the candidate:

| Failure | Example | Candidate |
| --- | --- | --- |
| Execution environment | A registry or runner error before any Ceph assertion ran | Not blocked. Re-run the failed jobs once the run completes. |
| A test's intermittent failure that a second attempt passed | An oracle or timing defect of the test, or an undiagnosed single failure | Not blocked. Fix it on `develop`; it reaches the next patch release. |
| A test that failed again | The same test failed in the second attempt of its job | Blocked until it is diagnosed. |
| A defect of the library's behavior | A public function returns a wrong result or leaks a resource | Blocked, unless the release notes name it as a known issue with its limit. |

A nonblocking test or CI fix waits until after publication so the candidate
stays frozen. A blocking correction lands on develop through review. The
existing develop-to-main promotion PR then receives a new head and a
`synchronize` event that runs every check again. Record the old/new
candidate SHAs, correction PR and validation run/attempt. No release-target
synchronization PR or protection change is involved. For a support candidate,
update its patch PR with the reviewed correction and qualify that new head.

A failure that blocks the candidate makes its other results worthless. The new
commit cancels the old runs by itself; until then, cancel the Tests run, which
holds most of the runners that the fix's pull request needs. Do not open other
pull requests during the merge window.

Do not dispatch duplicate native runs merely because a release is being
prepared.

## Publication handoff

All public packages belong to one root Go module. Publish one repository tag,
such as `v1.1.0`, not per-package `ceph/v1.1.0`, `rbd/v1.1.0`
or other nested tags. There is currently no workflow that publishes a
release automatically.

Before a separately authorized publication:

- Select the final candidate SHA and prepare the release notes, including
  compatibility and unresolved native limits. Name the line that receives
  routine fixes from this release on and, for a new feature release or
  product version, the line whose routine maintenance ends with it.
- When publishing, check that the README does not tell release users to
  install an older tag.
- Identify the release by its tag and keep the final SHA's validation evidence
  in the release notes.
- Point the tag and GitHub Release at the reviewed commit, then verify that
  the Go module proxy resolves that tag and that an external integration
  module builds with it. Do not claim published-tag consumption before this
  succeeds.
- After publishing a tag from `main`, merge `main` into `develop` by PR, as
  the [branch flow](git-flow.md#publish-the-checked-commit) describes, so
  that the tag is an ancestor of ongoing development.
- Remove a consumer's test-only `replace`/workspace wiring and validate the
  published dependency in that consumer. Consumer migration and actual
  client execution remain owned by the consumer project.

Release preparation does not itself create a tag or publish a GitHub Release.
