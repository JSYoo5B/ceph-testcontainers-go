# Bug compatibility tags

This page is the contributor policy for `ceph_bug_<id>` build tags: what a
tag's record must hold, when a difference deserves a tag, how a tag selects
its path, and how its identity is kept. The registered tags are listed in the
[Bug compatibility guide](../guides/bug-compatibility.md#registered-tags),
which a unit test keeps in agreement with
[`bug-compatibility-tags.json`](../guides/bug-compatibility-tags.json).

## Required record for a supported tag

The tag's section in the guide is for the reader who has an image and asks
whether to select the tag. It starts with the same three answers in this order:
**Symptom**, **Affected releases** and **Selecting the tag**. The evidence and
its limits follow in a few sentences. Build hashes, test names, counts of single
runs and execution provenance stay in the pull request that registers or changes
the tag.

| Field | Required content |
| --- | --- |
| Identity | Exact tag, bug ID, authoritative tracker link and affected operation. Unassigned-ID, namespace and retirement decisions must be explicit. |
| Defect evidence | Observed symptom, trigger and supporting evidence; distinguish confirmed observations from hypotheses. |
| Image boundaries | Confirmed affected/fixed versions with the image references that were run, the native build each reported (`ceph --version`) and the platform; list unverified boundaries separately. A release string alone is insufficient: the boundary is what the symptom and its prerequisites showed on the image that ran. |
| Behavior | Ordinary and selected behavior, why selection is needed, and either the shared success criteria or the exact failure and effects the affected test must observe. |
| Selection | When to enable or omit it, including custom/partially patched images, valid build/test invocations and independently selected combinations. |
| Conflicts and scope | Incompatible tags and their diagnostics, plus limitations when one binary must operate on differently patched targets. |
| Verification | No-tag/tag/composition checks and evidence that the intended path was selected; compilation and native results reported separately. |
| Execution provenance | Active compatibility selection, source/build, the image references that ran, attempt and cleanup outcome. |
| Maintenance | Current support, unresolved limitations and any reviewed deprecation/retirement decision. |

Add entries only with their fixture or test changes and scoped validation. Do not list
an invented upstream ID or an unverified workaround as supported. A successful
build with an unused custom tag is not selection evidence. Planner tests use
synthetic `ceph_bug_synthetic_*` tags only in their own fixtures; those are not
registered.

## Classify the difference first

| Difference | Approach |
| --- | --- |
| Feature availability | Prefer the relevant target's actual capabilities when they can be inspected. A missing feature remains unavailable. |
| Release syntax or representation | Adapt command forms/output as appropriate while preserving the supported operation. Do not turn every version branch into a bug tag. |
| Behavioral bug or fix | Use an explicitly selected bug-ID compatibility path with evidence for the defect and the ordinary/alternate behavior. |

This policy covers behavioral compatibility; security fixes are a separate
consideration. The [release/image guide](../guides/releases-and-images.md)
continues to describe existing behavior and image requirements.

A reported release is not proof of a behavioral bug or fix. A custom image can
contain a backport while reporting the same release as an affected official
image. An image-tag suffix or an assumed patch-version ordering is not a
standard declaration of its fixes. Published images are validated choices,
not an allowlist excluding custom images that meet the image requirements.
A feature probe may establish availability without distinguishing buggy and
fixed behavior. Safe behavioral probes may supply evidence, but universal
automatic detection is not a prerequisite for explicit selection.

## Choosing what a tag selects

First name the operation, its contract and the observed defect that prevents the ordinary implementation from meeting that contract on an affected build.
A tag can select fixture code, test expectations or both.

- If no implementation can meet the contract, leave the operation unsupported on that build and select [paired tests](#paired-tests-for-an-unsupported-operation).
  The tag can guard test files alone.
- If a workaround restores the contract but breaks previously working builds, use mutually exclusive build constraints for the two implementations.
  Require identical success criteria.
- If a workaround also runs on working builds, decide by what it does to them:
  - No tag: it only adds a safety check that is worth having even without the defect, such as validating an input before it is used.
    Put it in the ordinary code.
  - Tag: it exists because of the defect, and it changes behavior, could change it, or affects the performance of an API.
    Passing tests on working builds do not remove that possibility.
- Consider detection independently.
  Select explicitly when a probe would change state, cost too much or misclassify the defect, even if the workaround passes on a fixed build.

For example, CLI bootstrap uses a different signer for realm pull and period commit when the gateway rejects an unsigned header.
The secondary gateway forwarding a bucket create has a separate payload signing defect.
[Forwarding controls on 19.2.7](https://github.com/JSYoo5B/ceph-testcontainers-go/pull/1422#issuecomment-7781710408) passed with the workaround.
Probing would create a bucket, HTTP 403 has other causes, and changing the daemon signer affects other outbound requests.
Keep the choices independent.
Both forwarding paths must return HTTP 200 and meet the data and cleanup checks.
A 403 still fails.

As a second example, `ceph_bug_76967` changes how tcmalloc records call stacks, so that `rbd-mirror` starts on affected arm64 images.
This is not a safety check. It replaces a part of the daemon's allocator that has nothing to do with mirroring, and its stability on every build is not established.
Only a build that selects the tag gets it.

## Paired tests for an unsupported operation

Suppose a build cannot rename an object without a metadata error and no workaround exists.
Keep the same test name in both builds.
Use complementary constraints on the expectation helpers.
In both cases create a source with known bytes, verify the destination is absent, request the rename once, and inspect both names independently.
Register cleanup of both names before the trigger and verify cleanup even on a mismatch.

| Selection | Required evidence | CI report |
| --- | --- | --- |
| Affected, tag enabled | The rename returns EIO, the daemon logs the specific metadata defect for that request ID, the source retains its bytes and the destination remains absent. | Report a confirmed known failure with the evidence. The test passes its characterization, but the operation is unsupported. |
| Unaffected, tag omitted | The rename succeeds, the source disappears and the destination contains the original bytes and metadata. | Report successful operation and verified postconditions. |

Fail the test and report a difference for unexpected success on the affected build, an unrelated error, missing evidence or any wrong postcondition.
A skip or a test that accepts either outcome loses the distinction.
Keep independent assertions in both builds.
Include the verdict in test output and provide a reporting rule when CI must classify it separately.
The Go test passes with either verdict, and Periodic records both as `pass`, so the result alone cannot distinguish them.

## Selection contract for future implementations

- Use `ceph_bug_<id>` as the naming template, with a documented bug identifier.
  The template is not a supported tag or a command to copy.
- With no tag for a behavior, compile its ordinary code and expectations.
  A selected tag compiles the corresponding fixture or test variant. Use separately
  constrained source files with the same callable contract where appropriate.
- Keep independent bugs independently selectable and composable. One bug with
  the same compatibility behavior across releases keeps one identity; list
  affected releases in the catalogue instead of creating release-wide bundles.
- Do not override explicit build selection from a runtime release string or
  image name. Fixed custom builds use the ordinary path for the fixed bug,
  while selecting other bugs that still apply.
- The caller selects paths to match the actual image. An omitted required tag
  or an incompatible selection may fail. Do not convert that failure to a skip
  or silently try the opposite path until something passes.

| Actual target behavior | Selection for this bug | Intended path |
| --- | --- | --- |
| Unaffected official or custom image | None | Ordinary |
| Affected image | Its registered bug tag | Compatibility |
| Custom image fixes A but retains independent B | B only | Ordinary for A, compatibility for B |

These rows define intended selection, not validated image combinations.
A successful tagged run alone does not prove that its workaround was necessary.

## Preserve the operation and its evidence

When a workaround restores the contract, both paths must preserve the requested operation and final success criteria.
An alternate sequence or result interpretation must not suppress failures,
fabricate evidence, weaken byte/identity/cleanup assertions, or declare an
unavailable feature supported. Changing the requested semantics needs an
explicit design decision. Retain uncertain outcomes; do not replay a mutation
to obtain a passing observation.

Exercise the same operation in both builds and apply the selected verdict.
Splitting files must not make the affected tests disappear under one selection.
A test selection must not enable a bug workaround by itself.

## Scope and unresolved design

Build selection applies to the fixture and tests throughout the binary,
not one container, cluster or call. A binary cannot select two mutually
exclusive implementations of the same behavior for different targets. A
multicluster scenario that needs both simultaneously remains a design problem;
separate executions do not prove that scenario, and this policy creates no
runtime override API.

The following must be settled for an implementation, rather than inferred from
this policy or filled with placeholder IDs:

- Authoritative tracker/identifier spelling, namespace collisions and bugs
  without assigned upstream IDs. Retirement and binding history are recorded in
  [Identity binding and retirement](#identity-binding-and-retirement).
- Explicit conflict declarations and diagnostics for incompatible selections;
  do not rely on duplicate-symbol errors or undocumented precedence.
- Selection verification. Go accepts unused and misspelled custom tags, so a
  successful build alone does not prove that a path was selected. The unit test
  described under [Checks](#checks) ties the tags that CI selects to the
  catalogue; it does not prove that a compiled source behaves differently.
- Selections beyond official images. `BUG_TAGS` in `.github/scripts/tests.py`
  names the tags of each release whose official images carry a registered bug,
  and every CI run of that release uses them. `ARM64_BUG_TAGS` does the same
  for defects of the arm64 images, on arm64 runners only. Every
  additional supported tag adds configurations to maintain.

## Identity binding and retirement

A published `ceph_bug_<id>` spelling is bound to one defect for as long as the
repository is maintained. The catalogue must keep that binding from being
rewritten by a later edit, so reviewers and any future check need to know where
it lives and which edits change it.

### Where the binding and its history live

- The canonical binding is the `tag` and `tracker` pair of that tag's entry in
  [`bug-compatibility-tags.json`](../guides/bug-compatibility-tags.json). The
  v1 entry permits exactly `tag`, `tracker`, `status` and `sources`, and this
  policy adds no identity or alias field to it. The tag spelling is the key; the
  tracker is the one canonical link of the defect it names.
- A retired tag keeps its entry as a tombstone, with `status` `retired` and the
  same `tag` and `tracker`. Its spelling is never deleted or reassigned.
- Alias history is not stored in the entry. A reviewed alias (for example a
  moved or redirected tracker URL for the same defect) is recorded in that
  tag's section under [Registered tags](../guides/bug-compatibility.md#registered-tags), and the
  edit history of both files on the maintained branch is the immutable ledger.
  The prior link is added to that section in the same change that
  replaces the entry's `tracker`.
- Published release tags are never edited to record any of this. A correction
  lands on the maintained branch and ships in a new version.

### Changes to an existing tag

A link edit for the same defect is an alias and follows the procedure above.
Retirement sets the entry's `status` to `retired` and removes the tag from
every source constraint in the same change. A retired entry is never
deleted, its spelling never names another defect, and a retired tag is never
made supported again.

### Checks

`BugTags` in `.github/scripts/test_tests.py` compares the catalogue with the
source:

- every entry has exactly the four fields, an `https` tracker and a spelling
  that is not repeated;
- a supported tag has sources, and each names it in its `//go:build` line;
- no Go file names an unregistered or retired tag in its `//go:build` line;
- the guide describes every registered tag and nothing else;
- `make test` runs each supported tag as the only one that changes a package, and
  the multisite tags in their combinations,
  and `make compile-check` vets all supported tags together;
- `BUG_TAGS` and `ARM64_BUG_TAGS` select only supported tags that do not
  conflict.

Two tags with the same tracker link pass, so the checks do not prove identity.

## Implementation and review checklist

1. Classify each release or capability branch as the
   [policy](#classify-the-difference-first) does. A release-syntax,
   representation or detected-capability branch is ordinary code.
   Before registering a `ceph_bug_<id>` tag for a behavioral defect, document the defect and [why it needs selection](#choosing-what-a-tag-selects).
   Failure on a fixed image is not required.
2. Register a concrete tag in the catalogue with its authoritative bug link,
   ordinary/alternate contract, confirmed image boundaries and selection advice.
   Do not invent an upstream issue number or register this naming template.
3. Verify no-tag and individual-tag selection, independent combinations, clear
   conflict refusal and retained tests. Record compilation separately from
   native compatibility evidence.
4. Retain native evidence for an affected image using the matching path and a
   fixed/unaffected image using the ordinary path. Exercise mismatched selections
   where reproducible and a partial-patch combination where applicable. Keep
   unverified combinations and same-binary mixed-target limits explicit.
5. Identify the selected paths alongside source SHA, actual release/build,
   the image references that ran, platform and attempt/cleanup results. An
   image needs no registry digest to count
   ([image references](module-contracts.md#image-references)). Preserve failed
   attempts; do not infer coverage from a later retry or an unrelated cohort.
6. Review the catalogue, testing instructions, release implications and
   maintenance burden together. Published release tags remain immutable.

Use the existing [testing workflow](testing.md) and
[release process](releasing.md).
