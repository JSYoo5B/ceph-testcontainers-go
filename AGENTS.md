# Agent instructions

## Testcontainers modules

This repository is a set of Testcontainers for Go modules, and every package
that runs containers keeps the testcontainers-go module conventions. A change
that breaks them is not allowed.

- **One entry point per package: `Run`.** Every package that starts a fixture,
  including the cross-cluster fixtures (`rbd/mirror`, `cephfs/mirror`,
  `rgw/multisite`), has exactly one entry point,
  `Run(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer)`.
  Do not add a second one for the same package (`RunWithImages`,
  `RunTopology`, `RunWithConfig`, a `New`, `Setup` or `Start` constructor, ...),
  and do not rename `Run`. A variant is an option, not a function. Functions
  that act on an existing cluster or fixture (`AddOSD`, `cephfs.Start`,
  `rgw.Start`) are operations, not entry points. A helper container that an
  operation starts (the tcpdump helper of `capture.Start`, the probe container
  of the `ceph/preflight` helper level, the `fault` helpers) is part of that
  operation and does not make its package a fixture package.
- **Never change the `Run` signature.** No positional configuration argument,
  no removed or reordered `img`, no second variadic.
- **`img` is the image the package runs, and it is required.** It is never a
  placeholder: an empty `img` is not "derive it from somewhere else". A fixture
  whose containers need a role image (rbd-aux, cephfs, rgw) takes that image as
  `img`. `ceph.Run` accepts an image set through `ImageOptions`, with `img`
  empty or equal to its essential image. The cluster entry points in `rbd`,
  `cephfs` and `rgw` forward both arguments to `ceph.Run`.
- **All configuration travels through the variadic.** Docker and container
  execution policy is a testcontainers-style `WithX` function. Ceph, service and
  fixture settings are plain values with chainable methods or plain config
  structs, each carried by exactly one grouped option function (`WithClusterConfig`,
  `WithConfig`, ...) whose `Customize` does nothing. Do not add one `WithX`
  function per Ceph setting, and do not give one setting two spellings.
  Customizers that are not options reach the containers the package creates.
- **`Run` returns the partially started value together with its error**, so the
  caller's `testcontainers.CleanupContainer` still terminates it. A module's
  `Container` embeds `testcontainers.Container` (a service package embeds
  `*ceph.Container`). `rgw/multisite` is the one package whose `Run` returns
  no `Container`: its `*Fixture` spans the gateways of several clusters,
  which are containers, and embeds none of them.
- An operation on one resource handle is a method of that handle
  (`volume.Resize(ctx, n)`), not a parent method that takes the handle; see
  [API naming](docs/contributing/api-naming.md).
- Container settings are testcontainers customizers. Do not build a parallel
  option, lifecycle or cleanup framework next to them.
- An existing exception is not a precedent. When code breaks these rules, fix it;
  do not copy its shape or describe it here as allowed.
- Assume the reader knows Testcontainers for Go and Go. Do not explain its basics
  in code comments or documentation.

## API purpose

This is a test tool for services that use Ceph, not a Ceph implementation or
operations library. A public API either builds the fixture state a test needs,
independently of the SUT and the test code, or lets the test check the
resulting state afterwards.

- Every new or changed public function or method ends its doc comment with a
  `//purpose:tag[,tag...]` directive (construction, condition, observation,
  handoff, native, evidence, lifetime, in that order), names the tags in the
  pull request, and passes the "belongs" test of at least one of them in
  [API purpose and purpose tags](docs/guides/api-purpose.md).
  `TestExportsDeclarePurposeTags` enforces the directive. Purpose tags are not
  build or CI scenario tags.
- Refuse service-operation APIs and conveniences that only repeat what the SUT,
  the test or a native command already does. Performance measurement, tuning
  and large-scale experiments are out of scope.
- The fixture works through the CLIs in its containers. This module, its tests
  included, imports no Ceph or object-storage client library (go-ceph, an S3 or
  Swift SDK) and no cgo. A test that needs a real client to play the SUT goes
  in its own Go module, like `internal/integration/goceph/probe`. See
  [Client dependencies](docs/guides/api-purpose.md#client-dependencies);
  `TestModuleRequiresNoClientLibrary` and
  `TestModuleImportsNoClientLibraryOrCgo` enforce it.

## Image references

The consumer chooses an image reference and owns exact-build selection and
replay. This repository is one consumer of the Ceph images, and it names them
by release or role tag (`quay.io/ceph/ceph:v20.2.4`,
`ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all`) or takes
the reference its caller supplies. The rule covers the library, experiment
case defaults and manuals, examples, ordinary and periodic CI, release
tooling and every later addition to them.

- Do not write a Ceph image digest (`@sha256:...`), complete or shortened, a
  registry digest list or a local image ID into source, fixtures, scripts,
  workflows or documentation, and do not add a step that generates one for
  the repository to keep. A recorded result, such as an experiment case's
  native results, names the tag it ran. A compatible rebuild published under
  the same tag needs no change here.
- Do not make a digest a condition: nothing admits, selects an expectation
  for, reconstructs or reports a run by one. A run whose image has no
  registry digest (a tag pulled from a mirror, a local build) is as valid as
  any other, and its verdict comes from the symptom and the prerequisites
  observed on the image that ran.
- A reference a caller supplies, a digest reference included, passes through
  unchanged.
- What a run observed (the image ID Docker reports for a container, the
  digests of a pulled tag) may stay in that run's logs and artifacts as
  evidence of the run. It is never an input to a later one, and no tracked
  file keeps it.
- Checksums of other things (test payloads, tool downloads, source files,
  Git objects) are not image identities and are outside this rule.
  `TestRepositoryKeepsNoCephImageDigest` enforces the first point.

## Pull requests (for agents)

Implement a task as one pull request, even when it has many steps. CI selects checks from the
changed files (a documentation-only change skips the code and runtime jobs by
policy), PR labels (`ci:full` runs every topology, multicluster and recovery batch;
optional batches are requested separately) and `/ci run` comments; see
[docs/contributing/ci.md](docs/contributing/ci.md). Keep related changes together to avoid
repeating the same checks across multiple PRs. Review is done by an agent, so
the size of a pull request is not a review problem. Do not split work to avoid
merge conflicts; resolve conflicts yourself.

## Issue and pull request bodies (for CLI and API authors)

GitHub applies the [issue forms](.github/ISSUE_TEMPLATE/) and the
[pull request template](.github/pull_request_template.md) only to web
submissions. Before creating an issue or a pull request through `gh` or the
API, read the applicable file and compose the body from its fields or
headings, in its order, with each field's label as a heading. Give the issue
the form's `type:` value as its issue type (`gh issue create --type Bug`); the
form's type, not a label, classifies the issue. Setting the type needs push
access to the repository. Without it, omit `--type` and leave the type to the
maintainer, who applies it during triage. The REST API creates the issue and
silently drops a requested `type`. `gh issue create --type` creates the issue
first and sets the type in a second request; when that request fails, the
command exits with an error before printing the issue URL, so look for the
issue it already created before retrying. Write "unknown" for an input
you do not have, "not applicable" for a check that does not apply, and list
unverified cases under the template's heading for them; do not drop a field
or heading. A compatibility experiment or research question keeps the
free-form path and the type rule that [CONTRIBUTING.md](CONTRIBUTING.md)
describes. The forms and the template are the one maintained field list; do
not copy their fields here.

## Release compatibility

Keep published release tags immutable. Preserve public import paths, signatures
and documented behavior within a stable product by default. Retain the old entry
point and its tests when introducing a replacement, and give it a Go
`Deprecated:` notice that starts with `As of vX.Y.Z,`, naming the actual stable
release that ships the deprecation, followed by the replacement. A stable patch
release may introduce the notice while retaining the API and its behavior. The
notice names no removal release or date. The grace period starts when the stable
release containing both the notice and replacement path is published, not at
issue creation, merge or an unreleased version label. A deprecated API may be
removed only in a later stable feature release after both three calendar months
and two later stable feature releases that still ship it. Patches and prereleases
do not count toward those two feature releases, and a patch never removes an API.
After eligibility, remove at once only if it blocks needed work; otherwise retain
it until an eligible stable feature release raises the `go` directive of `go.mod`.
Only the latest published stable line receives routine fixes; a patch on an
earlier line needs the maintainer's approval for that case. Follow the
[stable version and maintained-line policy](docs/contributing/releasing.md)
and the [branch flow](docs/contributing/git-flow.md) for the target of each PR. Use maintained source paths, test names and release
tags when explaining behavior.

For changes to Ceph behavioral bug compatibility, follow the
[compatibility policy](docs/contributing/bug-compatibility.md).

## Release notes

The repository never contains a `CHANGELOG.md`. Do not create, update or
review changelog entries. A pull request does not add release-note
fragments, no-note declarations, compatibility ledgers, migration tables or
upgrade guides. Record intent and validation in the pull request description.
The maintainer writes concise final release notes at release time, from the previous
release and the final source, directly in the GitHub Release (see
[Preparing a release](docs/contributing/releasing.md)).

## Historical documentation

Documentation describes current behavior, current usage and current
operational requirements. Do not add chronology, increment or slice status,
retired designs, abandoned proposals or rename and migration accounting;
Git history, issues and pull requests keep that. A concise warning about a
concrete, easy-to-make mistake (the trap and its consequence) may stay. Delete
local review artifacts, logs and scratch notes once they have been used.

## Privacy review

Before publishing source, documentation, fixtures, commit messages, release notes,
pull requests, issues or GitHub discussions, search for private
execution-environment details. Review matches in context, including hidden CI
files and generated reports. These rules apply to internal code as well as
pull request and issue descriptions, reviews and comments.

- Omit actual personal hostnames, private domains and addresses, account-specific
  filesystem paths, remote-access helpers, checkout locations and private log names.
- When describing paths, use only file paths within this repository or related
  repositories. Do not expose unrelated filesystem locations or unnecessary
  arbitrary paths.
- Software versions, architecture and hardware specifications may remain when they
  explain reproducibility, compatibility or performance. Remove their association
  with an identifiable private host or access path.
- Preserve functional platform strings, synthetic test inputs, public CI runner
  information, general product requirements and public author attribution or image
  namespaces. Do not globally replace operating-system or architecture strings.
- When logs or other diagnostic information must be shown as examples, mask
  information unrelated to the point being demonstrated. Retain only the details
  needed to explain or reproduce that point.

## API catalogues

Public API names are catalogued per package in
`internal/apiinventory/catalogues/<package>/` (`declarations.json`, `members.json`,
`review.json`). Do not edit them by hand and do not look for a global
inventory, count or hash file: none exists. After a public API change run
`go run ./internal/tools/apinaming regenerate <package>` and then, as a
separate deliberate step, `go run ./internal/tools/apinaming approve <package>`.
Regeneration never approves a changed API. After a `git merge` that conflicts in these
files, run `go run ./internal/tools/apinaming resolve`; it rewrites them only when the merge
just composes the rows of two approved parents (see [Testing](docs/contributing/testing.md)).

## Test doubles

Do not use mocks by default. Use a mock only when its substituted behavior and
verification purpose are explicit at the test's reading site and easier to
review than a real implementation or a small fake. Prefer small, explicit
substitutes; do not grow a second implementation of external-system semantics
or hide long expectation scripts behind helpers. Mock/fake success is not
native compatibility evidence. Follow the test-double guidance in
[Testing](docs/contributing/testing.md#test-doubles). A shared double or a
runtime test seam declares its class with a `//testdouble:<class>` directive;
the classes are in the [inventory](docs/contributing/test-double-inventory.md).

## Integration test packages

An integration test goes in the test package of its area:
`internal/integration/rbd`, `internal/integration/cephfs` or
`internal/integration/rgw` for one service, `internal/integration` for the
cluster and everything else. The exception is a cross-build characterization
or an upstream bug reproducer: it is an experiment case with its own package
and `README.md` manual in `internal/integration/experiments/<service>_<case>`
(see [Experiment cases](docs/contributing/testing.md#experiment-cases)).
Ordinary fixture tests and fixture regressions stay in their area's package
even when they run on several releases. A helper stays in its test package while only
that package uses it; when a second package needs it, move it to
`internal/integration/harness`, the non-test package that only test files
import, and export it there. See
[Writing a new integration test](docs/contributing/testing.md#writing-a-new-integration-test).

## Validation

Use [Testing](docs/contributing/testing.md) and the Makefile for commands.
`make check` runs unit tests, race tests, vet and tagged compilation; it does not
prove Docker or native Ceph interoperability. Run substantial checks and Docker
integration on an authorized Linux runner. Use a desktop engine only for an
explicitly required desktop-specific behavior check.

When the same operation fails again after a fix, or a regression is reported
while its test stays green, do not rely on another narrow fix or a clean
rerun. First check whether that test fails for the defect, as
[Checking that a test rejects a wrong result](docs/contributing/testing.md#checking-that-a-test-rejects-a-wrong-result)
describes.

For structural triage, start with the current-head PR comment or Code artifact
described in [Structural review](docs/contributing/structural-review.md). Follow
its source locations rather than recounting methods or diagnostics through broad
scans. Check its scope and snapshot IDs; metrics do not replace design review.

For documentation-only changes, check the diff, privacy candidates and affected
links. For fixture changes, run the affected fixture tests. Match every CI claim
to its exact commit and attempt; skipped, canceled and earlier-commit jobs do not
count as passes of the current commit. Keep implementation, compilation, native
execution and downstream-consumer validation separate.

Image production belongs to `ceph-testcontainers-images`. Verify registry pulls
and Actions publication permissions separately. Module downloads do not prove
image publication or native test success.

## Candidate and patch operations

Qualify feature candidates through a develop-to-main promotion PR. During its
merge window, merge only reviewed blocking corrections to develop; each new
head starts full qualification through the promotion PR's synchronize event.
Do not create or advance release branches or open release-target synchronization
PRs. Defer unrelated changes and nonblocking CI fixes until publication.

Published-line patches use support/X.Y from the latest published tag or its
maintenance tip, with only the relevant correction carried from develop. Do
not merge whole develop into a patch. Earlier-line patches still need explicit
approval; do not create new support lines before a patch is needed. Existing
maintenance branches use support/X.Y; do not retain duplicate release/X.Y
refs. Follow the registration and evidence commands in
[Branch flow](docs/contributing/git-flow.md); candidate corrections do not
change rules or require a bypass.
