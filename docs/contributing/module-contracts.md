# Module contracts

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
  [API naming](api-naming.md).
- Container settings are testcontainers customizers. Do not build a parallel
  option, lifecycle or cleanup framework next to them.
- An existing exception is not a precedent. When code breaks these rules, fix it;
  do not copy its shape or describe it here as allowed.

## File names in package ceph

Package `ceph` keeps its code in one directory, so a reader finds code by file
name. Name a file after what it holds and give each subject one prefix: `mon_`
for MON code, `mgr_` for MGR code and `observer_` for the reads behind
`Observer`. A test file takes the name of the file it tests.

## API purpose

This is a test tool for services that use Ceph, not a Ceph implementation or
operations library. A public API either builds the fixture state a test needs,
independently of the SUT and the test code, or lets the test check the
resulting state afterwards.

- Every new or changed public function or method ends its doc comment with a
  `//purpose:tag[,tag...]` directive (construction, condition, observation,
  handoff, native, evidence, lifetime, in that order), names the tags in the
  pull request, and passes the "belongs" test of at least one of them in
  [API purpose and purpose tags](../guides/api-purpose.md).
  `TestExportsDeclarePurposeTags` enforces the directive. Purpose tags are not
  build tags and choose no tests.
- Refuse service-operation APIs and conveniences that only repeat what the SUT,
  the test or a native command already does. Performance measurement, tuning
  and large-scale experiments are out of scope.
- The fixture works through the CLIs in its containers. This module, its tests
  included, imports no Ceph or object-storage client library (go-ceph, an S3 or
  Swift SDK) and no cgo. A test that needs a real client to play the SUT goes
  in its own Go module, like `internal/integration/goceph/probe`. See
  [Client dependencies](../concepts/api-purpose.md#client-dependencies);
  `TestModuleRequiresNoClientLibrary` and
  `TestModuleImportsNoClientLibraryOrCgo` enforce it.

## Image references

The consumer chooses an image reference and owns exact-build selection and
replay. This repository is one consumer of the Ceph images, and it names them
by release or role tag (`quay.io/ceph/ceph:v20.2.6`,
`ghcr.io/jsyoo5b/ceph-testcontainers-all:official-20.2.6`) or takes
the reference its caller supplies. The rule covers the library, examples, ordinary and periodic CI, release
tooling and every later addition to them.

- Do not write a Ceph image digest (`@sha256:...`), complete or shortened, a
  registry digest list or a local image ID into source, fixtures, scripts,
  workflows or documentation, and do not add a step that generates one for
  the repository to keep. A recorded result names the tag it ran. A compatible rebuild published under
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
