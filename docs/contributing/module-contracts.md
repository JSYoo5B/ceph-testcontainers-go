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
  Raw testcontainers customizers reach only the containers that the Go doc of
  each `Run` names. `ceph.Run` passes them to the first MON alone (see
  [Run](configuration-composition.md#run)). `rbd/mirror`, `cephfs/mirror` and
  `rgw/multisite` pass them to every daemon or gateway.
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


## API purpose

A public API must serve a test of a service that uses Ceph. The
[fixture responsibilities](../concepts/api-purpose.md) define that boundary and the
purpose tags. The rules for adding and tagging an API are below.

- The fixture works through the CLIs in its containers. This module, its tests
  included, imports no Ceph or object-storage client library (go-ceph, an S3 or
  Swift SDK) and no cgo. A test that needs a real client to play the SUT goes
  in its own Go module, like `internal/integration/goceph/probe`. See
  [Client dependencies](../concepts/api-purpose.md#client-dependencies);
  `TestModuleRequiresNoClientLibrary` and
  `TestModuleImportsNoClientLibraryOrCgo` enforce it.

### Adding or changing an API

A new or changed public function or method states its purpose tags in its
`//purpose:` directive and in the pull request. It must pass the "belongs" test
of at least one of its tags. A proposal that passes none, such as a
service-operation API or a convenience that only repeats what the SUT, the test
or a `native` API already does, is refused. An existing API that passes none
is deprecated and later removed under the
[compatibility policy](releasing.md#deprecation-and-grace-period),
unless one of the rules in [Judging borderline APIs](#judging-borderline-apis) applies; the reason then
goes in that API's doc comment. A released API is never removed without that
deprecation.

### Judging borderline APIs

These rules decide the cases that the [tag tests](../concepts/api-purpose.md#purpose-tags) alone leave open. The reason a
particular API is kept belongs in that API's own doc comment, not here.

- A method that only forwards to another public API, or a shortcut that works
  for one configuration only, is refused; keep the one general form.
- A check that only another package of this module needs is internal (a hook
  under `internal/`), not public API.
- An observation of internal state is acceptable when a test needs it to tell
  apart two outcomes it must judge.
- An operation that looks operational (backup and restore, schedules, period
  pulls) belongs when it seeds a precondition, performs a condition step, or
  reads back what the SUT wrote, and only with the restrictions a fixture
  needs.
- Two near-identical waits or reads may both exist only when their acceptance
  conditions differ, and each one's doc comment states the difference.
- A pure evaluation of a captured observation against a condition the test
  states, with an explanation of each mismatch, goes in the `expect` package
  of the Ceph service the observation belongs to: `ceph/expect` for
  `ceph.OSDState`, `cephfs/expect` for `cephfs.FilesystemStatus` and `mirror.DirectoryAssignments`
  as well as session, snapshot schedule and subtree observations,
  `rbd/expect` for `mirror.ImageStatus`, `rgw/expect` for
  `rgw.UserUsage`, `rgw.BucketStats`, `multisite.SyncStatus` and
  `notification.QueueSnapshot`. A service has one `expect` package,
  so its extensions (such as `rbd/mirror`) do not get their own; the
  evaluation names say which extension they read (`MirrorImage`), and an
  `expect` package exists only once the service has an evaluation. The
  dependency runs from `<service>/expect` to the service and its extensions,
  never back, and no central package imports every service. The observation type, its query,
  its readiness wait and its Watch stay with the service. An evaluation has
  one `Evaluate` that does no I/O, wait or retry and needs no `testing.T`. An
  invalid expectation is `ErrInvalidRequest`, and a malformed observation is
  an error, not a mismatch. A new evaluation needs a repeated condition in
  real tests that it states exactly; polling, retries and assertion helpers
  stay with the test.
- [Packet capture](../guides/capture.md#checking-one-segment) observes one bridge endpoint independently of the Ceph service.
  `capture` collects and settles the session and owns `capture.Report`.
  `capture/expect` depends on `capture` and checks selected evidence from one report with `Segment.Evaluate` (`evidence`).
  It neither reads the file nor interprets packets.
  The caller controls the workload, accounts for gaps across restarts and judges the service.

### Tagging an API

Each exported function, and each exported method of an exported type, ends its
doc comment with one directive:

```go
// AddOSD registers, formats and starts a new OSD ...
//
//purpose:construction,condition
func (c *Container) AddOSD(ctx context.Context, opts ...OSDOptions) (*OSDContainer, error)
```

- Write `//purpose:` with no space after `//`, then the tags in lowercase,
  separated by commas without spaces, in the order of the [table of tags](../concepts/api-purpose.md#purpose-tags)
  (construction, condition, observation, handoff, native, evidence,
  lifetime).
- go doc and pkg.go.dev do not show directive lines, and gofmt keeps a
  directive at the end of the doc comment, so the tag does not change the
  rendered documentation.
- Methods whose contract is an interface they implement carry no directive:
  `String`, `GoString`, `Format`, `Error`, `Unwrap`, `Is`, `As`, and
  `Customize`, which makes an option carrier a
  `testcontainers.ContainerCustomizer`.

`TestExportsDeclarePurposeTags` in `internal/apiinventory` enforces this: one
directive per exported function or method in scope, as the last doc line, with
known tags, each once, in that order, and no purpose directive anywhere else.
Because the tag sits with its declaration, two changes to different APIs never
edit the same line.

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
