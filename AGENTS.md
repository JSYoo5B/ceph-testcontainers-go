# Agent instructions

## Module contracts

Read [Module contracts](docs/contributing/module-contracts.md) before changing
a fixture. Keep one `Run` entry point per fixture package, preserve its
signature and pass options through the variadic. Keep partial results
available for cleanup. Use the container CLIs without adding client library
or cgo dependencies. Check each public operation against the
[API purpose rules](docs/guides/api-purpose.md) and declare its purpose tags.

## Image references

Use release or role tags. Never record Ceph image digests or local image IDs
in tracked files or require them for admission. Preserve the caller's image
choice. Follow the [image rules](docs/contributing/module-contracts.md#image-references).

## Pull requests (for agents)

Keep related work together so it can be verified in one pass. Use focused
commits and a summary that maps changes to evidence so a reviewer can
follow the decisions. Group by purpose, without a fixed size limit.
Resolve conflicts and verify the resulting head. Follow the
[contributor paths](CONTRIBUTING.md#choose-a-path) and check
[CI classification](docs/contributing/ci.md#documentation-only-changes)
before describing any skipped jobs.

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

Preserve published APIs and documented behavior through the
[deprecation window](docs/contributing/releasing.md#deprecation-and-grace-period).
Follow [branch flow](docs/contributing/git-flow.md) and the
[Ceph compatibility policy](docs/contributing/bug-compatibility.md).

## Release notes

The repository never contains a `CHANGELOG.md`. Do not create, update or
review changelog entries. A pull request does not add release-note
fragments, no-note declarations, compatibility ledgers, migration tables or
upgrade guides. Record intent and validation in the pull request description.
The maintainer writes concise final release notes at release time, from the previous
release and the final source, directly in the GitHub Release (see
[Preparing a release](docs/contributing/releasing.md)).

## Documentation

Follow [Writing documentation](docs/contributing/documentation.md) for
package READMEs, Go examples and the division between guides and Go doc.

Delete local review artifacts, logs and scratch notes once they have been used.

## Privacy review

Before publishing, scan all changed files and public text for private
environment details. Apply the [privacy rules](docs/contributing/module-contracts.md#privacy-review)
to logs, examples and generated artifacts too.

## API catalogues

Never edit catalogues by hand. Regeneration and approval are separate steps.
Follow the [catalogue procedure](docs/contributing/testing.md#package-layout-and-the-export-inventory)
for changes and conflict resolution.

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
