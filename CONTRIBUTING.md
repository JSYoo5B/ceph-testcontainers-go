# Contributing

This repository holds Testcontainers for Go modules that start disposable Ceph
clusters for integration tests of services that use Ceph. This page is the
short path from a problem or an idea to a change that a reviewer can verify.
The detailed commands and policies live in the guides it links to.

## Choose a path

Start with the [first local check](#first-checks-without-docker) for code changes.
Use the [contributor guides](docs/contributing/README.md) for detailed procedures.

| Task | Next step | What to verify |
| --- | --- | --- |
| Edit documentation | [Choose the page](docs/contributing/documentation.md) and check the [CI path classification](docs/contributing/ci.md#documentation-only-changes). | Review the diff and rendered links, including links into moved sections. A Markdown file can still be test input. |
| Change a public API | Check [module contracts](docs/contributing/module-contracts.md), [purpose](docs/contributing/module-contracts.md#api-purpose) and [naming](docs/contributing/api-naming.md). | For a replacement, follow the [grace period](docs/contributing/releasing.md#deprecation-and-grace-period). [Regenerate and approve](docs/contributing/testing.md#package-layout-and-the-export-inventory) the catalogue separately. |
| Add an integration test | [Choose the package and file name](docs/contributing/testing.md#writing-a-new-integration-test), then [run the test the way CI does](docs/contributing/testing.md#the-way-ci-runs-it). | Compilation checks the build. Confirm that the intended test ran and inspect cleanup. |
| Diagnose a failed CI run | [Find the failed test](docs/contributing/ci.md#reading-a-failing-run) and inspect the [failure archive](docs/contributing/ci.md#failure-archives). | Match the commit and attempt, then check test results and cleanup separately. |

A local run qualifies only the behavior it exercised. For a release, follow
the [candidate checklist](docs/contributing/releasing.md#candidate-checklist).

## Opening an issue

Every issue has one of three GitHub issue types. Each form on the
[new issue page](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/new/choose)
sets its type.

| Type | For | Form |
| --- | --- | --- |
| `Bug` | A fixture, API, test, CI or documentation problem: behavior that differs from what is expected or documented. | [Bug report](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/new?template=bug_report.yml) |
| `Feature` | A capability the fixtures do not have yet: a new API, option or image role. | [Feature request](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/new?template=feature_request.yml) |
| `Task` | Work that is neither: documentation, refactoring, CI maintenance, an audit. | [Task](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/new?template=task.yml) |

The bug report form asks for the module version, the Ceph release and image,
the platform, the network mode, a minimal reproduction as Go test code or
commands, and the expected and actual results. Answer "unknown" or "not
applicable" when a detail does not apply; do not guess. A CI problem names the
workflow run, attempt and job instead of the platform, and gives the commands
that reproduce it when there are any. A documentation problem names the page
and the branch or commit instead of the module version, answers "not
applicable" for the runtime details, and shows the wrong passage and why it is
wrong instead of a reproduction. Redact hostnames, private addresses,
account paths and credentials from logs before pasting them, and keep only the
lines that show the problem.

For a fixture compatibility question that does not fit a form, choose "Blank issue" on the new issue page.
Describe the fixture operation, the expected result, the trigger, the controls and the releases compared.
A blank issue has no type.
The maintainer assigns `Bug` for a suspected defect and `Task` otherwise.
Reproducing upstream defects or characterizing native Ceph behavior is outside the scope of this repository.
See [what a fixture test verifies](docs/contributing/testing.md#what-a-fixture-test-verifies).

Labels classify the area (`area:*`) and the kind of work (`documentation`,
`testing`, `research`, ...). There is no bug label for issues: the `Bug` type
marks them, and `bugfix` marks the pull requests that correct them.

## Proposing a change

Open or find an issue first for anything beyond a small fix, so the scope and
the acceptance can be agreed before the work. A pull request follows the
[pull request template](.github/pull_request_template.md): what changes for a
consumer of the modules, how it was verified, and what was not. It links the
issue with `Closes #N` only when the pull request completes it and with
`Refs #N` otherwise; GitHub closes an issue for any closing keyword next to
its number, a negated sentence included.

Use the repository default, `develop`, for features, fixes and CI changes, including a fix
for a line under stabilization. Published-line patches target `support/X.Y`,
from its published tag or maintenance tip, excluding unrelated develop changes.
Only the latest stable line receives routine patches; an older-line patch
needs approval for that case. See the [branch flow](docs/contributing/git-flow.md). Public API changes follow the
[stable version and deprecation policy](docs/contributing/releasing.md#stable-versions-and-public-apis).
When replacing an API, ship and test both entry points and name the replacement
in the old entry point's Go `Deprecated:` notice.

The maintainer works through pull requests too. With one maintainer, GitHub
cannot count an approval from the author. Branch rules therefore require a
PR and passing checks with zero required approvals. Record the review and
its disposition against the current head in a PR review comment before
merging. GitHub does not enforce that comment through the approval count.

For documentation changes, see [Writing documentation](docs/contributing/documentation.md)
to choose the right page and check examples and links.

Before publishing any change, review the
[privacy guidance](docs/contributing/module-contracts.md#privacy-review).

## First checks, without Docker

With Go, make, a C toolchain for the race detector and Python 3 installed:

```sh
make check   # unit tests, race detector, vet and compile checks
```

Before pushing, run `make pre-push` with the
[local prerequisites](docs/contributing/testing.md#prerequisites).
It includes `make check`, lint, the Python
suites and actionlint. See [Local checks without Docker](docs/contributing/testing.md#local-checks-without-docker)
to rerun one stage or run additional checks for your change. For public API
changes, regenerate and approve the catalogue separately and run the naming
check.

These checks do not show that a fixture works against a real Ceph cluster.

## When native evidence is needed

A change to what a fixture does to a cluster, or to what it observes, needs an
integration run against the native daemons: the affected tests on a Linux
Docker engine, with the release and the role image layout CI uses for them.
A documentation-only change, or a change covered entirely by unit tests of
pure code, does not. Report fake or unit results separately from native ones,
and name the release, image and network mode of every native run.

- [Testing](docs/contributing/testing.md): running one test or a selection as CI does,
  choosing images, and writing a new integration test.
- [What "done" means for a feature](docs/contributing/testing.md#what-done-means-for-a-feature):
  the evidence a fixture feature needs before its issue closes.
- [CI](docs/contributing/ci.md): what the workflows run on a pull request and
  how to read a failure.
