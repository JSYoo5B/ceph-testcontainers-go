# Continuous integration

This page explains what GitHub Actions runs for a change, how to ask for more
and how to investigate a failure. How to run the same tests on your machine is
described in [Testing](testing.md).

## Overview

Tests are found by file name and chosen by topic or test name. One script,
`.github/scripts/tests.py`, does both, in CI and on your machine:

1. A workflow decides which tests to run, on which Ceph release.
2. `tests.py plan` makes one job of each topic, such as `rgw sync`.
3. Each job runs `tests.py job`, which pulls the images, runs `go test` and
   reports what failed. It pulls the Ceph role images, Ryuk, the netem helper
   and the [external images](testing.md#images-other-than-the-ceph-roles) that
   the tests of the job declare, each with up to four attempts.

| Workflow | File | Runs |
| --- | --- | --- |
| Code checks | `code.yml` | Everything that starts no Ceph, for every pull request. Weekly, the vulnerability scan, the newest Go and the go-ceph programs |
| Tests | `tests.yml` | Integration tests for every pull request, a weekly ARM64 sample, and any selection by hand |
| CI command | `ci-command.yml` | Tests that a `/ci` comment names |
| Periodic | `periodic.yml` | A few hours a day: failures again, the supported releases, the patches that ran least, and manual tests |
| Structural review | `structural-*.yml` | A report on code structure that blocks nothing |

None of these workflows runs after a merge. The pull request has tested the
commit that it merges, and Periodic finds what appears later. Only GitHub's own
CodeQL and dependency scans, which have no file here, also look at `develop`.

## What a pull request runs

To see what your branch would run, and which changed file caused it:

```sh
python3 .github/scripts/tests.py list --changed origin/develop
```

A pull request to `develop` uses the first of the
[supported releases](#supported-releases) and the default
[network mode](#network-modes) of each test. The changed paths decide:

| Changed path | Tests |
| --- | --- |
| Any code | Smoke: one short test per product |
| A Go file of an internal package, or a test file, such as a helper or the harness | Also every test that uses one of its declarations |
| A Go file of a public package | Also every test of its area (`rgw`, `rbd`, `cephfs`, or `cluster` for the rest), and the tests elsewhere that use it |
| A Go file that more than half of all tests use, such as `ceph/pool.go` | Also every test of its area, and no more |
| A file that a Go file embeds, such as a script or test data | What that Go file runs |
| A program that a test builds from its directory (`BUILT_BY` in `path_groups.py`), such as the AWS SDK probe | Also the tests that build it |
| `go.mod`, `go.sum` and any file that no other row names | Also every test of its area |
| Workflows, scripts, internal tools, the `Makefile`, API catalogues, documentation data, configuration examples and schemas, `walkthrough`, unit tests | Only smoke |

`internal/tools/testusers` finds the users. It type-checks the module with its
tests, for the ordinary build and for the one with every `ceph_bug_*` tag, and
follows what each test names. It does not see what is reached only through a
string, such as a directory given to `go build`, so list such a program in
`BUILT_BY`. If a changed branch does not compile, the plan follows file names instead,
says so, and shows the errors: `foo_helpers_test.go` then runs the tests
beside it that start with `foo`, and other code runs its area.

A deleted Go file adds nothing if another Go file of its package changed, and
runs its area otherwise.

Tests of two clusters are slow, so each has `MultiCluster` in its name, and a
change of a public package runs them only when its path names replication or the
faults between two sites. The `cluster` area also leaves out the upgrade tests,
which are [tests of two releases](#tests-of-two-releases). A change of an
internal package or a test file leaves out nothing.

Manual tests never run in a pull request. `list --changed` and the summary of
the job Plan name those that use a changed file, with the
[`/ci run`](#asking-for-more-tests) comment that runs them, and the slow tests
that were left out. If a change can break something else, ask for that too.

Pull requests to `main` and `support/*` run every test in every network mode on
every supported release (see [Release pull requests](#release-pull-requests)).

A new push cancels the runs of the previous commit.

### Documentation-only changes

A pull request to `develop` that changes only `*.md` files and `LICENSE` runs
Unit tests and CI scripts, which read some documents and check
[their links](documentation.md#reviewing-a-change), and no integration test.
The other required checks report success without doing any work.

## Asking for more tests

Write a comment on the pull request. Collaborators can use these commands, one
per line, starting in the first column. Indented lines, quotes and text inside
backtick or tilde fences are examples and do not run.

```text
/ci run rgw                       run it; the result is only information
/ci require TestKRBD* on 18.2.8   run it, and block the merge until it passes
/ci retry rgw                     run it again on the newest commit
/ci retry                         run every required one that has not passed
/ci drop rgw                      stop requiring it
/ci run TestCephFSStandbyFromAnotherImage on 19.2.8+20.2.6
```

- A selection is `smoke`, `all`, the first word of a [topic](#reading-a-failing-run)
  such as `rgw` or `osd`, `cluster` for everything outside `rgw`, `rbd` and
  `cephfs`, a test name or a name pattern.
  Patterns also reach manual tests, such as those that need kernel modules,
  and those that Periodic leaves out.
- `on` takes any published Ceph patch, several of them, or `all` for the
  supported releases and their pairs. Without it the default release runs.
- [Tests of two releases](#tests-of-two-releases) run only on a pair such as
  `19.2.8+20.2.6`, the older release first. A selection without a test for the
  named release or pair is refused, and the reply lists the pairs that have one.
  `all` includes every pair that the chosen tests name, also those with a fixed patch.
- Tests with a [fixed release](#tests-with-a-fixed-release) run only there. Naming
  them alone on another release is refused, with the right release in the reply. A
  wider selection includes them. They run once for the whole comment, and every
  selection that includes them waits for their result.
- A mistake in any command rejects the whole comment, with the reason in a
  reply. Every item you drop must be required at that point, including its
  release. You can still drop an item after its test has been deleted.
- Each selection and release has its own commit status that links to its run:
  `ci run: rgw on 20.2.6`, or `ci require: rgw on 20.2.6` if it is required.
  The first never changes the second. `rgw on all` is one selection with one
  status, which waits for the jobs of every release and pair. Retry and drop it
  as `rgw on all`.
- If a later commit leaves a required selection without a test, `/ci retry` is
  refused and the gate stays closed until you drop that selection.
- Pull requests from forks get no `/ci` run.

The status `Required requested CI` is part of the branch rules. It passes when
nothing is required or when everything required has passed on the newest
commit. Every job planned for each required item must appear and pass. A
missing, failed, cancelled, skipped or unfinished job keeps the gate closed.
If a selection ran several times on that commit, the run that started last
decides, even when an earlier one ends after it.
A new push cancels the `/ci` runs of earlier commits and keeps the
requirements, so use `/ci retry` when the change is ready.

GitHub keeps this status on the commit. Open pull requests with the same newest
commit therefore share it, and each waits for what any of them requires.

The gate reads the comments in order. A drop counts only after the Actions
bot accepts the whole comment with an eyes reaction. Wait for that reaction
before relying on a change to the gate.

Delete a command comment and post a new one to correct it. Edits and deletions
recompute the gate without starting tests. An edited command, even one edited
out of an accepted comment, leaves the gate at `error` until you delete the
comment. Hiding it does not change the text. Deleting a drop can restore a
requirement. If the gate cannot be evaluated, the workflow tries to replace
the previous status with `error`. Re-run the failed job to evaluate it again.

## Reading a failing run

The name of a job says what it ran:

```text
Tests / 20.2.6 / rgw sync
Tests / 20.2.6 / osd storage
```

These are tests on Ceph 20.2.6. The last part is the topic, which is where the
files are: `rgw/sync_*` for the first and `osd_storage_*` for the second, under
`internal/integration`.

Open the failed job. Its annotation names the test, and the job summary shows
the end of the test's output and the command that runs it again:

```sh
python3 .github/scripts/tests.py run TestRGWS3 --release 19.2.8
```

| Message | Meaning |
| --- | --- |
| `TestX failed` | Go reported a failure. Check the first error to see how far setup got. |
| `TestX failed during Ryuk startup` | The failed test reported a Testcontainers reaper startup error. Check the output before attributing the failure to a Ceph assertion. |
| `TestX did not finish` | The process ended first: a panic, a timeout or a cancelled job. |
| `left behind: container ...` | The tests passed, but something was still there a minute later. |
| `skipped TestX: ...` | The runner lacks something, such as a kernel module. |
| `Image preparation failed, go test did not run` | Check the image reference and the preparation log. A `cannot pull` error names every image for which all four attempts failed. |

Run a failed job again only to learn whether the failure repeats. A test that
passes on the second attempt is flaky and needs an issue.

### Failure archives

Each job saves an artifact with its own name, such as `20.2.6 rgw sync`.
It holds `results.json` with the result and time of every test, and the [classification](#expected-failures) that Discovery adds.
If image preparation stops the job, `results.json` contains a `preparation_error` and an empty `results` object so Periodic counts no tests as run.
A failed test that archives its cluster (`finalize.TerminateOnCleanup` with `Archive`) also leaves
its files in a directory below `_artifacts/`.
Use the manifest's test and execution identity to identify it.
An ordinary snapshot includes diagnostics and crash metadata when available.
A [first failure in termination](../guides/ceph-operations.md#the-failure-archive) leaves only a final, incomplete manifest.
A storage failure can leave no manifest.
Runner loss or cancellation can prevent collection or upload.

The job passes `-artifacts` for local retention.
Confirm delivery by downloading the artifact of the intended job and attempt.
Run `python3 .github/scripts/archive_audit.py DIRECTORY` on the directory containing each manifest.
Check `evidence_complete` separately from `termination_failed` and `cleanup_failed`.
For the deliberately failing manual test selected alone, run `python3 .github/scripts/failed_archive_proof.py JOB` on the download containing `results.json` and `_artifacts`.
It checks both controlled failures and their retained reports.
Neither command establishes source provenance, changes the failed verdict or proves that Docker resources were removed.
Check the job output and the engine separately for leftovers.

## Releases, images and network modes

### Supported releases

`RELEASES` in `tests.py` lists the supported releases, the default first.

To move to a new patch, follow this list in order, in one pull request.

1. Run [Discovery](#discovery) on the patch. It shows whether its images are published and which tests fail on it.
2. Change `RELEASES`.
3. Run `python3 -m unittest discover -s .github/scripts -p test_release_defaults.py`.
   It names every default that is left behind, with its file and line. Change them all.
4. Timing profiles: admit the patch on the branch, run the tests, then decide before the merge.
   `go test ./internal/qualified` names each profile without a record for the patch and the tests that qualify it.
   First add the patch to `Accepted` in `internal/qualified/timing.go` as a candidate, because a patch without an entry makes these tests skip.
   Run the tests on exactly this patch with `tests.py run <tests> --release <patch>` or `/ci run <tests> on <patch>`, and link the run in the pull request.
   Check in its log that every named test passed and none was skipped as not applicable.
   Keep the entry only after that. If the profile does not work, move the patch to `Refused` with the measured reason.
   Give the same result in the [table in the guide](../guides/daemon-timing.md#rechecking-a-profile).
   Keep the older patches. Another patch of the same line is no evidence.
5. Preflight resource tables: measure or decide first.
   In `internal/qualified/sizing.go`, add the patch to `measured` after a [measurement](../guides/ceph-preflight.md#measurement-limits), to `reused` with the decision to use the numbers of a measured patch of its line, or to `Unsized` with a reason.
   The default release needs an estimate, because the compiled example uses it.
   Name it in the [introduction of the estimators](../guides/ceph-preflight.md#estimate-memory-and-disk).
   The same `go test` checks both.
6. [Tests of two releases](#tests-of-two-releases): change nothing in them, because their pairs move with `RELEASES`.
   Run them on the new pairs, for example with `/ci run all on <older>+<newer>`.
   The patches that stay, such as 20.2.3 and 18.2.8, are listed with their files in `FixedPatches` of `test_release_defaults.py`.
7. Messenger reference (`internal/integration/testdata/messenger_reference.json`): leave it.
   It describes one Ceph commit, and its evidence tests run on that patch. It moves only when it is [regenerated](testing.md#messenger-coverage-manifest).
8. Captured command output and logs (`testdata/observations`, constants in `*_fixture_test.go` and unit tests): leave them.
   They are what that patch printed. Capture new output only when the format changed.
   The patches in unit tests of release differences stay for the same reason.
9. `go test ./internal/qualified` and `make python` must pass.

A new major release also needs a row in the [release table](testing.md#release-differences)
and in the [supported releases](../guides/releases-and-images.md#supported-releases).

`test_release_defaults.py` tells a default from an observation by where it stands.
An image reference in code that a reader copies is a default and must name `RELEASES[0]`: in Go test files with an `Example` function, in walkthroughs, in example code of a Go comment and in code blocks of Markdown pages.
A patch or an image in prose, in an ordinary comment or in test data is an observation and stays.
Write an observation as prose, so that the next move does not rewrite it.
Only the guide to releases can show another release in code. If that is a supported line, it must name its supported patch.

Any other patch that ceph-testcontainers-images has published can be named in a
command or a manual run, and Periodic visits all of them. The registry's tags
are the catalogue; this repository keeps none.

CI runs the role images `ceph-testcontainers-<role>:official-<release>`. With
`--source upstream` it runs `quay.io/ceph/ceph:v<release>` for every role.
Each job prints and checks the version that each role image reports.

A test whose subject is missing from older patches starts with
`harness.NeedsCeph`, which names the first patch that has it.

### Tests with a fixed release

`FIXED` in `tests.py` lists the tests that start one Ceph image whatever the job
says, with its release and source. They are controls for a Ceph without some
feature, now the key type option that 20.2.3 lacks. Every plan runs each of them
once, in a group of its own such as `20.2.3 upstream`, however many releases it
covers, and Periodic counts them in that cell only.

### Tests of two releases

A test that runs an older and a newer release together, such as an upgrade, names
its release lines in the source ([how to write one](testing.md#tests-of-two-releases)).
`tests.py` reads them there and takes the patches from `RELEASES`, so nothing else
lists the pairs. A pair is written `19.2.8+20.2.6`, the older release first, and can
join releases that are at most two apart, the widest upgrade Ceph accepts.

Such a test runs in the jobs of its pairs and in no other job, and these jobs run no
other test. The job pulls the images of both releases, from the source it was asked
for, checks the release that each role image reports, and builds with the [tags](#bug-compatibility-selection) of both.
In it the only accepted skip is that of a network mode.

| Run | Pairs |
| --- | --- |
| Pull request to `develop` | Every pair of a test that uses a changed internal package or test file, and of the tests of two releases in a changed area other than `cluster`. Smoke has none |
| Release pull request | Every pair once, in every network mode of the test |
| Periodic | Each pair and image source is a cell. Its results count for no single release |
| By hand, `/ci` and `tests.py` | The pairs you name, or all with `all`. `tests.py` and the workflow Tests also run every pair of the chosen tests when you name no release |

### Network modes

A test that can run on the Docker bridge and on the host network declares the
modes with `harness.NetworkModes`, its default first, and runs one subtest per
mode:

```go
for _, mode := range harness.NetworkModes(t, "host", "bridge") {
	host, name := mode.Host, mode.Name
	t.Run(name, func(t *testing.T) { /* ceph.WithHostNetwork() when host */ })
}
```

The default is `host` for the RADOS products (`ceph`, `rbd`, `cephfs`), whose
native clients must reach the advertised daemon addresses, and `bridge` for
RGW. A test that uses a bridge-only feature declares `bridge` alone.

Pull requests to `develop` and `/ci` runs use the default mode
(`CEPH_TEST_NETWORK=default`). Periodic and release pull requests run every
mode.

### Bug compatibility selection

For each release, `tests.py` builds the tests with the tags in `BUG_TAGS`, if any.
On an arm64 runner it adds those in `ARM64_BUG_TAGS`, for defects that only the arm64 images carry.
The weekly ARM64 run includes one RBD mirror test on 20.2.1, which needs such a build.
For `/ci`, the default branch plans jobs with release numbers.
The runner checks out the accepted pull request commit and applies that commit's tag selection when it invokes `go test`.
See [Choosing tags for your build](../guides/bug-compatibility.md#choosing-tags-for-your-build) for the affected images and build commands.
No other build tag chooses code or tests.
A failing test still fails its job, including a [Periodic](#periodic-runs) cell for a historical patch with a known upstream defect.
Only Discovery tells [expected failures](#expected-failures) apart.

## Discovery

To check one Ceph patch in the background, run **Tests** by hand with **Discovery** enabled.
Choose one published patch, an image source and a runner.
Set **Discovery runner limit** to an integer from 1 to 10 (default 10).
The plan rejects an invalid limit before any test jobs start.
Discovery overrides the test and network selections to run every automatic test in each of its declared modes.
This example checks the role images on an older patch using at most four runners at once.

```sh
gh workflow run tests.yml --ref develop -f discovery=true -f discovery_limit=4 \
  -f release=18.2.8 -f source=pruned -f runner=ubuntu-24.04
```

Only one Discovery run can be active across all branches and runner limits.
A new request leaves the active run alone and replaces any pending Discovery request.
Submit the next patch after the current run finishes.
Other Tests runs keep their limit of 32 and their own concurrency groups.

### Expected failures

`expected_failures.py` lists failures that a release is known to have, each with
its issue. Discovery runs these tests like all others and then compares a failure
with the list. It must match the patch, the test, its network mode and every
piece of evidence in the output, and the test may have logged nothing that the
entry does not know. Every package of the job must also have reported its end.
A test that runs each network mode as a subtest gets one class for each mode.
The job passes only if the list explains every mode that failed.
A failure that occurs only in some runs is marked `intermittent`. Its test may also pass, and Discovery does not report that pass.

| Class | Meaning | Job |
| --- | --- | --- |
| `expected failure` (XFAIL) | The documented failure. The summary links the issue and says which later checks of the test did not run. | Passes if nothing else failed |
| `unexpected pass` (XPASS) | A listed test passed, and its failure is not marked `intermittent`. Review the entry. | Passes, with a warning |
| `other failure`, `no result` | One mode of a listed test failed differently or is missing, while another mode was recognised. | Fails |
| none | Any other failure, a test that did not finish, a cleanup error or something left behind. | Fails |

`results.json` keeps the raw `result` beside the classification, and the log
keeps the output. Pull requests, releases, `/ci` and Periodic do not use the list.
To add an entry, take the patterns from the log of a real failure and add a test
that refuses a similar failure with another cause.

## Periodic runs

Periodic runs 18 jobs a day, one after another, so it uses one runner at a
time. One of them takes [manual tests](#manual-tests-in-periodic). The others
cover every published patch, from both image sources, and every
automatic test. A cell is one patch, or one [pair of releases](#tests-of-two-releases),
from one image source. A day is far too short
for all of them, so its jobs are planned in this order:

| Jobs a day | Cells | Tests |
| --- | --- | --- |
| At most 2 | Those with a test whose last result there is a failure or that did not finish | These tests, the one that waited longest first, until they pass |
| 11 | The supported releases and their pairs | Those that ran least |
| The others, 4 to 6 | Every patch | Those that ran least |
| 1 | The supported releases, with the role images | Manual tests only, those that ran least |

In the second and third group the cell whose tests have the fewest runs on average comes
first, so a pair with few tests takes no more than its share. In a cell, the
tests with the fewest runs there come first, then those with the fewest runs
anywhere, until 20 minutes of tests are planned. The remaining ties are broken by
a shuffle that depends on the date. New patches and tests have run zero times, so
they come first in their group by themselves. A repeated failure that leaves time
in its job shares it with other tests of its cell.

With 415 tests of 138 seconds on average, one round of the six supported cells
takes about four weeks. One round of the other 66 cells takes 18 to 26 months, so
treat their results as samples and use [Discovery](#discovery) to check a whole patch.
When there are more failures than two jobs can hold, they take turns.

The branch `scenario-history` holds the counts in `periodic.json` and
[the same numbers as a table](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/scenario-history/README.md).
Do not delete the branch. The page and the summary of the run list new failures
apart from tests that failed before, each with the day of its first failure. A run
fails for both, so read the list. A new failure needs an issue; Periodic opens none.

Running failed jobs again replaces their results. A test counts once for each
workflow run, whatever the number of attempts. If a newer run has reached the same
test meanwhile, the result of the newer run stays.

### Manual tests in Periodic

[Manual tests](testing.md#manual-tests) have a job of their own each day,
because some of them stress the kernel or the memory of the runner. One round on
the three supported releases takes at most three weeks. A failure gets no second
turn before the others, so that one that lasts cannot hold up the rest. The
section Manual tests of the table shows the last run and the last result of each.

`NOT_PERIODIC` in `tests.py` lists the manual tests that never run here, each
with its reason: one that fails on purpose, measurements, and those that need
something that no job prepares. `/ci run` reaches them by name.

## Release pull requests

Only `develop` of this repository can be promoted to `main`. A different head
branch or repository fails Plan and therefore `Release tests`. Patch branches
can still target `support/*`.

A promotion or patch pull request runs every automatic test on every
supported release in every network mode, about 205 jobs. About 15 of them run the
[tests of two releases](#tests-of-two-releases). The tests with a
[fixed release](#tests-with-a-fixed-release) run once. Its required check is
`Release tests` instead of `Integration tests`, so the smaller run of a pull
request to `develop` with the same commit cannot satisfy it.

After the merge nothing runs again. `git_flow.py evidence` proves that this pull
request tested the tree of the merge, with every job of every release (see
[Publish the checked commit](git-flow.md#publish-the-checked-commit)).

To rehearse, run the workflow Tests by hand with `all`, release `all` and every
network mode. `all` includes the pairs.

## Code checks

The local commands are in
[Local checks without Docker](testing.md#local-checks-without-docker).

| Job | Runs |
| --- | --- |
| Unit tests | `make test` |
| Race detector | `make race` |
| Lint | `make vet`, `make compile-check` and the three steps of `make lint`: golangci-lint with the tests, `make lint-product`, which runs `unused` without the tests to find declarations of product code that only tests use, and `make lint-format`, which checks the format and the import groups of every Go file |
| CI scripts | `make python`, with the check of the Markdown links, `make container-scripts` and `make actionlint` |
| go-ceph programs | `make goceph-vet`: compiles the walkthroughs and the probe that use go-ceph with the client libraries of the default release, if the change can affect them, and weekly |
| Vulnerabilities (latest patch of oldest Go), (latest Go) | `make vulncheck` with both Go releases |
| Newest Go | `make vet` and the unit tests with the latest Go, weekly and by hand |

Two Go releases matter: the oldest supported one, which `go.mod` names, and the
latest stable one. CI always takes the latest patch of each.

| Checks | Go |
| --- | --- |
| Unit tests, race detector, lint, compile checks, CI scripts and every integration test | 1.26.x, the default of the `setup-go` action |
| Vulnerability scan | 1.26.x and 1.27.x |
| Newest Go | 1.27.x |
| go-ceph programs | the `golang:1.26` image |

No job uses 1.26.0 itself. For a new Go release, change the version of `latest Go`
and of Newest Go in `code.yml` together; `test_workflows.py` compares them.

golangci-lint is the release that the `golangci-lint` action pins by version and
archive SHA-256. To move to another one, change both there, and the version in the
Makefile comment and in `internal/tools/lintcalibration`; tests check that they agree.

### Vulnerability check

`make vulncheck` scans the module and its tests with govulncheck for the
supported platforms and the tests of the `walkthrough` module that build without cgo for the host.
It scans the two nested probe modules and the imports of all tests in the `walkthrough` module, go-ceph included, by their requirements only. `check_vulns.py` decides the result, because govulncheck's JSON mode
exits 0 on findings: a vulnerable symbol or package that the code reaches
fails, one only in a required module is listed, and an incomplete stream fails.

Standard-library findings depend on the toolchain, so the job runs with two Go
releases and always takes their latest patch. A weekly run catches new
advisories without a source change. Dependabot targets `develop` for updates.
Its security alerts on the default branch also need the
[maintained-line patch procedure](releasing.md#maintained-line-and-patches).

## Changing the workflows

`test_workflows.py` checks the rules that keep CI cheap and safe:

- No workflow has a `push` trigger or starts when a pull request is merged.
- No workflow uses `pull_request_target`, which GitHub blocks in public
  repositories by default. `ci-command.yml` learns of a new commit from the
  start of Code checks.
- Only Periodic saves the Go module and build caches and the golangci-lint
  archive, from the default branch. Every other job restores them, and a key that
  nothing saves is refused. The Go caches are replaced once a week, the archive
  when its version changes.
- That cache holds the ordinary build of the oldest supported Go only. With the
  compatibility tags and `-race` its compressed build part would grow from about
  200 to 500 MB, which every test job would restore, and the repository already
  uses its limit of 10 GB.
- `ci-command.yml` and `structural-review.yml` hold write permissions and run
  only code of the default branch. The single job that runs the pull request
  has a read-only token and `cache-mode: read`.
- A workflow that starts on a schedule or by hand tests only its own commit,
  because its caches reach every pull request.
- Every job has a short name that does not repeat its workflow, because GitHub
  shows both.
- The names of the required checks exist. `git_flow.py verify` compares the
  branch rules with the same names.

The account runs 40 jobs at once, and `max-parallel` in a workflow is how many
of them one run takes. A job runs up to two tests at once and should end in about
20 minutes in every network mode. That is a target for dividing the tests, not a
limit: a slower job still passes. When a topic outgrows it, give some of its files
a new topic by renaming them, with their helpers: `translation_accounts_*` in `rgw`
became `translation-accounts_*`, the job `rgw translation accounts`. Split a test
that takes longer alone into tests of its independent cases. Keep small topics
together, because each job spends one to two minutes on setup.

A change to `ci-command.yml` or `ci_command.py` takes effect after it reaches
the default branch, because GitHub reads comment workflows from there.

## Structural review reports

The Structural review evidence workflow collects type and lint deltas for pull
requests that change library code. A second workflow, which runs only code of the
default branch, updates one comment on the pull request. Neither affects the
required checks. See [Structural review](structural-review.md).
