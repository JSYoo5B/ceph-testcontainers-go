# Continuous integration

This page explains what each GitHub Actions workflow checks, how the runtime
batches are planned and run, and how to investigate a failing batch. How to
run tests locally and how to add them is described in [Testing](testing.md).

## Workflows

The last column identifies the status a branch rule requires for a merge.
A workflow can run automatically without publishing a required status.
See [pull request scope](#pull-request-scope) for path filters and labels.

| Workflow | File | Trigger | Required for merge |
| --- | --- | --- | --- |
| [ARM64](#native-arm64-cohort) | `arm64.yml` | Wednesday 05:37 UTC, selected PR paths, manual | No |
| [Block I/O qualification](#block-io-qualification) | `block-io.yml` | Manual | No |
| [CI command](#running-chosen-batches-from-a-comment) | `ci-command.yml` | PR comment or manual dispatch | Via requested CI |
| [Code checks](#code-checks) | `code.yml` | Maintained branch push or PR, manual, Monday 05:17 UTC | Yes |
| [Docker checks](#docker-checks) | `docker.yml` | Develop push or PR, manual | No |
| [Experiments](#experiment-case-tiers) | `experiments.yml` | Manual | No |
| [Kernel client qualification](#kernel-client-qualification) | `kernel-clients.yml` | Manual | No |
| [Multicluster](#multicluster) | `multicluster.yml` | Develop push or PR, manual | No |
| [Native regressions](#native-regressions) | `native-regressions.yml` | Manual | No |
| [Periodic](#periodic-runs) | `periodic.yml` | Daily 04:41 UTC, manual | No |
| [Recovery](#recovery) | `recovery.yml` | Develop push or PR, manual | No |
| [Release matrix](#release-candidate-validation) | `release-matrix.yml` | Publication branch push or PR, rehearsal, manual | Publication PRs |
| [Requested CI gate](#requiring-requested-ci-before-a-merge) | `requested-ci-gate.yml` | Code checks requested, manual | Required requested CI |
| [Required Short](#required-short) | `required-short.yml` | Develop PR | Required Short checks |
| [Short](#short) | `short.yml` | Develop push or PR, manual | No |
| [Structural review comment](#structural-review-comment) | `structural-review.yml` | Evidence run completed | No |
| [Structural review evidence](#structural-review-reports) | `structural-collect.yml` | PR | No |
| [Superseded requested CI](#cancelling-requested-runs-of-an-earlier-head) | `superseded-ci.yml` | Structural review evidence requested | No |
| [Tagged runtime template](#how-a-batch-runs) | `tagged-runtime.yml` | Workflow call | Through caller |
| [Topology](#topology) | `topology.yml` | Develop push or PR, manual | No |

### Docker checks

The `environment` category tests Docker bridge behavior without starting Ceph.

### Short

The `short` category exercises the current release.
[Declaration selection](#opting-in-to-declaration-selection) can narrow the PR run.

### Required Short

Short excludes `daemon_basics` on PRs. This independent workflow classifies the diff and checks the critical `daemon_basics` batch.
Its gate requires successful classification and either a skipped batch for a documentation-only diff or a successful batch for other changes.

### Topology

The `topology` category checks cluster layout changes.
The caller skips pushes and applies [PR selection](#pull-request-scope) on pull requests.

### Multicluster

The `multicluster` category exercises fixtures spanning clusters.
The caller skips pushes and applies [PR selection](#pull-request-scope) on pull requests.

### Recovery

The `recovery` category exercises failures and recovery.
The caller skips pushes and applies [PR selection](#pull-request-scope) on pull requests.

### Structural review comment

The publisher reads the completed collector's artifacts and updates a single report on the PR.
It runs trusted default-branch code and never checks out the PR.

### Runtime check names

The ordinary runtime workflows and explicit full periodic runs call the reusable template `tagged-runtime.yml`.
Each runtime workflow can be re-run independently.
Displayed check names are layered as `<workflow> / <caller job> / <batch>`, for example `Multicluster / Scenarios / mirror_initial_daemons` or `Periodic / Squid topology / empty_bootstrap`.
Each runtime workflow also has a `Plan` job.

### Pull request scope

A feature pull request to `develop` runs, on Tentacle 20.2.6 role images and in each batch's
default [network mode](#network-modes):
- Code checks, for every change;
- Docker checks and every `short` batch. With the `ci:selected-batches`
  label, Short runs only the batches that declaration selection selects
  (see [Opting in to declaration selection](#opting-in-to-declaration-selection));
- of the `topology`, `multicluster` and `recovery` categories, only the
  batches whose own test files the pull request changes, and the batches of an
  [experiment case](testing.md#experiment-cases) any of whose files (helpers
  and manual included) it changes. A change to a shared helper or a public
  package selects none of them. Scheduled Periodic samples batches. Dispatch
  a full Periodic matrix for complete coverage.

The `ci:full` label (adding it starts a run) selects every
batch of those categories instead. Each `Plan` job's `tag-plan.json` artifact
lists the changed files and the selected batches.

Own-test-file selection compares proven commits. The caller passes the
event's base commit and the requested head; the planner records both, the
checked-out commit and its parents, and the compared range in
`changed_selection`. A two-parent test merge is accepted only when its second
parent is the requested head and the base is an ancestor of its first parent.
Missing commits, ambiguous merge bases or unrelated history fail planning
instead of selecting nothing. A retargeted pull request's event can carry the
test merge with its previous base, and GitHub can keep that merge as the
pull request's `refs/pull/<number>/merge`. Before planning, the `Plan` job
keeps the event's merge only when it passes this proof. Otherwise it builds
the merge of the requested head into the event's base over their only merge
base, with fixed author, committer and dates, and checks it out once it
passes the same proof. A conflict, an ambiguous merge base or unrelated
history fails planning. Every runtime job tests the commit `Plan` selected
from: a merge that `Plan` built exists only in `Plan`, so each runtime job
checks out the base, rebuilds the merge from the same parents and merge base
and fails unless it gets the same commit ID. To inspect a selection manually:

```sh
python3 .github/scripts/tag_scenarios.py plan --category recovery \
  --changed-since BASE_SHA --changed-head PR_HEAD_SHA --output plan.json
```

Without `--changed-head` the planner uses a plain merge-base comparison
(recorded as `legacy-merge-base`). `--changed-files FILE` is a separate
manual input.

Pushes to `develop` run Code checks, Docker checks and Short. PRs targeting
`main` or `support/*` and pushes to those branches receive
[release candidate validation](#release-candidate-validation). During feature candidate qualification, freeze unrelated develop merges;
only reviewed blocking corrections advance the promotion PR. Ordinary
development resumes after publication.

To run any other batch on a pull request, such as one batch of another
category or a batch on Squid, use `/ci run <batch>`. The command adds a run
and never changes the checks above. A reviewer who needs that run to pass
before the merge uses [`/ci require <batch>`](#requiring-requested-ci-before-a-merge)
instead.

The workflows set `GOPROXY=https://proxy.golang.org|direct`, so a failed
proxy request falls back to the module's origin. The Go jobs share one module
cache keyed by `go.sum`, and the runtime jobs share one build cache keyed by
OS, architecture, the installed Go version and `go.sum` under `go-build-runtime-`. Each runtime `Plan` job fills a missing
module cache with `tag_scenarios.py modules` and a missing build cache with
`tag_scenarios.py buildcache` (one batch per package); runtime jobs and Code
checks only restore them. A run of another commit than the workflow's own
saves neither, and its cache token cannot save either (see
[Cache access](#cache-access)). `setup-go`'s own cache is off. A cache only
speeds up a build: each job still compiles, records and verifies its own
binary.

### Cache access

Three things are separate in every run: the workflow revision (the commit
whose workflow file and scripts GitHub runs), the checked-out commit a job
builds and tests, and the cache scope (the branch or pull request ref that a
saved entry belongs to). A run restores entries of its own scope and of the
default branch, and saves only into its own scope. GitHub gives each job a
cache token whose mode it enforces in the cache service: `read` restores
only, `none` does neither, and an omitted `cache-mode` gets `write` on
trusted triggers (`push`, `schedule`, `workflow_dispatch`) and `read` on
low-trust ones such as `issue_comment` and `workflow_run`. `save_caches` and
the restore-only actions decide which steps save; the token decides what any
code in the job can save, including code that calls the cache service
without those steps.

A job that runs a commit selected independently of the workflow revision
declares `cache-mode: read`, so nothing it runs can publish into the scope
that later runs restore. A caller of a reusable workflow declares it on the
calling job; GitHub then caps every job of the called workflow, and refuses
to start the run when a called job declares more. The jobs that run the
workflow revision keep the trigger's default, so the intended producers still
save.

Where one dispatch can run either the dispatched commit or another one, the
workflow has two calling jobs with the same display name and complementary
conditions. The writer passes no other commit (an empty `ref` or
`github.sha`), so a condition that matched wrongly would only run the
workflow revision; the `selected-*` job passes the selected commit, declares
`cache-mode: read` and passes `save_caches: false`. When neither condition
holds, nothing runs. `cache-mode` takes a literal value, not an expression,
which is why the choice is made by the job condition.

| Event and path | Checked-out commit | Cache scope | Cache token |
| --- | --- | --- | --- |
| `pull_request` (Short, Docker checks, the scoped categories, ARM64, Required Short, Code checks) | The pull request's test merge | The pull request's merge ref, which the base branch never restores | `write` (trigger default); `Plan` saves, runtime jobs `read` |
| `push` to `develop`, `main` or `support/*`; `schedule` | The pushed or scheduled commit (the workflow revision) | The branch | `write` (trigger default): `Plan` saves a missing module or build cache; the vulnerability check saves only its own `go-build-vuln-` cache on the default branch; runtime jobs `read` |
| `workflow_dispatch` that runs the dispatched commit (Code checks, Docker checks, the scoped categories, Native regressions, Block I/O qualification, Kernel client qualification, Periodic `full`) | The dispatched commit | The dispatched branch | `write` (trigger default); runtime jobs `read` |
| Short or ARM64 `workflow_dispatch` with an empty `ref` or the dispatched commit | The dispatched commit | The dispatched branch | `write` in `Scenarios` (the `scenarios` job); runtime jobs `read` |
| Short or ARM64 `workflow_dispatch` with another `ref` | That `ref` | The dispatched branch | `read` for the whole call (the `selected-scenarios` job); `save_caches: false` |
| Periodic `Representative` or `Storage qualification`, pinned commit equal to the dispatched one | The dispatched commit | The dispatched branch | `write` in `representative` and `storage`; runtime jobs `read` |
| Periodic `Representative` or `Storage qualification` of another commit | The pinned or given `ref` | The dispatched branch | `read` for the whole call (`selected-representative`, `selected-storage`); `save_caches: false` |
| Periodic `Sample plan` and `Sequential sample`, scheduled or dispatched | The `ref` input, or the run's commit | The branch of the run | `read` |
| `/ci` on `issue_comment` | The pull request head recorded by `Command` | The default branch | `read` in `Validate` and on the `Scenarios <release>` call (explicit, although `read` is also the trigger's default); `save_caches: false` |

The `/ci` command runs only for comment authors whose association with the
repository is `OWNER`, `MEMBER` or `COLLABORATOR`, as the comment event
reports it (not a live lookup of the author's current permission), and only
for pull requests whose head is in this repository; the head commit
is captured once and checked out without persisted credentials. Its other
jobs check out the default branch only.

`TestCacheTokenPolicy` in `internal/tools/workflowcheck` parses every
workflow file and fails when a job checks out, or passes as a reusable
workflow's `ref`, any commit other than `github.sha`, `github.workflow_sha`
or the default branch without `cache-mode: read` or `none`, whatever its
`save_caches` says. A reusable workflow's checkout of its own `ref` input is
covered by that rule on its callers. It also fails when a capped
call reaches a job that declares more than the cap, when a value is not one
of the documented modes (an expression is not accepted), and when an
intended producer loses its default. actionlint does not know the key yet,
so Code checks ignores only its unknown-key report for `cache-mode`.

The protection rests on these assumptions and limits:

- A workflow revision on a protected branch and the people who can change it
  are trusted; an administrator who changes the workflows, a compromised
  trusted producer, an action with write access, or code already merged into
  the trusted source is outside it.
- The scope of a pull request run is its merge ref, which `develop` and the
  other branches never restore. A pull request can still restore the
  default branch's entries and save into its own scope.
- A run selected by an authorized dispatch or comment still runs the selected
  commit's code, with the job's other permissions. Only its cache capability
  is limited here.
- The check reads only `actions/checkout` steps and the `ref` input of local
  reusable workflows. A job that fetches and runs another commit in a `run`
  step is not detected.
- The test checks declarations, not the token a job receives. GitHub
  enforces the mode, and a run whose `cache-mode` it does not accept fails to
  start. A save that the token refuses is logged and skipped, and the job
  stays green, so a green job does not show that a save happened.
- GitHub Packages and registry image caches are a separate boundary.

### Documentation-only changes

Ordinary development runtime workflows use
`paths-ignore` for `docs/**`, top-level `*.md`, `LICENSE` and
`internal/integration/goceph/**`, so a change to only those paths runs no
runtime batch. A Markdown file anywhere else, for example under a package's
`testdata/`, can be test input and runs the batches.

Code checks always starts, because its checks are required status checks of
the maintained branch rules. Its `Detect documentation-only changes` job runs
`.github/scripts/docs_only.py`.
Unit tests run even for documentation-only pull requests.
`TestDocumentedSnippetsDoNotWrapGroupedOptionsTwice` reads the root README and `docs/*/*.md`, and `TestRepositoryKeepsNoCephImageDigest` reads all tracked text via `git ls-files`.
On this path Race detector, Vet, compile and CI tooling, and Compiled tag coverage and helpers skip their jobs.
The Vulnerability check matrix skips its steps to retain the required check names.

The classifier allows ordinary top-level Markdown files and `LICENSE`, and direct Markdown children of `docs/contributing`, `docs/guides` and `docs/internals`.
Record exceptions in `internal/tools/batchselect/read-docs.txt`, shared by the classifier and declaration selection.
They cover the Messenger coverage fixture, the bug compatibility catalogue and the API naming and configuration notes.
A listed path selects every batch in declaration selection.

The weekly schedule runs only the vulnerability scan.
The detection fails open. Release candidates, maintained branch pushes, manual runs,
pull requests from forks, and any failure to determine the change set (no
base, failed fetch or diff, empty list, script error) run every check. The
dependent jobs use `!cancelled()`, so a failed detection job runs them. The
script compares the pull request's merge commit with the event's base and
lists renames as a deletion and an addition.

## Concurrency and cancellation

| Workflows | Concurrency group | Effect |
| --- | --- | --- |
| Code checks, Docker checks, Short, Topology, Multicluster, Recovery, Release matrix | workflow name, event, then the PR number (pull requests), the ref (pushes) or the run ID (manual runs) | A new commit on a PR cancels that PR's previous run of the same workflow. A new push to `main` cancels the previous `main` push run. Manual runs are never cancelled. |
| Periodic | workflow name and ref; explicit representative investigations add `-campaign` | Sample, targeted, full and storage runs wait in one group. They never cancel an executing run. The representative group is separate and bounded; it has no schedule. GitHub retains only one waiting run per group, so a later queued request can replace an earlier queued request. |
| Topology, Multicluster, Recovery | as above, plus the run ID for a label other than `ci:full` | An unrelated label starts a run that skips its jobs and cancels nothing. |
| Short | as above, plus the run ID for a label other than `ci:selected-batches` | Adding or removing `ci:selected-batches` replaces the run in progress. |
| CI command | per caller job: PR number, head commit, selected profiles and release | An identical command waits for the one in progress; a third identical command replaces the waiting one, which ends cancelled. Different selections on one head run independently. A new commit on a PR cancels that PR's runs for earlier heads through [Superseded requested CI](#cancelling-requested-runs-of-an-earlier-head), not through the group. |
| CI command (`Register`, `Gate`), Requested CI gate | the fixed name `required-requested-ci`, per job | Every job that publishes `Required requested CI` waits its turn and none is cancelled while it runs. A waiting job is replaced by a newer one (see [How the status is kept](#how-the-status-is-kept)). |
| Superseded requested CI | none | A job only cancels runs for earlier heads of the PR that was pushed, so jobs can overlap. |
| Required Short | `required-short-<PR number>` | Only a new run in the same group cancels the previous run. |
| Structural review comment | `structural-report-<head SHA>` | An executing run is never cancelled by another report for that commit. |
| Structural review evidence | workflow name and PR number | A new commit on a PR cancels that PR's previous run. |
| Native regressions | none | Runs are independent. |
| ARM64 | workflow name, then the PR number or the run ID | A new commit on a PR cancels that PR's previous run. Scheduled and manual runs are never cancelled. |
| Block I/O qualification | workflow name, then the run ID | Separate manual qualifications do not cancel one another. |
| Kernel client qualification | workflow name, then the run ID | Separate manual qualifications do not cancel one another. |

Consequences:
- Different PRs never cancel each other. In a stack, base each PR on the head
  branch of the previous one.
- Editing a PR title or body starts no CI run and leaves required checks intact.
  GitHub sends the same `edited` event for a base change, so retargeting also starts no run.
- After changing the base, close and reopen the PR or push a new commit.
  Disregard results for the previous base even if the head SHA is unchanged.
  Verify the new run's base, head and test merge before relying on its checks.
  Topology, Multicluster and Recovery select from a test merge proven for the new base
  (see [Pull request scope](#pull-request-scope)).
  For publication targets, check the [new target's gate](#edits-re-runs-and-duplicate-runs).
- Push runs are scoped to their own branch. A change on `develop` cannot
  cancel a support candidate on another branch. A develop merge does update
  its open promotion PR and replaces that PR's candidate run.

### Cancelling requested runs of an earlier head

A CI command run belongs to the default branch, so a push to the pull request
does not replace it through a concurrency group. `superseded-ci.yml` cancels it
instead. The request of Structural review evidence, which starts for every pull
request, triggers it from the default branch. `superseded_ci.py cancel` takes
the pull request and commit from that event and cancels the pull request's
active `/ci run`, `/ci require` and `/ci retry` runs for earlier heads. Runs of
the current head, all runs of other pull requests, manual runs and scheduled
runs are not touched.

- **Identity.** The `Acknowledge` job of `ci-command.yml` is named
  `Acknowledge #<PR> <commit>`. The script finds the pull request and commit of
  a run by that name, so keep the name and the pattern in the script together.
- **What is older.** A commit that differs from the head the API returns is not
  taken for older, because that answer can itself be old. The script reads the
  time of the push from the activity of the head branch, and the time at which
  the command finished reading its head from the run's `Command` job. It cancels
  a run only if the command read its head before the push.
- **A command after a push.** Its head was read after the push, so the job of
  that push keeps it. A later push has a job of its own. A run whose times do not
  decide is kept.
- **A push during a command.** `Acknowledge` looks for a push that replaced the
  commit after GitHub shows its name, and the runtime jobs start only without
  one. A cancellation that looks too early to see the name therefore precedes
  that check. The check reads the head and the activity again for up to 35
  seconds while they disagree about the commit. Then the activity decides, even
  if the commit is still read as the head. `Report` answers that the command did
  not start. If the activity does not show the push to that check, the run of
  the earlier head finishes and its result does not count.
- **A late `/ci retry`.** `Register` replaces an attempt on another commit only
  if the activity shows that the new commit came later. Otherwise the recorded
  attempt stays, and the reply asks to repeat the command.
- **A push that does not show.** The job waits up to 35 seconds for the activity
  to show its push. Otherwise it cancels nothing and fails.
- **Records.** A run is left alone until `Register` has finished and once
  `Report` has started. `Report` and `Gate` use `always()`, so they still record
  a cancelled run and publish the status. Requirements stay, and the new head is
  `pending` until each selection is retried on it.
- **Permission.** Only this job has `actions: write`. It never checks out a pull
  request.

GitHub starts no pull request workflow for a push with a merge conflict, so
that push cancels nothing by itself. The next push to the same pull request
without a conflict does.
Re-running only the failed jobs of an old command run repeats neither the head
check nor the cancellation; comment again instead.

## Code checks

The local commands for these jobs are in
[Local checks without Docker](testing.md#local-checks-without-docker).

| Job | Timeout | Runs |
| --- | --- | --- |
| Unit tests | 15 min | `make test`; except on documentation-only changes, `tag_scenarios.py code` (Docker-free) and upload of `code-tag-helpers` |
| Race detector | 15 min | `make race` |
| Vet, compile and CI tooling | 25 min | `make vet`, golangci-lint, `make tag-compile`, the Python tests in `.github/scripts` and `scripts/desktop` (`test_*.py`), actionlint (which ignores its unknown-key report for `cache-mode`; see [Cache access](#cache-access)) and the go-ceph harness test |
| Compiled tag coverage and helpers | 25 min | `tag_scenarios.py plan --verify`; uploads `code-tag-coverage` |
| Vulnerability check (Go 1.26.x and 1.27.x) | 20 min | `make vulncheck`; uploads `vulncheck-go-<version>` |

golangci-lint is the release that `code.yml` pins by version and archive
SHA-256. The `golangci-lint` action installs it for this job and for the
structural review collector: it verifies the archive restored from the
Actions cache, or downloads it with up to five attempts that retry only
transport failures and 429/5xx answers, and the lint step itself downloads
nothing. To move to another release, change both callers' `version` and
`sha256` (from the release's `checksums.txt`) and the Makefile comment;
`test_golangci_lint_install.py` checks that they agree.

The Python tests include `test_tag_scenarios.py` for the planner and
`test_scenario_shards.py`, which checks the workflow files: one workflow per
category, no test-name lists in workflows, budgets taken from the source,
compile before Docker, cleanup on the same runner, and failure reporting that
never hides the test step's status.

### Vulnerability check

`make vulncheck` builds govulncheck v1.9.0 and scans the module with `-test`
for linux/amd64 with no tags, `all` and `all,goceph,native_regression`, and
for linux/arm64 and darwin/arm64 with no tags. The nested go-ceph probe module
needs cgo, so it gets a module scan only.
The AWS SDK probe also receives an informational module-only scan.

`.github/scripts/check_vulns.py` decides the result, because govulncheck's
JSON mode exits 0 on findings. Per vulnerability it takes the most precise
level: symbol and package findings fail the check, module-only findings are
listed and pass, and a malformed or incomplete stream fails as a broken scan.

The job runs with the module's minimum Go (`1.26.x`) and the current release
(`1.27.x`), because standard-library findings depend on the toolchain. It
restores the shared module cache and its separate scan build cache for that Go version; a
successful default-branch scan saves a missing build cache. Caches never skip
a scan or retain the vulnerability database. Every `setup-go` step sets
`check-latest: true`, and `go.mod` names a `toolchain` line, so an older
patch release with known standard-library vulnerabilities is not used. The
weekly scheduled run catches new advisories; the other Code checks jobs skip
it. Dependabot targets `develop` for version updates. Its security alerts on
the default branch also need the [maintained-line patch procedure](releasing.md#maintained-line-and-patches).
`.github/dependabot.yml` groups daily Go module updates. One pull request
can update several `go.mod` directories. GitHub Actions updates form a
separate weekly group.

## How batches are planned

`.github/scripts/tag_scenarios.py` builds the CI matrix from the test source.
Nothing in the workflows names a test.

1. **Catalog.** `internal/tools/tagcatalog` parses every `*_test.go` file
   (skipping hidden directories, `artifacts`, `vendor` and `testdata`) and
   records its `//go:build` expression, tags, `Test...` functions and `//ci:`
   metadata.
2. **Discovery.** Every file that declares tests and has a constraint belongs
   to exactly one category (`ci_<category>`) and one batch
   (`ci_batch_<name>`), compiles under `all`, and carries one valid `//ci:`
   line. One `(category, batch, package)` triple is one profile; its files
   agree on budget and image roles. Optional (`ci_optional`) and SDK
   (`ci_sdk`) files stay out of the required set and need a tag beyond `all`.
3. **Profile tags.** A batch compiles with every capability tag found in the
   source plus `ci`, `ci_<category>`, `ci_batch` and `ci_batch_<name>`. No file
   of another batch may compile into the profile.
4. **Selection.** `plan --category <category>` writes that category's
   profiles as the matrix; `plan --optional --batch <name>` selects one
   optional batch; `plan --representative` selects the campaign set.
5. **Verification.** `plan --verify` compiles the `all`, category and
   single-batch builds, including every optional batch, with `go test -list`
   and compares the test names with the catalog. Code checks runs it; the runtime workflows do not.
   It compiles up to four builds at once (half the cores) and writes one
   line per finished build to standard error, `compiled <n>/<total> <package>
   tags=<tags> <seconds>s`, so a job that its time limit cuts off shows how
   far it came and whether every build was slow. The builds are judged in
   their order: the first one that does not compile or differs is reported.
   The builds that had yet to start by then are dropped, and the command
   waits for those already running before it reports.

Each profile has a stable ID, `<category>-<batch>-<8 hex digits>`, such as
`short-default-a488da21`, used in artifact names, summaries and annotations.

The planner, compiler and runner always use `CGO_ENABLED=0`, `GOWORK=off` and
`GOFLAGS=-mod=readonly`, and pass only build tags and the batch timeout to
`go test`, with no `-short` or name filters; the only `-run` is the list of
mode-declaring tests of a network-mode entry other than the default. To move a test between
batches, change its build constraint.

Checker batches (CephFS process quiescence and process recovery per receipt
kind, and RBD receiver readiness) declare `checker=` and `case=` in `//ci:`.
They run in one network mode per entry, and afterwards
`check_scenario_quiescence.py`, `check_scenario_recovery.py` or
`check_scenario_receivers.py` verifies that mode's evidence in the log. The
planner requires the batches of a checker to cover every mode and kind. The CephFS
directory cases require the full history on every release, including
those without the MGR directory list command.

### Bug compatibility selection

A `ceph_bug_<id>` tag selects the compatibility path of one Ceph bug (see the
[policy](bug-compatibility.md)); it never selects tests. The planner never
collects it as a capability, and `all` or `native_regression` never enable
it. Only `--bug-compatibility TAGS`, accepted by `plan`, `verify`, `compile`,
`run`, `code`, `optional` and `buildcache`, selects one:

```sh
python3 .github/scripts/tag_scenarios.py plan --bug-compatibility ceph_bug_<id>
```

The selection is refused when a tag is not registered in
[`bug-compatibility-tags.json`](../guides/bug-compatibility-tags.json), is
retired, is repeated or conflicts with another selected tag. The planner also
refuses a test file that names an unregistered or retired bug tag, and a
registered tag that no source file names. With no selection every ordinary
path compiles.

Both paths of a bug must keep the same tests in the same batch: for every
profile and each package's `all` build the planner toggles each bug tag the
package names and requires identical test names. Toggles that would activate
conflicting tags are skipped. The selected tags apply to every profile of the
plan, appear in its `tags` and `bug_compatibility`, and so change the build
key, compile receipt and history configuration, but not the profile ID.
`run --binary` refuses a binary compiled under another selection.

`tagged-runtime.yml` takes the selection as the `bug_compatibility` input
(empty by default). `Plan` passes it to `plan` and `buildcache`, so an invalid
selection fails before any runtime job. Each runtime job passes it to
`compile`, `run` or `optional` with `--profile-tags` set to its matrix
entry's tags, and fails before building when the recomputed profile differs.
The selection reaches commands only as an argument; `tag_scenarios.py` reads
none from the environment. No caller sets the input, so every workflow that
calls `tagged-runtime.yml` runs the empty selection. Periodic selects per
cell instead (see
[Selection, evidence and failure routing](#selection-evidence-and-failure-routing)).

### Advisory declaration selection

`internal/tools/batchselect` narrows each integration test package
(`internal/integration` and its `rbd`, `cephfs` and `rgw` packages) at the
level of declarations, because its `*_helpers_test.go` files and the shared
`internal/integration/harness` compile into every batch.
By default it is only reported:

```sh
python3 .github/scripts/tag_scenarios.py plan --category short \
  --select-declarations origin/develop \
  --summary /dev/stdout --output artifacts/tag-plan.json
```

Without `--apply-declarations`, the plan gains a `declaration_selection`
object (`selected` and `excluded` reasons per profile, `fallback`,
`changed_declarations`) and keeps the full matrix.
To apply the selection, add `--apply-declarations` to the command above.
The matrix then keeps
only the selected profiles and `selected_scope` is `declarations`.
`--summary FILE` appends the decisions as a Markdown table.

The analysis has no default platform: the planner passes `-goos linux` and its
`--goarch` (`amd64` unless a plan names another), and the plan records both, so
a selection never describes another architecture's source files than the
plan's. The tool diffs the checkout against its merge base with the base, type-checks
the package's `all` build (and each batch build not covered by it) with
`go/types`, together with the harness from source (`-with`), and builds one
graph over the top-level declarations of both. Edges are resolved
identifiers, interface method calls to every implementing type of the two
packages, and each type to all its methods. A test file of another package
is never part of the build and is ignored. A batch is selected when one of its roots
(`Test`, `Fuzz` and `Example` functions, `init` functions and package-level
var initializers it compiles) reaches a changed declaration. An added file
counts as a change to each of its declarations.

Every batch is selected, with the reason, when the change touches anything
the graph cannot attribute: a line outside every declaration (file header,
`//go:` directive), an import of a package that no other file of the build
imports, a deleted, untracked or non-Go file in the package, `.github/`,
`go.mod`, `go.sum`, any other path outside the package and the harness other
than documentation, a removed `init` or initializer, or anything that fails to
parse or type-check. Each package's fallback selects only that package's
batches. Profiles outside the integration packages are always selected, and a
tool failure selects every profile.

#### Opting in to declaration selection

Short is the only workflow that narrows by declarations, and only for a
development pull request with the `ci:selected-batches` label. The caller then passes the
base commit as the `select_declarations` input of `tagged-runtime.yml`, and
`Plan` runs `plan --select-declarations BASE --apply-declarations --summary
"$GITHUB_STEP_SUMMARY"`. The `Plan` summary lists every batch with `yes` or
`no` and its reason.

Adding or removing the label replaces the run in progress; later commits run
selected while the label stays. Every other trigger and workflow runs all its
batches, and the `develop` push after a feature merge runs every Short batch, so a
selection miss fails there. Record a miss with its plan, failed job and
selection evidence in a new issue. The label only helps for changes inside the
integration test packages and the harness.

### Running chosen batches from a comment

A collaborator can run chosen runtime batches on a pull request by commenting:

```text
/ci run <batch|profile>... [on <release|codename|all>...]
```

For example, `/ci run rbd_mirror_bandwidth network_faults on squid` runs two
batches on Squid 19.2.8 role images. The run is added beside the usual checks.

- **Names.** A batch (`network_faults`), category and batch
  (`short/network_faults`), profile name
  (`short/network_faults/internal-integration`) or profile ID, separated by
  blanks or commas. Any runtime category and the optional batches are
  allowed; `code` batches are refused. Duplicates run once.
- **Releases.** After `on`: a release (`20.2.6`), a codename (`tentacle`,
  `squid`) or `all`. Without `on`, the current release. Each batch runs in its
  default network mode.
- **Validation.** Names are checked against the head commit's planner
  (`tag_scenarios.py vocabulary`). One unknown name refuses the whole command,
  and the reply lists every unknown name.
- **Block I/O.** Selecting `optional/block_io` prepares `loop` and `dm_delay` on
  its disposable GitHub-hosted runner, pulls the published helper
  (`blockio.HelperImage`) by tag with the other test images, and runs the
  native batch on each selected release. A failed helper pull fails the test
  image preparation before the batch runs; a native assertion or cleanup
  failure fails the selection. This applies to both advisory and required
  runs.
- **Kernel clients.** Selecting `krbd_fixture`, `krbd_filesystem`,
  `cephfs_kernel_mount`, `kernel_client_recovery` or
  `kernel_client_diagnostics` loads `rbd` and `ceph` on its disposable
  GitHub-hosted runner and requires the RBD bus and the ceph filesystem type
  before the native batch; a runner that cannot register them fails that
  step instead of reaching a skip. Only `krbd_filesystem` also loads and
  requires `xfs` and `btrfs`. `desktop_kernel_clients` is not prepared.
- **Format.** The command must start its line and appear once per comment;
  quoted or fenced lines are ignored. Editing a comment does not run it.
- **Authorization.** Only authors with association `OWNER`, `MEMBER` or
  `COLLABORATOR` run commands; others get a refusal reply. Fork and closed
  pull requests are refused; issue comments and bots are ignored.

The workflow records the pull request's head commit when it reads the pull
request, and every job runs that commit. `issue_comment` runs use the
workflow and scripts from the protected default branch:

| Job | Permissions | What it does |
| --- | --- | --- |
| `Command` | `contents: read`, `pull-requests: read` | Runs `ci_command.py authorize` on the default-branch checkout. No pull request code runs. |
| `Validate` | `contents: read` | Checks out the default branch and the recorded head side by side without credentials; the head's planner lists batches and releases, the default branch's `ci_command.py select` resolves the names. |
| `Register` | `contents: read`, `pull-requests: write`, `statuses: write` | Only for `/ci require`, `/ci retry` and `/ci drop`: runs `required_ci.py register` on the default-branch checkout (see [Requiring requested CI before a merge](#requiring-requested-ci-before-a-merge)). |
| `Acknowledge` | `contents: read`, `pull-requests: read`, `statuses: write` | Runs `superseded_ci.py check` on the default-branch checkout. Unless a push has replaced the recorded commit, sets a pending commit status on it and lets `Scenarios` start. |
| `Scenarios <release>` | `contents: read` | Calls `tagged-runtime.yml` with category `selected` and the resolved profile IDs, once per release. |
| `Report` | `contents: read`, `pull-requests: write`, `statuses: write` | Sets the final status and replies with the result, run link or refusal. |
| `Gate` | `contents: read`, `pull-requests: write`, `statuses: write` | Only after the run of a required selection: runs `required_ci.py evaluate` on the default-branch checkout. |

The result appears on the pull request as the commit status
`CI command <comment-id>: <names> on <releases>` (`success`, `failure`, or
`error` for a cancelled run or one that a push overtook). A context longer than 100 characters is cut and
ends with a 12-character digest of the selection. Refused commands set no
status. A push [cancels the runs of the earlier heads](#cancelling-requested-runs-of-an-earlier-head).
A cancelled run is never re-run automatically; comment again or
re-run the workflow run.

To check a command locally on saved event and pull request JSON:

```sh
python3 .github/scripts/tag_scenarios.py vocabulary --output artifacts/vocabulary.json
python3 .github/scripts/ci_command.py authorize --event event.json --pull pull.json
python3 .github/scripts/ci_command.py select \
  --request '{"names": ["network_faults"], "selectors": ["squid"], "duplicates": [], "sha": "<head>", "pull": 1, "comment_id": 1}' \
  --vocabulary artifacts/vocabulary.json
```

### Requiring requested CI before a merge

`/ci run` is advisory: no merge depends on its result. To make a selection
part of the merge decision of one pull request, a reviewer requires it:

```text
/ci require <batch|profile>... [on <release|codename|all>...]
/ci retry <batch|profile>... [on <release|codename|all>...]
/ci drop <batch|profile>... [on <release|codename|all>...]
```

The names, releases, format and authorization are those of `/ci run`, and so
are the refusals: an unknown name, a fork, a closed pull request or an
unauthorized author changes no requirement.

| Command | Effect |
| --- | --- |
| `/ci require` | Adds the selection to the pull request's requirements and runs it on the head commit. Requiring a selection that is already required changes nothing and runs nothing. Different selections add up, and each must pass. |
| `/ci retry` | Runs a required selection again on the current head commit, after a failure, a cancelled run or a new push. That run replaces the earlier one as the selection's evidence. Its names are resolved again on the new head; if they no longer resolve, the selection is recorded as blocked and fails until the pull request restores the names or the selection is dropped. |
| `/ci drop` | Removes the selection from the requirements. Its names are not resolved, so a selection whose batch is gone can be dropped. |

A selection is its names and release selectors as typed, in any order.
`/ci require network_faults` and `/ci require network_faults on tentacle`
are two selections even while Tentacle is the current release, so `retry` and
`drop` repeat the selection as it was required. The summary comment lists the
exact commands.

#### The status

The commit status `Required requested CI` is set on the head commit of
every open pull request, with or without requirements:

| State | Meaning |
| --- | --- |
| `success` | The pull request requires nothing, or every required selection passed on this head commit. |
| `pending` | A required selection is running, or has no run on this head commit. |
| `failure` | A required selection failed, its run was cancelled, skipped or ended without a known result, or its names no longer resolve. |
| `error` | The requirements are not known: a comment of the ledger was edited or cannot be trusted, the comments of a pull request with this head could not be read, or the job that publishes the status did not finish. |

A pull request with requirements has one summary comment, which the status
links to. It lists every required selection with its state, the commit that
was tested, the command, run and result that are its evidence, who required
it, and the `retry` and `drop` commands for it. The comment is updated in
place.

What satisfies a requirement is narrow on purpose:

- only a successful run of the selection's latest accepted `require` or
  `retry` command counts. The result of a command that a later `retry`
  replaced, or of a requirement that was dropped and required again, is
  ignored whenever it arrives;
- the run must have tested the pull request's current head commit. After a
  push the requirement stays and its evidence does not: the new head is
  `pending` until the selection is retried on it. The push cancels the run of
  the earlier head, and nothing starts the new one automatically. A late
  result, or a late `retry` that is not shown to be newer, changes nothing for a
  selection that already has a run on the new head;
- the run tests the head commit itself, not a merge with the base, so a
  change of the base branch or of the pull request's target neither
  satisfies nor invalidates a requirement;
- a result is recorded on the pull request whose command started the run.
  The same commit tested for another pull request is no evidence;
- a run without a recorded result is no evidence. A selection that stays
  `running` after its run ended lost its result; retry it.

A commit status belongs to a commit, and GitHub evaluates a required status
on the head commit of the pull request. Pull requests that share a head
commit therefore share the status, and it is the worst of theirs: none of
them passes until the requirements of each are met. The description names
the pull request that decides it.

#### Reviewer steps

1. **Request.** Comment `/ci require <selection>` on the pull request.
2. **Wait for the acknowledgment.** The comment is processed by a workflow
   run, seconds to minutes later. Until then nothing is required and the
   status can still be green, so hold the merge. The acknowledgment is a
   reply of `github-actions` that starts with `Required:`; the status of the
   head is set `pending` before that reply is written. A reply that says the
   command is not confirmed, or no reply at all, means that the command may
   not have been recorded: read the summary comment and repeat the command.
3. **Read the result.** `Report` replies with the outcome and the run link,
   and the status and the summary follow. A failed selection is diagnosed
   like any failed batch (see [Reading a failing batch](#reading-a-failing-batch)).
4. **Retry or drop.** `/ci retry <selection>` after a fix was pushed or when
   the failure was not the change's; `/ci drop <selection>` when the
   selection is no longer wanted. Both are acknowledged the same way
   (`Retrying the required selection:`, `No longer required:`), and both stay
   on the pull request with their author.
5. **Verify before the merge.** `Required requested CI` is `success` on the
   exact commit to merge, and the summary comment names that commit as its
   head and lists every selection that was asked for as `passed`. A summary
   for another commit means the status was not evaluated for this pull
   request (see [How the status is kept](#how-the-status-is-kept)):

   ```sh
   gh api repos/<owner>/<repository>/commits/<head-sha>/status \
     --jq '.statuses[] | select(.context == "Required requested CI") | {state, description, target_url}'
   ```

   The status blocks a merge by itself only on a branch whose rule requires
   the context (see [Enabling the branch rule](#enabling-the-branch-rule)).
   On any other branch this step is the reviewer's.

Do not edit or delete the replies of `github-actions` that record a
requirement. An edited one turns the status into `error`; the summary then
links to it, and deleting it and repeating the commands it stood for
restores the ledger. GitHub shows the deletion in the pull request's
timeline.

This is separate from the release gate. A release candidate's own retry
rule (see [Release candidate validation](#release-candidate-validation))
decides what a candidate may contain; a required selection is a check of one
reviewed commit and of exactly the coverage the reviewer asked for. It has no
automatic retry except after a recorded
[runner storage stall](#runner-storage-stalls).

#### How the status is kept

The requirements of a pull request are a ledger of comments on it. A record
is the first line of a comment written with the workflow token, an HTML
comment that `Register` (require, retry, blocked, drop) and `Report`
(result) write and never change. `required_ci.py` reads the ledgers again on
every evaluation and derives every status from them; nothing else stores a
requirement. A comment by anyone else that copies a record is not one.

Three jobs publish the status, all with `required_ci.py` from the default
branch, and none checks out a pull request:

| Job | When | What it does |
| --- | --- | --- |
| `Register` of `ci-command.yml` | an accepted `require`, `retry` or `drop` | Reads the pull request's head and ledger, sets the head `pending` (not for `drop`), writes the record with the acknowledgment, then evaluates. A failure before the record is written records and acknowledges nothing; a failure to write it leaves the head `pending`. |
| `Gate` of `ci-command.yml` | after `Report` recorded the result of a required selection's run | Evaluates. |
| `Evaluate` of `requested-ci-gate.yml` | every pull request run of Code checks, when it is requested; manual dispatch | Evaluates. |

Code checks runs when a PR to a maintained branch opens, receives a push or reopens, including for documentation-only changes.
Each new head therefore gets its status without a command.
Editing the title, body or base triggers neither Code checks nor its Requested CI gate evaluation.
After retargeting, close and reopen the PR or push a commit to check the new base.
An evaluation covers every open pull request and sets a status only where it changed.

The three jobs share the concurrency group `required-requested-ci`, so no
evaluation publishes from a ledger that another job is changing. GitHub
keeps one waiting job per group. A waiting evaluation that a newer one
replaces loses nothing; a waiting `Register` that is replaced has recorded
nothing, and `Report` answers that the command is not confirmed.

A failed job does not fail a commit status: a commit keeps the status it
has until another one is set. The publishing jobs therefore turn what they
cannot establish into `error` and never leave a head as it was:

- a pull request whose comments cannot be read after two repeated attempts,
  or cannot be evaluated, makes its head `error`
  (`The requirements of #N could not be read`), for every pull request that
  has that head. The others are published and the job fails;
- a job whose script does not report every head as published, because it
  failed, was cancelled or timed out, or because the checkout before it
  failed, ends with a step that sets `error`
  (`The evaluation did not finish`) on the commit that started it: the head
  of the Code checks run for `Evaluate`, the commit of the command for
  `Register` and `Gate`. That step needs only the token and `gh`;
- a summary comment is not written for a head whose status could not be
  set, so it never says more than the status.

The next successful evaluation clears `error`.
Opening, pushing to or reopening a pull request against a maintained branch triggers an evaluation through Code checks.
Editing the pull request or changing its labels does not.
An accepted `require`, `retry` or `drop` command also triggers an evaluation.
To request one directly, run `gh workflow run "Requested CI gate"`.
A manual dispatch has no commit of its own, so a failed one withdraws nothing.

One case is outside what these jobs can do. When the job cannot reach the
API to list the pull requests or to set a status, or never starts, every
commit keeps the status it has. That matters for a commit that is already
green: a pull request pushed to, or opened at, a commit that another pull
request made green shows that green until an evaluation succeeds. The
failed `Requested CI gate` or `CI command` run is the signal, and
[step 5 of the reviewer steps](#reviewer-steps) catches it: the summary
comment of a pull request with requirements names the head it was written
for, and a summary that names another commit, or that is missing although
selections were required, means that the status is not this pull request's.
Run the gate again before merging.

The jobs that compile and run the pull request (`Validate` and
`Scenarios`, and every job of the pull request workflows) hold a read-only
token and can write neither a status nor a comment. Pull requests from forks
cannot be given requirements, and their heads get the `success` of a pull
request without any. As for every check of this repository, someone with
write access can change a workflow on a branch and so set any status; the
rule that only GitHub Actions may provide the context excludes statuses set
with a personal token, not that.

#### Enabling the branch rule

The rule is the ruleset `Git Flow / requested CI`, which requires the
context from GitHub Actions on `main`, `develop` and every support line. Those are the branches whose pull requests start Code checks,
and that request is what makes the gate publish the status on a new head.
The ruleset is optional: `.github/scripts/git_flow.py` creates it only when
asked, beside the other rulesets and without changing them, and `verify`
checks it only where it is installed. Until then the status is advisory and
step 5 of the reviewer steps is the reviewer's.

A branch rule must require the context only when every pull request it
covers gets it, otherwise that pull request waits for a status that no
event will bring. Install it in this order:

1. Confirm on a Dependabot pull request that `Required requested CI`
   appears on its head by itself. Its Code checks run is requested by
   another actor than a maintainer's, and the gate must publish for it as
   for any other pull request.
2. Dispatch the gate and check that it succeeded:
   `gh workflow run "Requested CI gate"`.
3. Plan. The plan prints the ruleset and names every open pull request to a
   maintained branch whose head has no status yet:

   ```sh
   python3 .github/scripts/git_flow.py plan --requested-ci
   ```

4. Apply and verify. `apply` refuses while the plan still names a pull
   request, and after any drift of the existing rulesets:

   ```sh
   python3 .github/scripts/git_flow.py apply --requested-ci
   python3 .github/scripts/git_flow.py verify
   ```

After that, a pull request opened or pushed later gets the status from the
Code checks request of that event.

## How a batch runs

Each matrix entry is one job on one runner of the plan's target architecture:
`ubuntu-24.04` for amd64, the default, and `ubuntu-24.04-arm` for the
[arm64 cohort](#native-arm64-cohort). The Plan job runs on the same
architecture, because it warms the build cache that the jobs restore.

| Step | Phase in summary | What happens |
| --- | --- | --- |
| Restore the Go module and build caches | n/a | Restores what a `Plan` job saved. A build-cache miss only slows compilation. |
| Prepare Go modules | Go module preparation | `tag_scenarios.py modules` runs `go mod download` within 300 seconds. |
| Compile selected tagged suite | Compilation | `tag_scenarios.py compile` first refuses a runner whose Go toolchain is not natively the matrix entry's `goarch` (host and target), then runs `go test -c` within 180 seconds with `GOPROXY=off`, writes `compile/<package>.test`, and records in `compile-report.json` the binary's sha256, its build key (package, tags, Go environment, version, `GOOS`, `GOARCH`), the sha256 of every source file read, and the listed tests. It first refuses a recomputed profile whose tags differ from the matrix entry's. |
| Prepare runner storage | Runner storage preparation | Ceph batches only. `runner_storage.py prepare` in auto mode skips cleanup on verified Linux amd64 storage when all devices meet the measured or conservative allowances. Otherwise it removes the unused runner toolchains. Writes `runner-storage/storage-prepare.json` and, when reclamation ran, `storage-free.json`. Cleanup remains GitHub-hosted-only and never removes Docker resources. |
| Docker baseline and engine identity | Docker baseline | Records the engine identity and every resource labelled `org.testcontainers=true`. |
| Resolve native published Ceph roles | Published image preparation | Ceph batches only. Pulls the declared role images by their `ghcr.io/jsyoo5b/ceph-testcontainers-<role>:official-<release>` tags (see [Role images of a run](#role-images-of-a-run)), for the entry's `linux/<goarch>`, refusing a Docker engine of another platform, records the image ID and the platform child that Docker selected from each index and exports the selected `CEPH_TEST_*_IMAGE` variables, which name the tags. A pull that fails on a registry transport error (TLS handshake or DNS timeout, reset, EOF, any 5xx answer to a manifest, blob or token request) is retried twice, after 10 and 30 seconds; a registry refusal (unknown manifest, denied, unauthorized, rate limit, any 4xx answer) is never retried. Never builds. |
| Prepare Ryuk and the test images | Ryuk and test image preparation | Every batch, Docker-only ones included. `in_test_images.py` pulls, with the same bounded retries, the Ryuk image of the `go.mod` version of testcontainers-go (its `ReaperDefaultImage`) and every image that the batch's compiled tests name besides their roles, so that no test pulls an image itself. `batchselect -images` finds those in the source, for the GOOS and GOARCH that the compile receipt records, and the step refuses a Docker engine of another platform: each image reference among the constants of the declarations that the tests reach (constants of other packages included), and a reference prefix that a test completes with the Ceph version at run time (the release's official image, pulled by tag). A published role tag that a test names itself, such as both releases of the rolling upgrade, is one of those constants and is pulled by its tag. With prepared role images, the harness fallback to a published role tag (the internal harness default) is skipped. On a periodic aggregate cell (`--discovery`) the step refuses, as `contract_inapplicable`, a Ceph image that a test names itself or completes at run time (an image of the upstream Ceph repository, or a role or aggregate tag of ceph-testcontainers-images), because the cell keeps one release and source; helper and service images that hold no Ceph, such as the `ceph-testcontainers-netem` helper and Vault, are pulled as in any other job. Writes `test-images/summary.json` and `test-images/pull-<name>[-<attempt>].log`. |
| Record runner storage with the images | n/a | Ceph batches only. Writes `runner-storage/storage-images.json`. Its failure never changes the job result. |
| Verify post-image runner headroom | Post-image runner headroom | Ceph batches only. `runner_storage.py ready` refuses the job before the tests when the pulled images left too little headroom for the workload. Writes `runner-storage/storage-ready.json`. |
| Native assertions and completion proof | Native assertions and completion | `tag_scenarios.py run` (or `optional`) with `--binary` runs the compiled binary and applies the pass rules below, while a probe times writes for [runner storage stalls](#runner-storage-stalls). |
| Retry the failed tests once | Retry of the failed tests | Only after a failed native step, in a [release candidate](#release-retry) or after a recorded [runner storage stall](#runner-storage-stalls) of a pull request or `/ci` run. |
| Record runner storage after the tests | n/a | Ceph batches only, also after a failure. Writes `runner-storage/storage-after.json`. |
| Release the qualification pressure file | n/a | `pressure` storage policies only, also after a failure. Deletes the pressure file only when its device and inode match `storage-pressure.json`. |
| Verify owned Docker resource cleanup | Docker resource cleanup | Runs whenever the baseline succeeded, also after a failure. Waits up to 30 seconds for Ryuk, then fails if new labelled resources remain. Never deletes anything. |
| Show actual failure phases in PR check annotations and summary | n/a | Writes the phase table to the summary and `phases.json`, and annotates failed or cancelled phases. |
| Normalize the scenario history row | n/a | Writes `history-row.json` (see [Scenario history](#scenario-history)). Its failure never changes the job result. |
| Save compile, native and phase results | n/a | Uploads `tag-scenario-<id>-<release>`. |
| Record the failure archive upload | n/a | After a native failure, writes the number of local archive manifests and the upload's outcome and artifact to the summary. |
| Read the scenario history summary | n/a | On failure, reads `summary.json` from the `scenario-history` branch for the next step; a missing branch leaves it out. |
| Identify completed failing tests | n/a | On failure, annotates each failed test or subtest found in `native.log`. |

The job sets `CGO_ENABLED=0`, `TESTCONTAINERS_HOST_OVERRIDE=127.0.0.1` and
`CEPH_TEST_PARALLEL=2`, and uses the latest Go `1.26.x`.

### Reusing the compiled binary

`run --binary <compile-directory>` (and `optional --binary`) executes the
binary that `compile` wrote. Before starting anything it requires a
successful receipt for the same profile and tags, a matching binary sha256, a
matching recomputed build key, unchanged source hashes, and a test inventory
(recorded and from `-test.list=.`) equal to the batch's declared tests. A
failed check never falls back to `go test`. The binary runs in the package
directory with `-test.v -test.count=1` and the batch's `-test.timeout`; a
network-mode entry adds `-test.run` for its `--tests`. `native/report.json`
records `execution: test-binary`, the sha256 and the build key.

Without `--binary`, `run` builds and runs with `go test`. To follow the CI
path locally:

```sh
python3 .github/scripts/tag_scenarios.py compile --category code --batch pure --package ./internal/integration --directory artifacts/c/compile
python3 .github/scripts/tag_scenarios.py run --category code --batch pure --package ./internal/integration --directory artifacts/c/run --binary artifacts/c/compile
```

### Image roles

Ceph batches declare their roles in `//ci:` metadata: `essential`, `client`,
`cephfs`, `rbd-aux` and `rgw`. Ordinary RADOS and RBD use `essential,client`;
CephFS adds `cephfs`, RBD mirroring and cache add `rbd-aux`, and gateways add
`rgw`. An undeclared Ceph profile gets all five; non-Ceph profiles get none.
Only declared roles are prepared, and a missing role is never substituted:
`ceph.Run`, or the feature's own operation, refuses a missing role
(`harness.IntegrationImages` itself only requires the essential image). The optional
`role_routing` and `role_mirror_refresh` batches cover constrained routing
and can be requested with `/ci run`.

### Network modes

A test that can run on the Docker bridge and on the host network declares the
modes with `harness.NetworkModes`, its default first, and runs one subtest per mode:

```go
for _, mode := range harness.NetworkModes(t, "host", "bridge") {
	host, name := mode.Host, mode.Name
	t.Run(name, func(t *testing.T) { /* ceph.WithHostNetwork() when host */ })
}
```

The default is `host` for the RADOS products (`ceph`, `rbd`, `cephfs`),
whose native clients must reach the advertised daemon addresses, and `bridge`
for RGW. A test using a bridge-only feature
(`NetworkConfig.WithSeparateClusterNetwork`, `InterruptNetwork`,
`ApplyNetworkProfile`) declares `bridge` alone or keeps that part in the
bridge subtest.

The planner reads the modes from the call, so they are string literals in the
`Test` function itself, and the files of one batch declare the same modes. A
matrix entry sets `CEPH_TEST_NETWORK`:

| Scope | Entries of a batch |
| --- | --- |
| Development PRs and pushes, CI command (`networks: default`) | One, in the default mode, with all tests |
| Periodic and the release matrix (`networks: all`) | The default entry, plus one per other mode that runs only the mode-declaring tests (`--tests`), named `<batch> (<mode>)` |

A test without `harness.NetworkModes` runs once and ignores `CEPH_TEST_NETWORK`. Run
locally with an undeclared mode, a test skips; with the variable unset, it
runs every declared mode.

### How a batch passes

The native phase succeeds only if `native.log` shows:

- exit status 0;
- exactly one `=== RUN` and one `--- PASS` for every compiled top-level test,
  and no other top-level test;
- exactly one `--- PASS` for every started subtest;
- no `--- FAIL`, `FAIL`, `panic:` or `--- SKIP` line at any level;
- exactly one `PASS` line after all results, followed by one `ok <package>`
  line under `go test`, or as the last line under `--binary`;
- for checker batches, a passing strict checker.

A skipped test therefore fails CI. Tests assert release differences instead
of skipping (see [Writing the test body](testing.md#writing-the-test-body)).

## Runner time budgets

| Job | Limit |
| --- | --- |
| Code checks jobs | 5 to 25 minutes, fixed in `code.yml` |
| Plan job of each runtime workflow | 10 minutes |
| Each batch job | `job-timeout` from the batch's `//ci:` line |
| The `go test` process of a batch | `timeout` from the batch's `//ci:` line |

The planner accepts a process timeout up to 6 hours and a job timeout of 1 to
360 minutes, and requires the job timeout to exceed the process timeout;
batches leave 5 to 15 minutes for setup and cleanup. Run
`tag_scenarios.py plan` to see every budget. Runners are GitHub-hosted
`ubuntu-24.04` machines with 16 GB of memory (`ubuntu-24.04-arm` for the
arm64 cohort). `CEPH_TEST_PARALLEL=2` lets two
opted-in tests run at once in a batch; the rest run sequentially within the
process timeout.

### Runner budget

The account runs at most 40 hosted jobs at once, across all of its
repositories: over three days with 4524 executed jobs in its active
repositories, 40 jobs ran at once for 48 minutes in total and never more.
`tag_scenarios.py` allocates them by what a run is for:

| Run | Allocation | Reason |
| --- | --- | --- |
| Release matrix | Every runner except `OTHER_REPOSITORY_RUNNERS` | It gates a release during a merge window, when no other work of this repository should be in flight. |
| Periodic | At most `PERIODIC_RUNNERS`, and nothing while a Release matrix run is in progress | It searches for flaky tests: slow is fine, taking the account is not. |
| Pull request | No reserved share. Category callers use `PULL_REQUEST_MAX_PARALLEL`. Required Short runs separately. | A pull request validates its own change, and several are open at once. |

| Constant | Value | Meaning |
| --- | --- | --- |
| `RUNNER_LIMIT` | 40 | The measured limit of the account. |
| `OTHER_REPOSITORY_RUNNERS` | 8 | Runners that the Release matrix leaves to the account's other repositories. |
| `RELEASE_CALLER_RUNNER_MINUTES` | short 325, topology 335, multicluster 195, recovery 230 | Measured runner time of one release caller of each category. |
| `ENVIRONMENT_MAX_PARALLEL` | 1 | `max-parallel` of an environment caller. |
| `PERIODIC_RUNNERS` | 8 | Runners that every mode of Periodic holds together at most. |
| `PERIODIC_CALLERS` | 4 | Release callers of a full periodic matrix that run at once (`max-parallel` of the caller matrix). |
| `PERIODIC_MAX_PARALLEL` | 1 | `max-parallel` of each release caller in Periodic. |
| `CAMPAIGN_MAX_PARALLEL` | 3 | `max-parallel` of the representative campaign. |
| `STORAGE_MAX_PARALLEL` | 5 | `max-parallel` of a storage qualification dispatch. |
| `PULL_REQUEST_MAX_PARALLEL` | short 8, topology 3, multicluster 2, recovery 2, environment 1 | `max-parallel` of a pull request's runtime caller of each category. |
| `PULL_REQUESTS_AT_ONCE` | 2 | PRs sharing the category budget, excluding Required Short. |

**Release matrix.** `release_max_parallel` takes the share of 32 runners less
the environment caller, splits it evenly between the supported releases, and
splits a release's part between its four callers in proportion to
`RELEASE_CALLER_RUNNER_MINUTES`, whole runners by largest remainder. With
three releases that is short 3, topology 3, multicluster 2 and recovery 2 for
each release: 31 runners with the environment caller. A new supported release
changes the allocation without an edit here. The runner minutes come from a
Release matrix run in which every job executed (506 jobs, about 3250 runner
minutes): one release's callers took about 325 (short, 51 jobs), 335
(topology, 59), 195 (multicluster, 23) and 230 (recovery, 34) minutes. That
run was bounded at short 3 and one job for each other caller, held at most 19
runners and took 5.86 hours, the serial time of one topology caller. With the
allocation above the callers need about 108, 112, 98 and 115 minutes of
runtime jobs, so a run is expected to take about two hours. The longest job
was 19 minutes, so more runners would shorten it little.

The Release matrix leaves no runner for this repository's pull requests. A
pull request during a merge window is either a mistake or the fix of a defect
that already blocks the candidate; in the second case the candidate's run is
cancelled (see [Candidate failures](releasing.md#candidate-failures)), which
frees its runners.

**Periodic.** A sample runs its chunks one job at a time, so it holds one
runner. A full matrix runs
`PERIODIC_CALLERS` callers at once with one runtime job each beside the
environment caller, five runners; a storage qualification dispatch and the
sample wait in the same concurrency group. The representative campaign has a
group of its own and can run beside a full matrix, so the two add up to
eight. Every run of Periodic first asks whether a Release matrix run is
queued or in progress (`periodic_gate.py --yield-to release-matrix.yml`) and,
if one is, starts no native work; the skipped run is not repeated. Each
chunk of a sample asks again before its native work, because a sample lasts
hours. A Release matrix run that starts during a chunk, or during a full
matrix, runs beside it.

**Pull requests.** The category limits allow up to 16 concurrent runtime
jobs per PR. Required Short can add one more for `daemon_basics`, for a
total of 17. CI measurements include both Short workflows.

`tag_scenarios.py releases --allocation release` fails when the Release
matrix callers could exceed `RUNNER_LIMIT - OTHER_REPOSITORY_RUNNERS`, and
`--allocation periodic` fails when the modes of Periodic together could
exceed `PERIODIC_RUNNERS`. A bound only delays jobs: every entry still runs
with `fail-fast: false`. Batches are not packed into shared jobs.

GitHub does not guarantee start order. When all jobs enter the queue
together, changing matrix order did not reliably move long batches forward.
With eight slots, Short jobs historically started in roughly matrix order.
Only the Short workflow reorders jobs. Release matrix and full Periodic
keep their original order even for the Short category. When the Short
workflow has more jobs than slots, the planner dispatches larger declared
job timeouts first, preserving ties and the original profile inventory.
Compare actual start times and elapsed time with earlier runs before
attributing savings to this order. Replaying release callers longest-first
saved under 1% of wall time and delayed mean completion by several minutes.

To measure runner use, fill a cache from the GitHub API and report offline:

```sh
python3 .github/scripts/ci_measurements.py fetch --cache artifacts/ci-cache --repo <owner/repo> \
  --since <date> --marker <name>=<commit> [--cache-logs N]
python3 .github/scripts/ci_measurements.py report --cache artifacts/ci-cache --marker <name>=<commit>
python3 .github/scripts/ci_measurements.py cohorts --cache artifacts/ci-cache \
  --history <scenario-history checkout> --repo <owner/repo> --output cohorts.json
python3 .github/scripts/ci_measurements.py caches --cache artifacts/ci-cache --repo <owner/repo> --output caches.json
```

`report` matches runs by the current runtime workflow names (`Short` and
the others); a run whose workflow name differs is not counted.

`report` groups executions into cohorts by the newest marker commit their
head contains and gives job counts, runner minutes, wall time, runner
acquisition delay, phase times and simulated makespans. `cohorts` joins jobs
to history rows by repository, run, attempt and job ID and groups them by
configuration (see [Durable history and classification](#durable-history-and-classification));
rows that disagree about one job are listed as conflicts, never merged.
`caches` lists each cache restore, save, import or export with an outcome
taken only from log lines (`--cache-logs` fetches them); a green step is never
read as a hit or a write, and a missing log is `unknown`.

## Periodic runs

Periodic primarily searches for flaky tests and patch-dependent differences.
It fires once a day (`41 4 * * *`, UTC), and every firing draws the same
way: no weekday picks a mode, a pool or a release set. The
scheduled run uses the default branch independently of candidate validation.
No mode starts native work while a Release matrix run is queued or in progress
([Runner budget](#runner-budget)); that firing is skipped.

| Mode | Selection | Invocation |
| --- | --- | --- |
| `sample` | A hybrid draw of release-matrix profiles on three release and image source cells | Every scheduled firing; manual default |
| `targeted` | Explicit source ref, catalogued patch, image source, profile IDs and optional parent tests/network | Manual failure comparison |
| `full` | Every applicable parent on its declared networks on each Periodic representative, plus environment checks | Manual only |
| `representative` | Source-owned representative batches with explicit repetitions | Manual only; default one repetition |
| `storage` | Existing runner-storage qualification | Manual only |

### What a sample draws

**Candidates.** A candidate is one required runtime profile (`short`,
`topology`, `multicluster`, `recovery` and `environment`, the profiles the
Release matrix runs) in one network mode it declares, plus the optional
`process_interruption` batch. The source catalogue and compiled inventory
decide what exists; nothing else adds a candidate. A profile that needs no
Ceph release (`environment`, `process_interruption`) runs on one cell of a
draw, every other drawn profile on each cell. Checker profiles keep their
complete parent set, and an alternate network mode runs only the tests that
declare it, as in the Release matrix.

**Cells.** A cell is a release from one image source:

| Source | Supported release | Other catalogued patch |
| --- | --- | --- |
| `pruned` | The ceph-testcontainers-images role tags the drawn profiles declare | `ceph-testcontainers-all:official-<release>` |
| `upstream` | `quay.io/ceph/ceph:v<release>` | `quay.io/ceph/ceph:v<release>` |

The first cell of a draw is a supported release from either source; the
other two come uniformly from every remaining cell. An aggregate (the
upstream image, or a historical patch) serves the five dependency roles; a
drawn profile that declares an optional role (`mgr-modules`) is left out of
that cell and recorded under `ineligible` rather than run on a guessed image.
A parent whose premise is the essential role image itself is excluded from an
aggregate cell as `role_image_required`, and its siblings still run.
`TestDashboardEssentialMGRRefused` is one: it needs a manager image without
the dashboard module, and an aggregate ships every module. Its refusal is
checked only where the essential role image serves the manager, so an
aggregate cell never counts as that check passing.
The following `release_unsupported` exclusions apply to both sampled draws
and [Periodic full](#supported-releases). Targeted runs keep the requested selection.
The `clock_offset` batch is excluded on Quincy 17.2.0 to 17.2.7 and Reef 18.2.0 to 18.2.2 as
`release_unsupported`: the clock helper's interposer does not load there
(see [Offsetting a MON's wall clock](../guides/fault-injection.md#offsetting-a-mons-wall-clock)).
Quincy 17.2.8 has glibc 2.34. This does not qualify the clock helper.
On all Quincy patches and Reef 18.2.0 to 18.2.2 the planner excludes
`multicluster_topology_cephfs_backup` and `cephfs_mirror_path_fault`
because `cephfs-mirror` has no `cephfs_mirror_peers` counters there, and
`TestCephFSClientMetrics`, because the MDS has no `mds_client_metrics`
counters. Tests that need two filesystems in one cluster are excluded there
for the same reason code: the MON has no `refuse_standby_for_another_fs` flag,
so the fixture refuses the second filesystem. `TestRGWWebIdentity` is excluded
on Quincy and Reef 18.2.0 to 18.2.7, whose RGW checks a token only against the first key
of the provider and does not enforce the registered thumbprint.
`.github/ceph-discovery-images.json` lists every catalogued patch with both
sources, each named by its release tag or marked `artifact_unavailable`;
the inventory refuses any other reference. A cell never falls back to the other source: a missing
image, a refused pull or an unavailable optional contract stays that cell's
outcome. Before freezing a random sample, the planner walks the images reachable
from each selected parent with the same build tags and platform as the job.
Each entry keeps its original draw and a `contracts` record with the eligible
parents and exclusions. An explicit Ceph image already prepared for that cell
can run. A parent requiring another image records `image_conflict`, the
required and selected references and the declaration site. Eligible siblings
still run. The executor checks exclusions against the source again and checks
survivors against the compiled selection. Harness fallbacks use the prepared
roles. Independent helpers still have to pull successfully. Targeted requests
retain their strict preparation checks.

**Precomputed groups.** After a sample, History saves groups of profile
and network keys in [periodic/groups.json](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/scenario-history/periodic/groups.json)
on `scenario-history`, in the same commit as `periodic/counters.json`.
Look up a key in `by_key` to find its zero-based index in `groups`.
The file also records the native estimates and patch reserve.
History estimates a key's native time from its five latest timed starts across
cells (run and attempt, then chunk and cell name). Older projections use
the cumulative mean. An unseen key uses the nearest-rank 90th percentile of
observed means (`UNOBSERVED_QUANTILE`), or 185 seconds when no key has
observations. A timed-out process can take longer than its limit to exit.
Keep its elapsed time in the mean. Every estimate, an unseen key's included,
is capped at the profile's native bound.

Grouping depends only on cost. Allow 120 seconds per cell for module and
image preparation and 40 seconds per execution for compilation, test images
and cleanup. Count release-independent profiles once and others three times.
History keeps the latest five timed starts of directed characterizations
separate from execution counters and ordinary estimates. Each directed
execution uses the capped mean for its exact release, image source and entry
ID, falling back to the profile estimate without observations. Reserve space
for the most expensive patch characterization on each cell.
Place keys in decreasing cost order into the first group with room. A key
larger than this conservative allowance gets its own group and can still
run when the selected patches leave enough room.

**Hybrid draw.** Sample plan checks that the saved groups cover every
current key exactly once and match the catalogue, costs and budget. It
rebuilds them once per firing if they are missing or stale, so new tests
participate immediately. It checks both directions of the index.

Each chunk picks one key and takes its whole group. Of six chunks,
`round_half_up(3 × 6 / 5)` (four) choose a key uniformly, and two take
the lowest execution counter with random tie breaking. The seed shuffles
these slots and the execution order. A key in a larger group has the same
chance to lead a random draw as a key in a smaller one. A key can lead
only if it runs as a drawn entry on at least one cell with eligible images.
When a key is excluded everywhere, the other members keep their own places
in the draw order.

**Chunk cost.** Check the group against the actual cells. Omit entries
excluded from aggregate cells. When the draw already supplies a patch
characterization, charge it once using the exact release, image source and
entry ID estimate if available. The execution still counts toward the drawn
key's counter. If the total exceeds the budget, try the next group. Leave
unused time free once a group fits.

The plan records these allowances and the estimated total under `selection`.
At most 70 minutes of work fit. Reserve 40 minutes for the widest cell
admission check (20 minutes native, 120 seconds cleanup and 570 seconds
setup) plus 8 minutes 30 seconds for runtime variation. These are planning
estimates. The worker still checks the actual time left and records
`budget_not_started` separately from native and cleanup failures.

**Chunks.** A sample firing draws `CHUNKS` (6) bundles of three cells each,
in turn from one random state. Balancing uses the counters plus the
starts already planned by earlier chunks. A targeted run
is one chunk.

**Execution counters.** One counter is the number of native starts of a
candidate, on any cell, in a `sample` draw: a start whose native checkpoint
was reached counts whether it then passed, failed or timed out; a candidate
that was planned but never started, failed preparation or was cancelled
before native work does not. Directed characterizations and `targeted` runs
add nothing. Completed and passed results stay in the receipts. The
`History` job recomputes `periodic/counters.json` on `scenario-history` from
every stored cell receipt, each read once, so collecting the same receipt
again adds nothing and a history job that lost the push race and retried
recomputes with the other run's receipts included. `Sample plan` reads only
that projection. A candidate without a row starts at the minimum counter of
the current candidates that have one (zero when none has), one baseline for
every new candidate of the draw. Each cell plan records that starting value
under `initialized`, and the projection keeps it as the row's `baseline`
from the candidate's earliest started execution, so the counter a draw uses,
`baseline + attempts`, continues from it instead of falling back to the
candidate's own few starts; `attempts` stays the actual number of starts.

Counters order the draw and nothing else. A row for a deleted or renamed
profile is ignored; a renamed or regrouped profile is a new candidate. When
the branch has no projection the draw is the normal first one; when it cannot
be read or interpreted the plan records `unavailable` or `invalid`, draws
every candidate at an equal counter and states that the balancing share was
not applied. Neither ever fails planning, a native test or Required CI. The
plan records the seed, the counter status, the snapshot and baseline, the
expected costs, the selected key (`anchor`), its group and whether the
groups came from history or were rebuilt.

### Frozen plan and bounded execution

`Sample plan` freezes the exact checkout SHA, each cell's release, image
source and references (tags), parent test names, tags, network modes and the
selection record above. It resolves no image: the worker pulls the tags, and
Ryuk and the images the tests name themselves, when it runs. The run
identity seeds the draw, so later runs can select a different combination
even at the same source SHA. The plan holds every chunk and is uploaded as
`periodic-plan-<run>-<attempt>` before `Sequential sample` starts, and
`Sample plan` names that attempt in its outputs. The plan is kept for 30
days, as long as GitHub allows a failed job to be re-run. A re-run of failed jobs
keeps a successful `Sample plan` job of an earlier attempt with its outputs
and its plan, so `Sequential sample` downloads the plan of the attempt that
`Sample plan` names and runs the same frozen chunk again; its receipts and its
`periodic-sample-<run>-<attempt>-<chunk>` artifact carry the attempt that
executes it. That artifact is kept for 30 days too: `History` reads it, and a re-run
of a failed `History` keeps a successful `Sequential sample` of an earlier
attempt. Every native case consumes that plan and the compiled binary's
existing source/inventory receipt; an unknown test, expanded timeout or
changed source, image source or reference is refused. The worker records the
actual native build string and local image/platform IDs before tests.

`Sequential sample` is a matrix of one job per chunk with `max-parallel: 1`
and `fail-fast: false`. A job executes the cells of its chunk sequentially,
with independent test-owned fixtures. There is no shared-cluster manager. Module/image preparation is
amortized; verified binaries can be reused only for the same source profile
in this job. Only inadequate disk admission permits the existing standard
hosted cleanup; sufficient headroom causes no deletion. Every actual Docker
storage filesystem must pass admission, including post-image and per-batch
checks. A dirty cleanup stops further native admission in that job; the next
chunk starts on a fresh runner. The executor never prunes other resources.

The cells of a chunk share one 110-minute deadline; the executor reserves cleanup time,
and does not start a case without its full bounded native window. A case has
at most twenty minutes and no more than its source timeout. A case that times
out, skips, panics or fails its existing completion/checker assertions
remains failed or incomplete. The source timeout and complete compiled
inventory of ordinary CI are unchanged.

### Cadence and volume

| Setting | Value |
| --- | --- |
| Firings | 1 a day (`SCHEDULE_CRON`, `FIRINGS_PER_DAY`) |
| Chunks a firing | 6 (`CHUNKS`), one job each, one at a time |
| Cells a chunk | 3 (`CELLS`): one supported release, two from every cell |
| Reserved headroom per chunk | 40 minutes (`HEADROOM_SECONDS`) |
| Overhead per execution | 40 seconds (`ENTRY_OVERHEAD_SECONDS`) |
| Overhead per cell | 120 seconds (`CELL_OVERHEAD_SECONDS`) |
| Fallback native estimate | 185 seconds (`FALLBACK_NATIVE_SECONDS`) |
| Deadline a chunk | 110 minutes |
| Runners at once | 1 |
| Runner minutes a firing, upper bound | 755: release yield 5, plan 15, six workers of 120 (upload margin included), history 15 |
| Runner minutes a day, upper bound | 755 (5285 a week) |

Native times vary. The measured median start is under two minutes, but
a tenth take over six and the longest twenty. The receipts show preparation (modules and
image pulls) of 6 to 42 seconds a cell, compilation of a few seconds a
profile, and plan and history jobs of under a minute each. GitHub can
create a scheduled run hours late or not at all, so one firing a day
carries the volume; splitting it into chunks keeps the deadline of each
job, and the share of drawn work left unadmitted at it, the same as a single
small firing, and keeps every job far below the six-hour limit of a hosted
job. History collects all chunks once, after the last one. The upper bounds are what
the workflow timeouts allow, not a measurement; queue and dependency delay
are separate. Full and repeated manual investigations keep their own bounds.

### Selection, evidence and failure routing

A Go-process start checkpoint distinguishes an actual native attempt from a
preparation failure or cancellation before execution. Native failures, timeouts,
incomplete work, unavailable artifacts, ineligible environments and
[runner storage stalls](#runner-storage-stalls) remain separate outcomes. The first failure remains recorded; there is no automatic
retry until green. Dirty cleanup stops the remaining cells too.

A random cell with no eligible parents reports `no_eligible_work` without
pulling images or claiming a start. Eligible work that finishes with exclusions
or native characterizations reports `completed_with_differences`. Both can
complete a job. Read the exclusions and each entry's `observations` in the
receipt for the remaining gaps. Partial profiles receive no whole-profile
counter or timing credit.

The plan names the operations to observe before execution. For AES256K, the
cipher and Messenger profile tests check key type support directly. Profiles
that cannot use AES256K verify the refusal and exercise AES before recording
the result. This also applies to the RADOS mutation profile. The plan requires
evidence for each selected case, including both address families and the
selected CRC network. Only a successful parent with complete, consistent
evidence can report `unsupported_capability`. For the
two directed schedule builds, the executor checks the client and control
builds and every case exit code. Empty-policy malformed removals must return
0 on the observed 19.2.2 build (`known_defect`) and 22 on the observed
19.2.3 build (`matched_refusal`). Other builds have no rule: the entry's
`observations` records `observed`, which compares nothing, and a passing entry
stays `passed`. A changed build in a bound cell, unexpected outcome,
missing evidence or failed control fails the sample.

Frozen plans and packed receipts live under `periodic/` on the existing
`scenario-history` branch, keyed by run, attempt, chunk, release and image
source (`<run>-<attempt>-c<chunk>-<release>-<source>.json`), with a separate
bundle receipt for each chunk retaining unstarted cells. They retain the source and build identities, the
image source and references with what the engine reported for them, the
bug compatibility selection, the selected tests and the
preparation/native/cleanup outcomes. They are not
ingested as full-profile passes by the ordinary same-configuration
classifier. Every execution uses its selected source; an old SHA is not held
while waiting for coverage. A sample is never proof that current main passed
every release, source or profile.

Discovery and targeted runs cover Quincy 17.2.0–17.2.8, stable Reef 18.2.0–18.2.8, Squid
19.2.0–19.2.8, Tentacle 20.2.0–20.2.6 and Umbrella 21.2.0–21.2.2. A draw does not
change support policy. Reef 18.2.3 was retagged as 18.2.4 before release,
so the series has eight stable patches. All eight are eligible from both
the upstream image and the published pruned aggregate.
All nine Quincy patches have the same two sources. Pacific and older lines are outside both pools.
Each cell keeps one release for every role/client.
Only linux/amd64 executes by default; arm64 manifest availability is not native
arm64 validation. Umbrella's official amd64 images require x86-64-v3; a failed
CPU/platform preflight is an environment result, not a Ceph failure.

A parent that a [known release issue](../guides/known-release-issues.md)
makes fail on a historical patch stays a failure of that patch's cell.
Periodic neither excludes it nor turns it into a characterization by its
release: a known refusal needs the preselected characterization described
above. `TestMultiClusterRGWZonegroupsAndRemovalTopology` and its host-network
variant fail at the `eu` bucket create through a non-master zonegroup on
Reef 18.2.8. Squid 19.2.0 to 19.2.2 share the forwarding defect
([forwarded bucket create](../guides/known-release-issues.md#a-bucket-create-forwarded-to-the-metadata-master-before-squid-1923)).
Compare such a failure with the entry before opening an issue: a different
step, response or release is a new difference.

Two directed characterizations ride on their patches whenever a draw takes
them, outside the counters. The `discovery_schedule` characterization on
19.2.2/19.2.3
(`rbd_schedule_remove`) records
malformed schedule removal with empty and populated schedules for both
`rbd_support` schedule handlers, trash purge and mirror snapshot, which share
one removal path. It asserts the refusal with a schedule present and preserves
native exit codes and unchanged-state controls in the durable receipt:
characterizing an old success on invalid input is not claiming that behavior is
correct. A cell on 19.2.5/19.2.6/19.2.7/19.2.8 also runs the RGW multisite bootstrap
contract (`TestMultiClusterRGWMultisite`).

A patch whose official images carry a registered Ceph bug compiles every
binary of its cells with that bug's tag (`BUG_COMPATIBILITY` in
`periodic_selection.py`); the cells of every other patch keep the ordinary
build. Quincy 17.2.2 selects
[`ceph_bug_55304`](../guides/bug-compatibility.md#ceph_bug_55304)
to keep the MGR from opening the affected SQLite database.
Squid 19.2.6 selects
[`ceph_bug_79803`](../guides/bug-compatibility.md#ceph_bug_79803) for
CLI bootstrap and
[`ceph_bug_74579`](../guides/bug-compatibility.md#ceph_bug_74579)
for outbound signing by secondary gateways
([known release issues](../guides/known-release-issues.md#a-secondary-zone-cannot-pull-the-realm-on-squid-1926)).
The plan, the cell receipt and its bundle row record the selection beside the
images, and the plan and outcome job summaries show it. A multisite failure on
19.2.6 is a meaningful difference like any other, including `radosgw-admin`
exit 13 on the secondary with a 403 for `GET /admin/realm` in the master
gateway log, which means the compatibility path no longer works there.

Investigate meaningful differences with scoped issues. Preserve the first
failure, then compare the same test at the recorded source with an adjacent
patch, the other image source or a control. No automatic full-matrix
expansion, retry-until-green, support-policy change or compatibility
workaround follows a sample result.

```sh
# Profile IDs come from the plan or the source-owned vocabulary.
gh workflow run "Periodic" -f mode=targeted -f ref=<original-sha> \
  -f patch=19.2.2 -f source=upstream -f profiles=<exact-profile-id> -f tests=<parent-test> -f network=host
gh workflow run "Periodic" -f mode=targeted -f ref=<same-original-sha> \
  -f patch=19.2.2 -f source=pruned -f profiles=<same-profile-id> -f tests=<same-parent-test> -f network=host
# Complete release work is explicit:
gh workflow run "Periodic" -f mode=full
```

The requested source must contain these planning/execution tools. A
source whose planner names no chunks freezes one bundle, which one job runs
with that source's executor. Local
`periodic_execute.py execute --trial` records working-tree provenance rather
than claiming a verified Git checkout. Measure downloaded packed receipts with
the existing tooling:

```sh
python3 .github/scripts/ci_measurements.py periodic --receipts <artifact-directory> --output <report.json>
```

This reports observed preparation/compile/native times per cell; shared
runner allocation and queue timing remain unknown in these receipts. Only
receipts of the current sample schema are measured. A receipt of an earlier
schema is skipped with a note on standard error and listed under `skipped`;
a current receipt that fails validation stops the report.

### Supported releases

`LINES` in `.github/scripts/run_image_matrix.py` gives each line one
representative with published role images. The first qualifying row is the
ordinary default. Candidate and manual Release matrix runs use only rows
with `qualifies=True` (`SUPPORTED_RELEASES`), currently Tentacle 20.2.6,
Umbrella 21.2.2 and Squid 19.2.8. Periodic full uses every row, including
Quincy 17.2.8 and Reef 18.2.8. The separate representative campaign and storage dispatch
still take a supported release. Targeted runs take an exact inventory patch.

Compare the two full plans offline with these commands.

```sh
python3 .github/scripts/tag_scenarios.py releases --scope all --allocation periodic --check-prefix 'Periodic'
python3 .github/scripts/tag_scenarios.py releases --scope all --allocation release --check-prefix 'Release matrix'
```

Each release and category becomes a `<Codename> <category>` call of
`tagged-runtime.yml`; `environment` needs no release and stays a separate
job. Release matrix requires every profile on every qualifying release
exactly once. Periodic full applies the same release limits as sampling
after expanding network modes. The release report and each caller's
`tag-plan.json` list `release_exclusions` by release, batch, network, parent
and missing prerequisite. The coverage digest includes those exclusions.

On 17.2.8 the two CephFS mirror batches have no runnable parents. They
contribute no runtime cells. The two filesystem isolation tests, MDS
client metrics test and RGW web identity test are omitted only where
selected, including both networks for web identity. Each mixed batch
keeps its other tests. An empty network entry is never dispatched.
`tag-dispatch.json` records the dispatched selections, and the runtime
job checks them again before execution. `test_scenario_shards.py` checks
the generated selections offline.

For a patch update or new line, check the images repository's
`image/releases.json` published roles or successful promotion indexes,
including the official `mgr-modules` role. Build inputs alone do not prove
publication. Update the representative or add a row in `LINES`. Keep prior
patches in `.github/ceph-discovery-images.json`, recording each source by
tag or as `artifact_unavailable`. Keep the `release` choices in `periodic.yml`
and `arm64.yml` aligned with the qualifying rows. After confirmed EOL,
set the line's `qualifies` flag to false and update those choices. Keep
the row and inventory for Periodic full and historical sampling. An
estimated date never changes the selection. For a new major
release, also update every release-limited row of the test expectation table
(see [Release differences](testing.md#release-differences)).

Review a patch update in three groups.

- **Defaults.** If the default changes, update the row order, both dispatch
  defaults and every `inputs.release` fallback, the `tagged-runtime.yml` and
  scenario-images defaults, and the harness aggregate (`defaultImage`).
  Review the go-ceph probe's client and runner images and general examples in
  [Best practices](../best-practices/README.md) separately.
- **Independent checks.** [Run `make pre-push`](testing.md#local-checks-without-docker).
  Its `test_scenario_shards.py` suite compares workflow choices and defaults
  with the table. Keep the explicit expected default and caller cases
  independent of the table, including a release that must be rejected.
- **Native evidence.** Preserve historical observations and pinned upgrade
  pairs. Extending a timing profile in CephFS, RBD mirror or RGW multisite
  to another patch requires fresh native results for that profile. Keep
  previously qualified patches in its checks and documentation.

### Role images of a run

CI is a consumer of the published role images like any other: it selects
them by tag, and it keeps no digest of them
([image references](module-contracts.md#image-references)). A compatible rebuild
that ceph-testcontainers-images publishes under the same tag needs no change
here. The next job that pulls the tag uses it.

- `image_references` in `.github/scripts/run_image_matrix.py` names the
  images: `ghcr.io/jsyoo5b/ceph-testcontainers-<role>:<variant>-<release>`,
  with `all` for the aggregate. The internal test aggregate uses
  `ceph-testcontainers-all:official-20.2.6`.
- Each runtime job pulls the tags of the roles that its batch declares
  (`image_roles`) and runs the tests by those tags. A role that no selected
  batch uses, such as the optional `mgr-modules` when its tag is
  unavailable, is never asked of the registry and cannot stop the run, and a
  Docker-only batch asks nothing.
- Nothing resolves a tag to a digest before the jobs start, and no workflow
  input carries one. A tag republished while a run is in progress therefore
  reaches the jobs that pull it afterwards, a job that is run again later
  included. The jobs of one run can so differ in what they ran, and each
  says what that was.
- Each job records what it ran: `scenario-images-*/summary.json` has, for
  every role, the tag it prepared and what the engine reported for it (the
  local image ID, any registry digests and the platform child).
  `test-images/summary.json` has the same for Ryuk and for every image a
  test names itself. These are observations of that job. A history row
  takes the image IDs from them, so attempts on different builds of one tag
  count as different configurations (see
  [Durable history and classification](#durable-history-and-classification));
  nothing else reads them, and an image without a registry digest (a tag
  pulled through a mirror, a local build) is recorded with an empty list and
  runs like any other.
- A periodic sample cell on a supported release's pruned source references the role tags that
  its selected entries declare, with essential always among them, pulls
  each once, in its single job, and records the same observations in its
  `images/summary.json`.
- The module takes no part in this: it resolves no tag, enforces no
  freshness and reports no identity.

### Release candidate validation

The release matrix runs for each PR targeting `main` or
`support/*` and for a push to `main` or `support/*`; a publication push that
is the merge of a validated promotion PR [reuses that PR's run](#promotion-reuse).
The feature candidate is the develop-to-main promotion PR. A reviewed
correction merged to develop emits `synchronize` and runs the entire matrix
for the new test merge, without a candidate-ref update PR. Freeze unrelated
develop merges during this window. The `release/*` namespace is unused;
published-line maintenance uses `support/*`. See the [branch flow](git-flow.md).
It runs the environment profile and the required release-bound profiles on
every supported Ceph release. Neither documentation-only selection nor an
ordinary development PR changes this matrix. The target-specific check (for example,
`Release candidate validated (main)`) gives each branch rule a single
result for its own complete matrix. A manual dispatch emits a different
check name. The six Code checks also apply to each candidate.
A support line requires that result on an up-to-date head;
`main` does not, because each promotion leaves a merge commit that only
`main` has, and the push validation of the actual merge checks it against
the tested commit instead ([branch rules](git-flow.md)).

For publication, verify the push event, protected branch, candidate SHA,
workflow identity and successful required jobs. A PR test-merge run
qualifies that proposed merge. Tag the protected commit only after its own
validation succeeds, by its own matrix or by a verified
[promotion reuse](#promotion-reuse). See the
[branch rules](git-flow.md).

### Promotion reuse

A promotion PR to `main` or a patch PR to `support/X.Y` runs the full matrix on GitHub's test merge. The
protected merge that follows usually has the same tree and the same two
parents, and a second matrix on its push would test the same content again
with hundreds of native jobs. The push run therefore asks first whether the
promotion run already qualifies the pushed commit:

1. `Releases` plans the matrix as always and writes its coverage: the
   required cells, the image references, and one digest of both. It
   uploads the coverage as `release-coverage-<attempt>` and names that
   attempt and the digest in its outputs. A re-run of failed jobs keeps a
   successful `Releases` job of an earlier attempt with its outputs and its
   artifact, so both receipt jobs read the coverage of the attempt that
   `Releases` names, not of their own attempt. They read it through the
   API and use it only when it is the one live artifact of that name in
   this run, belongs to this run's head, proves the required coverage and
   has the digest that `Releases` reported. Otherwise `Candidate receipt`
   fails before it records anything, and `Promotion reuse` runs the full
   matrix with the reason.
2. On a production or support PR, once its target-specific candidate gate has
   passed, the `Candidate receipt` job writes the artifact
   `release-candidate-receipt-<attempt>` with two files. The receipt names
   the commit that the workflow checked out with its tree and parents, the
   PR, its head and target, the run and attempt, the coverage, the image
   references and the jobs whose first failure a
   [release retry](#release-retry) passed. The evidence file holds the
   history row of every runtime job (what it checked out, built and pulled,
   the image IDs and digests it resolved, each phase's result, its cleanup
   check and the hashes of its logs and reports) and the report of each
   retry. The jobs' own artifacts expire after 7 to 14 days; the receipt and
   this evidence are kept for 90.
   The job lists attempt jobs with `per_page=50` and follows every page;
   an API failure prints the CLI diagnostic, including its HTTP status. Only on HTTP 5xx does it restart pagination with 30, then 10 jobs per
   page, discarding partial results. Other errors fail immediately; three
   failed page sizes stop the read. It fetches artifact rows
   through the API, page by page, because a
   release run writes more artifacts than `actions/download-artifact`
   lists, and it fails when the record does not account for every runtime
   job or the checked-out commit is not a merge of two parents. The gate's
   result stays as it is; the failed job says before the merge that the
   push will run the full matrix. In a re-run attempt it accounts for the
   jobs carried over from earlier attempts
   ([re-runs](#edits-re-runs-and-duplicate-runs)).
3. On a push to `main` or `support/X.Y`, `Promotion reuse` runs
   `.github/scripts/promotion_reuse.py verify` and writes
   `promotion-reuse-receipt-<attempt>` with its decision and, on a reuse, its
   own copy of the evidence file.

The push reuses the promotion run only when all of this holds:

| Check | Source |
| --- | --- |
| The pushed commit is a merge of two parents, the merge commit of exactly one merged PR that targeted this branch from a branch of this repository, and its second parent is that PR's head. | Repository and PR API |
| The newest pull request run of `release-matrix.yml` for that head whose latest attempt passed and ran the target's `Release candidate validated` job is of that head branch and repository, and every other job of that attempt succeeded. | Actions API |
| That attempt's candidate receipt exists, is not expired, and names the same run, attempt, PR, target and head. | Artifact |
| The receipt's tested commit, read from the repository, has the tree and parents that the receipt records, and they equal the pushed merge's tree and parents. | Repository API |
| The receipt's coverage digest, cell and caller counts and image references match the pushed tree's `Releases` report. | This run |
| The evidence file is the one that the receipt records, and it has exactly one unaltered history row for every runtime job that the latest attempt stands for: a job carried over from an earlier attempt by the row of the job that executed it. Each row is of this run and the tested commit, has complete records and a passed cleanup check, names the images it ran if it needed Ceph, and either passed or failed only its native phase and passed its one retry, by the retry's own report and the job's retry step. | Artifact and Actions API |

A live receipt therefore never qualifies a run by itself. Without the
evidence file, or with an entry that is missing, foreign, altered, failed or
uncleaned, the full matrix runs. The run's shorter-lived artifacts are not
read, so their expiry changes nothing.

The run's reported head alone proves nothing about what was tested; the
receipt's tested commit, checked against the repository, does. The receipt
is trusted because the workflow that wrote it came from the merged PR's head
merged into the protected branch. A failed retry, a cancelled or incomplete
run and a skipped job never qualify.

When the push reuses the run, the runtime and environment callers are
skipped and `Release candidate validated (main)` passes on the reuse receipt.
In every other case, including an unreadable fact, an expired receipt or a
failure of the `Promotion reuse` job itself, the full matrix runs and the
gate needs it to pass; the reuse receipt then lists the reasons. On a reuse
the receipt also summarizes what the jobs ran: every image reference with
the image IDs and digests it resolved to, and the Go toolchains. The full
native logs are not kept beyond their own artifacts' retention; the evidence
holds their hashes.

#### Edits, re-runs and duplicate runs

GitHub evaluates a required check by the newest check of that name on the
head commit. A later run on a qualified head can therefore replace a passed
`Release candidate validated (<target>)` result, even when the earlier run
stays valid.

Editing a promotion PR's title or body starts no Release matrix run.
The existing gate and any qualification in progress stay in place.
A base change also starts no run.
After retargeting, close and reopen the PR or push a commit to qualify the new target.
Require a fresh `Release candidate validated (<target>)` for the new base and test merge, even on an unchanged head.
Promotion reuse selects the newest run of the head whose latest attempt passed and ran the target's gate.

Re-running jobs of a promotion run, the gate alone included, creates a new
attempt. The jobs that it does not re-run are carried over from the attempt
before under new job IDs, while their history rows keep the IDs of the jobs
that executed. `Candidate receipt` runs again with the gate and writes
`release-candidate-receipt-<attempt>` for the new attempt. It follows each
carried-over job back to the job that executed it, by name, conclusion,
start and end times, runner and steps, and accounts for that job's row. A
carried-over job that matches no single earlier execution counts as the new
attempt's own, so its missing row refuses the record. The row of an
earlier execution is set aside only for a job of the same name that the new
attempt ran instead, one row for each such job: each re-run job needs its
own row showing a qualifying execution, and a failed re-run job also fails
the gate and the attempt. The row of a job that the new attempt neither
carries over nor re-runs stays and refuses the record. Re-running the gate
of a passed run therefore keeps its qualification, and the publication push
reuses the new attempt.

An unwanted run on a qualified head, such as one started by closing and
reopening the PR, takes over the gate's result, and cancelling it makes the
gate fail. Delete it instead: cancel it first if it is still in progress,
then delete it.

```sh
gh run cancel <run-id>
gh run delete <run-id>
```

Deleting a run removes its checks, so the gate shows the qualifying run's
result again. Re-running only the gate of the qualifying run after the
unwanted run has ended also restores it, with a new receipt. Promotion reuse
itself needs neither: it skips failed and cancelled runs.

#### Rehearsing a promotion

The reuse path only runs for a protected merge, so it cannot be tried on a
feature branch, and trying it first on a real promotion would make a release
the test. The branch `rehearsal/promotion` exists for that: `release-matrix.yml`
treats a PR to it and a push to it as it treats `main`, with the gate
`Release candidate validated (rehearsal/promotion)`, and
`promotion_reuse.py` applies the same checks. A receipt names its target, so a
rehearsal never qualifies a push to `main`, nor the reverse. Nothing is tagged
or published from the branch, and no other workflow runs for a push to it.
A PR to it also starts `Structural review evidence`, which runs for every PR
and is followed by `Structural review comment`, and it starts `ARM64` when it
changes a path that `arm64.yml` lists. None of them is part of the
qualification: the gate and the reuse decision read only the `Release matrix`
run.

A rehearsal tries the candidate record and the reuse decision, not the
coverage of a release, so its matrix is small: `tag_scenarios.py releases
--scope rehearsal` plans one caller, `REHEARSAL_CATEGORY` on the current
release, beside the environment caller. A run takes minutes instead of
hours. What only the size of a release run shows (its number of artifacts,
its runner demand) is not rehearsed: for the runner demand dispatch
`Release matrix` by hand, and check the record of a large run by recording
it again from a depth-1 clone of its tested commit with
`promotion_reuse.py record`.

The branch is not kept. To rehearse a change of the receipts or the reuse
decision:

1. Create `rehearsal/promotion` at the base to promote onto, with a ruleset
   for it alone that requires a pull request and forbids deletion and
   non-fast-forward pushes.
2. Push the commit under test to a branch of its own and open a PR from it
   to `rehearsal/promotion`, before that commit is the head of any other
   open PR. Two open PRs with one head commit make the checks that publish
   to the PR of a commit (the structural review comment) refuse. When the
   gate has passed, check that `Candidate receipt` succeeded and wrote
   `release-candidate-receipt-<attempt>`.
3. Merge the PR with a merge commit. The push run must end with
   `Promotion reuse` successful, the runtime and environment callers skipped
   and the gate passed, and its `promotion-reuse-receipt-<attempt>` must say
   `reused` and name the PR's run.
4. For the other path, merge a second PR whose Release matrix has not passed
   (cancel it first). The push run's receipt must say `full-matrix` with the
   reason, and the callers must start; cancel that run once they have.
5. Delete the ruleset and the branch.

Support merges use the same receipt proof, with their own target-specific
gate. A main receipt cannot qualify support, nor can a support receipt qualify
a different line. The six Code checks always run on the pushed commit.

### Release retry

A release candidate is judged by more than five hundred native jobs, and the
validation passes only when every one of them does. A rare intermittent
failure in any of them would block every candidate. Each job of a release
matrix (a caller with `require_profiles`) therefore runs the parent tests
that failed once more, in the same job and on the same runner, and the job's
result is that second run's:

- `tag_scenarios.py retry` reads the first run's `native/report.json` and
  `native.log`. It retries only a failure of named tests
  (`native-test-failure` or `native-registry-transport`) whose process
  ended as Go ends failed tests: exit status 1 and a final `FAIL`. It
  refuses one after a build or process failure, a skipped test, a panic, a
  fatal runtime error or a signal (any of which can end the binary or crash
  it beyond its failed tests), or a parent that neither failed nor passed. A checker profile retries its whole run, because its checker
  validates one complete run.
- Before it starts it waits up to 120 s for the first run's testcontainers
  containers, Ryuk aside, to be gone.
- Its timeout is the profile's process timeout, bounded by the second budget
  that the job keeps: a release job's `timeout-minutes` is
  `retry_job_timeout`, twice the source's `job-timeout` up to 360 minutes,
  and the retry uses what lies beyond `job-timeout`, less five minutes for
  the steps after it.
- The retry writes `native-retry/report.json` and its run under
  `native-retry/attempt/`. The first run's receipts stay in `native/`, the
  history row records the first failure, the native phase annotation becomes
  a warning, the failure reports still run, and the artifact is kept for 14
  days.
- A refused or failed retry fails the job. The owned-resource cleanup check
  runs after the retry and covers both runs.

A first failure that its retry passed is still a failure of that test. It is
recorded in an issue like any other (see
[Releasing](releasing.md#candidate-failures)), and it does not block the
candidate. Pull request runs and the CI command retry only after a recorded
[runner storage stall](#runner-storage-stalls). Periodic never retries.

### Runner storage stalls

The storage of a hosted runner can stop completing writes for several
seconds. MONs then miss their leases and commands time out, although the test
did nothing wrong. Every native run on a hosted runner therefore records write
latency beside the tests. Each run handles a failure by that record:

| Run | No recorded stall | A recorded stall during every failed test |
| --- | --- | --- |
| Release matrix | [Release retry](#release-retry) | The same retry, with the record in its evidence |
| Pull request, `/ci` | Fails | Runs the failed tests once more, by the rules of the release retry |
| Periodic | Fails | Fails as an infrastructure stall, without a retry |
| Push to `develop`, other manual or scheduled runs | Fails | Fails, with the stall in the job summary |

Periodic looks for flaky tests, and a retry would hide them. A stall there is
classified `runner_storage_stall` and is not a pass. In a sample, the entry's
sample stays incomplete. In a full or representative run, the job fails, and
the [durable history](#durable-history-and-classification) keeps the first
failure but leaves the attempt out of the scenario outcomes.

**The record.** `runner_stall.py` overwrites one 4 KiB block with `fdatasync`
once a second, on the filesystem of Docker's data root. The block is already
allocated, so the write itself forces no journal commit, which would include
other files. While a container has an `io.max` limit, a journal commit can
wait for the throttled data of that container, and the probe would wait with
it. The probe therefore skips its write then and counts it in
`skipped_while_limited`. It also looks for a limit once a second during a slow
write, and drops the write if it finds one (`discarded_while_limited`).
`native/report.json` keeps the number of samples, their
median, 99th percentile and maximum, and every sample of at least 0.5 s with
its time, under `write_latency`. The probe writes 4 KiB
and uses about 1 ms of CPU time a second.

**The threshold.** A sample of at least 5 s (`STALL_SECONDS`) is a stall. On
hosted runners, 22 batches other than `io_limit` gave 5585 samples with a median
of 0.2 ms and a maximum of 0.24 s. They included OSD benchmarks, full
filesystems, memory pressure and several clusters at once. `io_limit`, which
throttles an OSD to 4 KiB/s, stayed below 0.02 s in six runs on three releases
and passed. The known
runner stalls of measured length lasted 11 to 17 s, and 5 s is also the MON
lease and a common connect timeout. A failure during a shorter stall stays an
ordinary failure.

**The verdict.** `runner_stall` in the same report says whether a failure is a
stall and why not. It is one only if:

- the record is complete: no write failed, and the last one finished within
  25 s after the tests. A missing or incomplete record means no stall;
- a sample of at least the threshold overlaps the run time of every failed
  test. A failed test with failed subtests is judged by those subtests. A stall
  before the test, after it or in a passing sibling does not count;
- the test process neither panicked nor timed out.

A stall also writes `native/runner-stall.json`, which is what lets the workflow
continue to the retry. The job summary lists the slow writes of each failed
test, or says why the failure is not a stall. The first failure, its record and
the history row stay as they are when the retry passes. A failed or refused
retry fails the job.

### Representative campaign

The campaign repeats a source-owned set of batches on one pinned commit to
build same-configuration pass and fail records. The set is
every batch whose `//ci:` line declares `representative=<theme>` (see
[Testing](testing.md#batches-and-the-ci-line)); `plan --representative` fails
if a theme (`topology`, `auth`, `mirroring`, `recovery`, `flaky`) has no
batch.

It runs only through an explicit dispatch with mode `representative`:

1. `Pin` resolves the commit (the `ref` input or the run's commit).
2. `Representative` calls the template with `category: representative`. Each
   entry repeats `repetitions` times (default 1, at most 10) as separate jobs
   named `<batch> #<n>`, artifacts ending in `-r<n>`, each checking out the
   pinned commit and pulling the role tags of the release. History rows
   carry `repetition_id` `<n>` and the image IDs each attempt ran, so a tag
   rebuilt during a campaign splits its attempts into two configurations
   instead of mixing them.
3. Every attempt keeps the normal completion, no-skip and cleanup proofs;
   nothing is retried.

A campaign is bounded at 100 jobs and 3000 summed `job-timeout` minutes, does
not count as a matrix execution for the gate, and has its own concurrency
group.

```sh
gh workflow run "Periodic" -f mode=representative -f repetitions=5 -f release=19.2.8
gh workflow run "Periodic" -f mode=representative -f ref=<commit>
```

`ref` must contain the campaign tooling, because every job runs the pinned
commit's scripts. A pinned commit other than the dispatched one runs in the
`selected-representative` job, whose [cache token](#cache-access) cannot
save.

## Native ARM64 cohort

The ARM64 workflow runs a small source-owned cohort on a GitHub-hosted native
ARM64 runner (`ubuntu-24.04-arm`) with the `linux/arm64` children of the
published role images. A batch joins it with `architecture=arm64` on its `//ci:` line
(see [Testing](testing.md#batches-and-the-ci-line)). The cohort is
`default`, `network_faults` and `clock_offset` of `./internal/integration`:
cluster startup and bootstrap failure cleanup, the Ceph tools in the role
containers, pool and placement observation, the netem helper image, and the
clock helper's interposer in MON daemons. The cgroup and device-mapper
recipes stay out of it until their host prerequisites are established on
that runner.

```sh
python3 .github/scripts/tag_scenarios.py plan --architecture-cohort --goarch arm64 --output plan.json
gh workflow run "ARM64" [-f ref=<commit>] [-f release=21.2.2]
```

The workflow calls the template with `category: architecture` and
`goarch: arm64`, on the default release; a dispatch's `release` input selects
another supported release of the arm64 role images and never changes the
cohort. The cohort plan claims only its batches (`coverage_scope`
`architecture`); every category workflow still runs amd64, the default, and
none of them depends on the ARM64 workflow, so amd64 acceptance stays
attributable on its own. `plan --goarch arm64` without `--architecture-cohort`
is refused, so no caller can run an ordinary category on ARM64 by accident.
The ARM64 workflow runs weekly, on a pull request that changes the planner, image or storage
preparation, the runtime template, the bootstrap scripts, the netem helper or
the clock instrumentation, and manually. It is not a required check, and its rows are not written to
the scenario history.

The architectures are recorded separately, each by the phase that observes it:

| Fact | Receipt |
| --- | --- |
| Planned architecture | `tag-plan.json` (`goos`, `goarch`) and each matrix entry's `goarch` |
| Go toolchain host and target | `compile-report.json` `platform` (`planned`, `host`, `target`) and the binary's build key |
| Docker engine | `runtime-cleanup` engine identity and `scenario-images/summary.json` `docker` |
| Selected image | each image's `selected_platform` (the child Docker chose) beside its `reference` and `image_id` in `scenario-images/summary.json` and `test-images/summary.json` |

Compilation refuses a runner whose Go toolchain is not natively the planned
architecture, host and target alike, so a cross-compiled binary is never
built. Image preparation and test image preparation refuse an engine of
another platform than the plan's and the binary's: emulation is separate
evidence, not qualification.

Runner storage on ARM64 has no measured qualification:
`runner_storage.QUALIFIED_STORAGE_PLATFORMS` holds `linux/amd64` only. On
another engine the layout is unverified (`docker-platform-not-qualified`), the
job keeps the standard cleanup and the conservative minimum headroom guard,
and a cohort budget of `.github/runner-storage.json` measured on another
platform is refused (`budget_refused: engine-platform-differs`) instead of
granting its allowance. The `storage-*.json` receipts of each run record the
ARM64 runner's actual filesystems and layout reasons; a skip shortcut or a
pressure policy on ARM64 needs a `linux/arm64` budget measured from them.

Read a run by its phases, not its colour. An unavailable runner leaves the
job queued or failed before any step; a compile, storage or image refusal is
an environment result; a native failure, timeout or `--- SKIP` fails the
native phase as on amd64; cleanup is checked on the same runner. A skipped or
cancelled job is not qualification, and a pass qualifies only the cohort's
batches on the recorded release, images and runner.

## Native regressions

Optional batches run on request.
Use `/ci run optional/<batch>` on a PR or [run one batch locally](testing.md#one-ci-batch-exactly-as-ci-runs-it).
Use [requested CI](#requiring-requested-ci-before-a-merge) to make a selection mandatory for that PR.
The **Native regressions** workflow accepts a subset and checks pass or failure.
For a known-defect verdict, use [Experiments](#experiment-case-tiers).

```sh
# Read membership from the source, then check which batches the manual workflow accepts.
python3 .github/scripts/tag_scenarios.py vocabulary
sed -n '/^      batch:/,/^      rgw_image:/p' .github/workflows/native-regressions.yml
# Inspect a particular case and dispatch it.
python3 .github/scripts/tag_scenarios.py plan --optional --batch rgw_empty_sse_header
gh workflow run "Native regressions" --ref develop -f batch=rgw_empty_sse_header
```

Most choices are [experiment cases](testing.md#experiment-cases).
Each case manual describes its trigger, controls, command and outcomes.
The workflow's `batch` options define its menu.
`test_scenario_shards.py` checks the exact choices and verifies their optional profiles against the source.

`native_rgw_translation` tests RGW sync policy translation with the published role image or an existing patched image.
The workflow never builds the image.
See [running an experiment](testing.md#running-an-experiment-case).

```sh
gh workflow run "Native regressions" --ref develop -f batch=native_rgw_translation \
  -f rgw_image=ghcr.io/example/ceph-rgw:patched
```

`failure_archive` exercises [download and inspection of deliberately failed native runs](#controlled-failed-native-download-proof).

### Block I/O qualification

`block_io` exercises [faults on a live OSD device](../guides/fault-blockio.md).
Use `/ci run optional/block_io` or `/ci require optional/block_io` for a PR.
Dispatch **Block I/O qualification** on the PR branch to run every release in `run_image_matrix.SUPPORTED_RELEASES` through `tagged-runtime.yml`.
This allows preparation of `loop` and `dm_delay` on disposable hosted runners.
The library never loads modules.
Both routes pull the helper by tag, record what the engine reported in the image summary and retain native and cleanup results.
Check the run's commit against the PR head.

### Kernel client qualification

Declare batches needing module preparation in `KERNEL_CLIENT_BATCHES` in `tag_scenarios.py`.
Its `kernel-clients` command supplies the dispatch matrix and the planner sets `kernel_clients` on each optional profile.
Dispatch **Kernel client qualification** on the PR branch to test a change to preparation on the current release.
Check the run's commit against the PR head because `/ci run` uses workflow definitions from the default branch.
The runtime template runs `.github/actions/kernel-client-modules` from the workflow commit on disposable hosted runners.
It loads `rbd` and `ceph` and fails if the RBD bus or Ceph filesystem type is missing.
For `krbd_filesystem` alone, it also runs `sudo -n modprobe xfs` and `sudo -n modprobe btrfs` and requires both exact entries in `/proc/filesystems`.
If XFS or Btrfs is missing when the test probes the engine, the hosted test fails.
Locally the tests skip affected mappings and mounts without loading modules.
On Docker Desktop, [load the operator's modules](../guides/desktop-modules.md#the-kernel-rbd-and-cephfs-clients) first.

`cephfs_kernel_mount` checks [mount hand-off and compositions](../guides/cephfs-kernelmount.md#compositions).
It exercises tenant isolation, read-only access, byte and file quotas, seeded clones, open descriptors and record locks across MDS takeover and client fencing.

`kernel_client_diagnostics` checks [scoped kernel client evidence](../guides/ceph-diagnostics.md#kernel-client-evidence) for selected mappings and mounts.

`kernel_client_recovery` requires Ryuk and checks [recovery after owner loss](testing.md#kernel-client-owner-loss).
It verifies release in the engine kernel and fresh I/O on surviving resources.

`krbd_filesystem` checks [filesystem mode](../guides/rbd-krbd.md#filesystem-mode) with fresh ext4, XFS and Btrfs volumes and two concurrent clones of a snapshot for each filesystem.
The ext4 cases use `debian:bookworm-slim` for formatting and seed writes, independent debugfs reads and failures after each preparation step.
The XFS cases build a tool image from the same base with xfsprogs and check cancellation, held mounts and the clone-only `nouuid` policy across remounts.
The Btrfs cases use btrfs-progs to check single-member, top-level mounts and concurrent clones with temporary FSIDs.
All three check native image, parent, mapping and mount identities, refusals without creation or formatting, unmount before unmap on owner loss and [online growth](../guides/rbd-krbd.md#live-growth).

`krbd_fixture` checks raw mappings, [live growth](../guides/rbd-krbd.md#live-growth) of the image, mapping and device independently and [writer handover](../guides/rbd-krbd.md#handing-writes-over-to-a-replacement) by fencing the original writer's exact session.

Both the raw mapping and CephFS mount scenarios verify two independent identities, consumer writes and flushes read back through librbd or RADOS, read-only snapshot or mount refusals and release blocked by a holder.
The bystander retains its identity, session and I/O, a replacement at the same device number or mount point survives, and refusals leave no resources behind.

### Other optional runs

These are selected examples.
Use the [source plan](testing.md#optional-tests) for membership and the same PR or local dispatch as above.

`cephfs_fscrypt` runs an [encryption experiment](testing.md#cephfs-mount-prerequisites) with kernel and FUSE clients on published images.
The host must already register the Ceph filesystem type for the kernel subtest.
Outside the runner, build with `go test -tags all,cephfs_fscrypt`.

`cephfs_fuse` exercises [mounts and file locks](../guides/messenger-client-fixtures.md#mds-sessions) on a rootful Linux engine with FUSE, including Docker Desktop with kernel 7.0.14-linuxkit.
See [mount prerequisites](testing.md#cephfs-mount-prerequisites) or build with `go test -tags all,cephfs_fuse`.

`desktop_capabilities` uses a privileged helper from the official Ceph image to map an image with `rbd-nbd` and compare bytes through the device and librbd.
It skips without a loaded NBD driver or `/dev/nbd` nodes and never loads a module.
[Desktop engine capabilities](testing.md#prerequisites) include the tested kernel with built-in NBD.

`desktop_kernel_clients` runs on any engine without module preparation.
It compares [preflight](../guides/ceph-preflight.md#engine-facts) with RBD bus and Ceph filesystem registration, leaving modules and mappings unchanged.

`osd_encrypted_store` checks [LUKS2 lock, unlock and cleanup](testing.md#encrypted-osd-store) with a privileged keeper and the device-mapper `crypt` target.
Outside the runner, build with `go test -tags all,osd_encrypted_store`.

`process_interruption` checks [Ryuk cleanup after loss of the test process](testing.md#fixture-process-interruption).
It needs Ryuk and the essential and client images.
A Periodic sample can draw it on one cell.

`rolling_upgrade` performs a [daemon-by-daemon upgrade](../guides/releases-and-images.md#rolling-upgrade-from-squid-to-tentacle).
It pulls the published official role tags of its own releases regardless of the profile release:

- 19.2.5 to 20.2.4: the upgrade itself, interruptions, key rotation and running services.
- 19.2.8 to 21.2.2: an upgrade across two releases.
- 20.2.3 to 20.2.6: an upgrade within one release line.
- 18.2.8 to 21.2.2, one MON: the refused three-release gap, and recovery of that MON on 20.2.6.

See [Other release pairs](../guides/releases-and-images.md#other-release-pairs) for what each one establishes.

`zone_boundary` tests the routing assumptions behind [regional zones](../guides/regional-zones.md#faults-at-the-boundary).
Caller-owned routers split one cluster across two logical zones on public and cluster bridges.
Helpers and routers need `NET_ADMIN` and namespaced sysctls.
The probe measures round trips with netem, partitions the boundary, reads back data after recovery and records whether the engine forwards between bridges through a container.
Build test zones with `ceph.WithZoneConfig`.

### Experiment case tiers

An experiment case runs where its cost and determinism allow, through the
existing triggers only. The tiers are listed in
[Experiment cases](testing.md#experiment-cases). Each case's `README.md`
records its tier, its batch and budget (the `//ci:` timeout), its measured
runs and the triggers that apply to it, so adding a case changes nothing
here.

- A cheap deterministic case is a required batch of a non-`short` category,
  so a pull request runs it only when it changes a file of the case's
  directory (see [Pull request scope](#pull-request-scope)). Scheduled
  Periodic may sample it. A manual full matrix includes it. A change to a
  public package or the harness selects none of these batches. The fixture
  behaviour they use is covered
  by the ordinary batches of its package (`rbd_schedule_remove` calls no
  fixture API beyond starting the cluster).
- A known-defect reproducer prints `REPRODUCED` or `NOT_REPRODUCED` and
  passes either way; only its given and when steps fail it. An expensive one
  stays an optional `native_regression` batch that runs only on request.
  `Experiments` runs one case with `go test`: on the case's default image
  every result line must be `REPRODUCED`. When a fixed image is given, the
  case then runs again with it injected and every result the default run
  reproduced must be printed again, by the same name, as `NOT_REPRODUCED`.
  The default run stays as the control, so a trigger that stopped eliciting
  the defect on every image fails the dispatch, and so does a fixed run that
  never evaluates the reproduced defect. A result only the fixed run reaches
  (`rbd_mirror_demote_restart/resumed-bytes`, evaluated once the copy
  resumes) is printed and not judged. A case
  whose defect has no fixed release has only the default run. The cluster and
  every client a case starts run its one image, whatever role images the
  batch environment names. `Native regressions` and
  `/ci run <batch> on <release>` still run the batch, but take only its pass
  or failure.
- An expensive case that passes on the published images would be scheduled
  through the periodic sample (`periodic_selection.py`), not
  through pull requests. No current case is in that tier.

## Reading a failing batch

1. **Find the batch.** The check name gives the category and batch, for
   example `Recovery / Scenarios / container_pause`.
2. **Read the annotations.** A phase annotation names the failed step and the
   profile ID; `Go test result` annotations list each failed test as
   `<profile id>: TestName/subtest`, or say that none could be identified
   (for example after a kill).

   ```sh
   gh run view <run-id> --log-failed
   gh api 'repos/{owner}/{repo}/check-runs/<job-id>/annotations'
   ```

3. **Check the job summary.** It shows each phase as `success`, `failure`,
   `cancelled`, `skipped`, `not run` or `not required`. A phase shows where
   execution stopped, not the root cause.
4. **Download the artifacts.**

   ```sh
   gh run download <run-id> -n tag-scenario-<profile-id>-<release> -D artifacts/ci-<run-id>
   ```

`<id>` is the matrix entry's profile ID, `<release>` the Ceph release such as
`20.2.6`, and a repeated campaign entry adds `-r<n>`.

| Artifact | Contents |
| --- | --- |
| `tag-scenario-<id>-<release>` | `modules/` and `compile/` logs and reports (the binary is not uploaded); `native/native.log`; `native/report.json`; `native/test-artifacts/` (retained test artifacts such as [failure archives](#failure-archives)); `test-images/` (the Ryuk and test image receipt: the analysis, each image with the tests and source positions that named it, skipped references, pull attempts); `runner-storage/` (see below); `phases.json`; `history-row.json` |
| `runtime-cleanup-<id>-<release>` | `before.json` and `after.json`: engine identity and labelled resources before and after |
| `runtime-cleanup-<id>-<release>-baseline` | Only when the baseline itself failed |
| `scenario-images-<id>-<release>` | `summary.json` with each role's tag and what the engine reported for it (image ID, any registry digests, platform), every pull attempt under `pulls`, and the `pull-<role>[-<attempt>].log` files |
| `plan-<category>-<release>` | `tag-plan.json` (selected profiles) and `tag-dispatch.json` (the expanded matrix with network scope, repetitions, run, attempt, release and category) |
| `code-tag-coverage` | `tag-plan.json` with compiled coverage |
| `code-tag-helpers` | Docker-free `code` batch results |

Uploads are retained for 7 days, or 14 days when the job (or the uploading
composite action) has already failed at upload time.

`native/report.json`:
- `classification`: `passed`; `native-test-failure` (a test failed, panicked
  or hit the Go timeout); `native-registry-transport` (every failed test
  failed on a Docker daemon registry transport error in its own output, such
  as testcontainers-go pulling Ryuk or a test's own image, so no Ceph
  assertion of it ran; scenario history counts it as an image failure);
  `incomplete-skipped-fixture` (a skip);
  `process-or-build-failure` (non-zero exit without a failure line);
  `incomplete-native-proof` (exit 0 but a pass rule or strict checker failed);
- `completion.errors`, `completion.failed_tests`, `completion.skipped_tests`;
- `registry_transport`: each failed test with such an error, and its stage
  (`reaper` or `image`), reason, registry phase (`resolve`, `token`,
  `manifest`, `blob`, `registry` for another `/v2/` request) and endpoint
  without query or user information; phase and endpoint are `unknown` for a
  5xx answer that the daemon reports without its request;
- `compiled_tests`, `command`, `elapsed_seconds`, `exit_code`,
  `strict_completion`;
- `write_latency` and, after a failure of named tests, `runner_stall`: the
  record and verdict of [runner storage stalls](#runner-storage-stalls), only
  on hosted runners;
- `test_artifacts`: files left in `native/test-artifacts/` with sizes and the
  number of failure archive manifests.

`modules-report.json` and `compile-report.json` record `exit_code`,
`timed_out`, `timeout_seconds`, `elapsed_seconds` and a `classification` of
`prepared`/`compiled`, `modules-failure`/`compile-failure`,
`modules-timeout`/`compile-timeout`, or `compile-receipt-failure` (the build
succeeded but the receipt was not recorded, so the binary is not reused). A
timed-out command is killed with its process group and has `exit_code: null`.

`runner-storage/storage-prepare.json` records the observed Docker storage roots,
their independent filesystems, required and available bytes/inodes, the
skip/reclaim decision, cleanup duration and post-check. Paths on the same
device share one observation; space on different filesystems is never added.
Every candidate store filesystem must retain the default MON 30% available
share after the preparation and runtime allowances. Containerd writable
snapshots can hold the MON store on a different device from Docker's metadata
root, so the guard conservatively keeps this floor on every candidate device.
The receipt's `docker_root` marker identifies the metadata filesystem for the
controlled pressure file; it does not locate the MON store.
`storage-ready.json` repeats the check after actual image pulls, retaining the
runtime allowance. Failure of
either guard stops the job before native assertions. A qualification names
no image digest: the role images are the release's published tags, the
image-preparation allowance bounds what their pull may take before it, and
this post-image check is what refuses a job whose images, for example after
a republished tag grew, left less than the runtime allowance.

With no matching budget, `auto` skips cleanup only on verified Linux amd64
storage with 100,000 free inodes and 30% plus 16 GiB available on each
filesystem. The 8 GiB image and 8 GiB runtime allowances each exceed three
times the largest observed net use (2.2 GiB across pulls and tests in a
[sample of Short, Topology and Release jobs](https://github.com/JSYoo5B/ceph-testcontainers-go/issues/1782)). Endpoints miss transient
peaks, so these are conservative limits, not measured peaks. The same
limits gate cleanup and supplemental cleanup. After pulls, 8 GiB above
the MON floor must remain. A skip records `conservative-headroom` and
`qualified: false`; a matching budget records `sufficient-headroom`.
`always` still reclaims. With no budgets in `.github/runner-storage.json`,
both pressure modes refuse before allocation.
Measure the exact profile on the default release before registering a budget.
The catalogue test rejects unsupported releases, missing default coverage and source hashes that no longer match the profile, its listed helpers, go.mod and go.sum.
At runtime the compiled profile, tests, tags, image roles, platform and release must match a single budget.

Only verified local classic-overlay2 or socket-linked containerd-overlayfs
layouts may skip. Existing local volume mounts and nested mounts are inspected.
Containerd must have one running process whose CLI/configuration root and socket
match Docker's reported socket. The built-in defaults are not inferred, so a
package-default containerd whose `root` and `grpc.address` are left unset always
retains cleanup; imported/proxy configuration and snapshotter
root overrides keep conservative preparation. Unlinked roots are recorded as
candidates and cannot authorize skipping. Remote endpoints,
unknown roots, volume plugins/options and missing evidence keep conservative
cleanup. The post-cleanup guard for an unqualified workload is explicitly a
minimum safety check, not a claim to know its peak.

`storage-free.json` records the ordinary fixed allowlist removal when needed:
Android, .NET, Haskell, CodeQL and Boost. Only if its post-cleanup headroom
still fails does a second fixed list remove unused Swift, PowerShell and vcpkg
installations. `storage-free-supplemental.json` records that additional action;
`storage-prepare.json` retains the standard-cleanup observation and both action
durations. Sufficient verified headroom skips all removal; sufficient standard cleanup
skips supplemental removal. Go, the system Python interpreter, runner files and
Docker/containerd data are retained. A smaller hosted filesystem uses the same
MON reserve and workload allowances: it must recover enough actual space from
these directories or fail admission. Neither the runner label nor successful
directory removal guarantees sufficient space; the post-cleanup and post-image
checks still decide from each filesystem's observed bytes and inodes.
`storage-images.json` and `storage-after.json` retain the Docker-root filesystem
and `docker system df` observations after pulls and tests. These endpoints
separate image and run allocation from runner baseline; they do not establish
a transient peak or reclaim historical preparation time.

For a controlled hosted comparison, dispatch `Periodic` with `mode=storage`
and the same commit `ref`, release and `storage_policy=auto`, `always`,
`pressure` or `pressure-supplemental`. The `storage_profiles` input selects comma-separated source-owned profile IDs,
defaulting to the watcher profile. Up to five selected jobs run concurrently,
retaining ordinary assertions and cleanup checks; repeat dispatches for each
policy on the same source and selection. Pressure refuses an unqualified
profile before allocating a file.
`always` is the reclamation control. `pressure` creates one exclusive owned file
on the Docker filesystem to cross the admission boundary, retaining the MON
floor, runtime reserve and 2GiB extra; it refuses allocations outside 1–40GiB
or any non-hosted/unqualified layout. The file stays through native assertions
and an always-run step removes it only when its device/inode receipt matches.
The pressure file is also excluded from artifact uploads.
`pressure-supplemental` first performs standard cleanup, then holds a pressure
file up to 64GiB to leave a 4GiB admission shortfall while retaining the same
MON floor, runtime reserve and 2GiB extra. Standard cleanup cannot recover the
same SDKs twice, so the extra list must supply the missing headroom. If standard
cleanup already leaves a shortfall, no pressure file is allocated. Its ordinary,
supplemental and pressure receipts remain separate. This mode is an explicit
hosted qualification control; normal auto jobs never allocate pressure files or
preclean before their admission decision.
This qualification never fills a shared host or intentionally approaches ENOSPC.
For an end-to-end comparison, dispatch `Short` at one fixed commit with
`storage_policy=auto` or `always` and the same `ref`. It executes the complete
short selection with the usual network modes and concurrency, including
unqualified workloads. Use its measured start/end times and final job to assess
workflow completion, rather than summing avoided preparation seconds. The
manual control cannot change the policy or checkout of push/PR events.
Normal schedules, workload coverage and runner concurrency limits are unchanged.
A storage dispatch of `Periodic` shares the matrix's concurrency group (see
[Concurrency and cancellation](#concurrency-and-cancellation)).

### Typical causes by phase

| Failed phase | Look at | Common causes |
| --- | --- | --- |
| Go module preparation | `modules/modules.log`, `modules/modules-report.json` | Proxy and origin both failed, or `go.sum` lacks an entry. |
| Compilation | `compile/compile.log`, `compile/compile-report.json` | A test calls a helper that only another batch compiles; run `plan --verify` (see [Testing](testing.md#shared-helpers-must-compile-in-every-batch)). |
| Docker baseline | the step log, `runtime-cleanup-<id>-<release>-baseline` | Docker was not ready within 60 seconds. |
| Published image preparation | `scenario-images-<id>-<release>` | A role image is missing from the registry or could not be pulled. `classification: registry-transport` and `registry_failure` (image, reference, reason, phase, endpoint, attempts) mean the registry was not reached after the bounded retries; nothing about the image is established. |
| Ryuk and test image preparation | `test-images/summary.json` | The same for Ryuk or a test's own image. An error that a test completes an image prefix this preparation cannot name means a test builds an image reference that the analysis does not know; give it a constant or extend `plan_images`. |
| Native assertions and completion | `native/native.log`, `native/report.json` | An assertion failed, a Ceph wait or the batch timeout expired, or a test skipped. A `panic: test timed out` block lists the tests still running. A health wait that sees only `MON_DISK_LOW` points at runner storage: read `runner-storage/`. `native-registry-transport` points at a registry that a test's own pull could not reach: testcontainers-go does not retry the daemon's HTTP 500 for it, and no Ceph assertion of that test ran. |
| Docker resource cleanup | `runtime-cleanup-<id>-<release>/after.json` | A test left a container, network or volume behind, for example by not registering cleanup when `Run` returned an error. |

Failed integration tests print the last 16 KB of every daemon’s log into
`native.log` before the cluster is removed; search for `container ... logs:`.

### Dispatch join

`dispatch_join.py` joins a downloaded `tag-dispatch.json` offline to a saved
jobs-API response of the same run and attempt, optionally with
`history-row.json` receipts:

```sh
python3 .github/scripts/dispatch_join.py --dispatch tag-dispatch.json \
  --jobs jobs.json [--receipts downloaded-artifacts] [--caller "Tentacle short"]
```

Jobs match entries by name. Every entry, job and receipt ends in exactly one
bucket (matched, conflict, ambiguous, unmatched, invalid or out of scope);
exit 3 means the accounting failed and exit 2 that the input was incomplete.
A match proves neither runner allocation nor native execution, and the tool
is not wired into any workflow.

### Failure archives

The runner passes Go's artifact flags in both execution modes
(`-artifacts -outputdir=<native>/test-artifacts`, or the `-test.` forms for
the binary). A test that finalizes its cluster with
`finalize.TerminateOnCleanup` and `Archive`
writes its failure archive under
`native/test-artifacts/_artifacts/<package>/<test>/<random>/ceph-<cluster>-<execution>/`
with `diagnostics.json`, `crash-metadata.json` and `manifest.json`. A passing
test leaves no directory.

Creation, upload and availability are separate facts. The test log and the
manifest record what each collector wrote, and `test_artifacts` lists the
files present after the run. For a failed native step, the job summary's
`Failure archive` section records the manifest count, the upload outcome and
the artifact ID. Only downloading the artifact and reading its manifest shows
that the archive was retained. An archive is a snapshot taken before
termination. A test that is still running near the profile's `timeout`
writes a `before-deadline` archive before Go's timeout panic, which runs no
cleanup; its manifest is never final. Nothing is archived when the runner is
lost, the job is cancelled or the process is killed: the test binary exits
on the cancellation's SIGINT without cleanups, and Ryuk removes the
containers about ten seconds later, so a later step would race it and is not
a supported collector.

`archive_audit.py` audits a downloaded archive directory without changing
any verdict:

```sh
python3 .github/scripts/archive_audit.py <archive-directory> --output audit.json
```

It reports per file and per archive the containment, recorded write outcome,
JSON readability and size agreement, and joins each `capture_files` record to
its file entry. `evidence_complete` is true only when the producer declared
the archive complete, the manifest is final with a termination, and every
file and capture copy is verified. A producer-declared failure is never
reported as download corruption.

#### Controlled failed-native download proof

The optional `failure_archive` batch runs two deliberately failing native
subtests (an ordinary assertion and a finalization check) through the real
`testing.T`, each producing an archive with its trigger, snapshot and debug
restore receipts. Run it only on explicit request:

```sh
gh workflow run native-regressions.yml --ref <branch> -f batch=failure_archive
```

The native step and the workflow must fail. Then download the attempt's
artifacts by their exact names and audit them from a checkout of that head:

```sh
gh run download <run-id> -n <tag-scenario-artifact> -D artifacts/archive-proof/scenario
gh run download <run-id> -n <scenario-images-artifact> -D artifacts/archive-proof/images
gh run download <run-id> -n <runtime-cleanup-artifact> -D artifacts/archive-proof/cleanup
python3 .github/scripts/failed_archive_proof.py \
  --scenario artifacts/archive-proof/scenario \
  --images artifacts/archive-proof/images --cleanup artifacts/archive-proof/cleanup \
  --root . --revision <full-checked-out-commit> --run-id <run-id> --attempt <attempt> \
  --output artifacts/archive-proof/audit.json
```

Exit 0 means `archive_verification: verified` with `native_outcome: failed`:
both failed cases, matching binary and source hashes, the prepared image's ID, both
archives with their listed files, debug receipts, successful restoration and
termination, no leaked resources, and the history row's identity. Do not mix
artifacts of different attempts. The audit does not prove the upload itself;
keep the upload step and artifact ID as separate evidence.

### Scenario history

`scenario_history.py` turns one job's receipts into one row of schema
`ceph-scenario-history/v1`. It reads files only and never infers a cause. The
workflow writes it as `history-row.json`; to build one from downloads:

```sh
python3 .github/scripts/scenario_history.py normalize \
  --scenario a/scenario --cleanup a/cleanup --images a/images \
  --repository <owner/repo> --run-id <run-id> --run-attempt <attempt> --job-id <job-id> \
  --output row.json
```

A row holds:
- `execution_key`: repository, workflow, run, attempt, job, repetition,
  profile ID, checker, case and network mode;
- `source`: the requested head and the checked-out commit and tree;
- `build`: build key, binary sha256, a digest of the source hashes, and the
  native phase's binary identity (`native_binary` says whether they match);
- `profile`: profile identity, tags and `bug_compatibility`. Receipts that
  disagree on tags, or whose selection differs from `--bug-compatibility`,
  write no row;
- `runtime`: release, layout, platform and, for every role, the reference
  and the image ID that the job's engine reported (and any registry digests
  it listed, which may be none), or `not_applicable`;
- `phases`: per phase the step outcome, the receipt and their join. A pass
  needs both; a missing receipt is `missing`, never `passed`;
- `outcome.status` (`failed`, `cancelled`, `passed` or `incomplete`) and
  `first_failure`;
- `tests`: every RUN, PASS, FAIL and SKIP line with its duration;
- `comparability`: `complete`, or `incomplete` with what is missing;
- `evidence`: the sha256 of every input and `row_sha256`.

```sh
python3 .github/scripts/scenario_history.py ingest --history history.jsonl row.json
python3 .github/scripts/scenario_history.py summary --history history.jsonl
```

`ingest` skips identical rows and refuses a different row under the same
execution key or a row without run identity. `summary` counts outcomes per
profile and release, failures by phase and classification, and p50/p90 native
durations; cancelled rows are left out of the failure rate.

#### Durable history and classification

The `History` job of every Periodic run that executes the matrix or a
campaign runs `scenario_history.py collect` on a checkout of the
`scenario-history` branch. It appends the run's rows to
`rows/<run-id>-<run-attempt>.jsonl`, rewrites `summary.json` and pushes. A
conflicting row fails the job and changes nothing.

`summary.json` (schema `ceph-scenario-history/v1/classification`) has, per
profile and release, the last 20 attempts and the 10 most recent
configurations. A configuration is the profile, network mode, release,
checked-out tree, build key (which includes the bug compatibility selection),
platform and every role image ID; rows without a complete identity count as
`incomparable_rows`. Each configuration records passes, failures, excluded
attempts by kind, the first failure, per-test `failed`/`ran` counts (only
attempts whose log has the test's result) and a classification.

`passed`, `assertion_failure`, `timeout` and `cleanup_failure` are scenario
outcomes. `runner_failure`, `runner_storage_stall`, `image_failure`,
`cancelled` and `incomplete` are excluded. An attempt is a
`runner_storage_stall` only if native is its one failed phase and a
[stall](#runner-storage-stalls) overlapped every failed test.

| Classification | Scenario outcomes of the configuration |
| --- | --- |
| `insufficient_samples` | fewer than two |
| `confirmed_pass` | two or more, all passed |
| `deterministic_failure` | two or more, all failed with the same phase, test and classification |
| `confirmed_fail` | two or more, all failed, in different ways |
| `suspected_intermittent` | at least one pass and one failure |

```sh
git fetch origin scenario-history
git worktree add artifacts/history origin/scenario-history
python3 .github/scripts/scenario_history.py classify --history-dir artifacts/history
```

When a runtime job fails, `report_test_failures.py` reads `summary.json` and
adds `Scenario history` notices beside the failed tests, such as
`TestClientRevocation/aes failed 2/10 earlier same-config attempts that ran
it`, with the configuration's classification. The notices never decide the
job's result.

### Reproducing and re-running

A release matrix job already retries its failed tests once (see
[Release retry](#release-retry)), and a pull request or `/ci` job does so after a
[runner storage stall](#runner-storage-stalls). Re-run only the failed jobs when the
failure looks unrelated to the change:

```sh
gh run rerun <run-id> --failed
```

To reproduce a batch locally with the same tags, budget and pass rules, run
the tag runner; for identical images, first follow
[Reproducing CI's role images](testing.md#reproducing-cis-role-images):

```sh
python3 .github/scripts/tag_scenarios.py run \
  --category recovery --batch container_pause --package ./internal/integration \
  --directory artifacts/repro-container-pause
```

Local runs are sequential unless `CEPH_TEST_PARALLEL` is set. To isolate one
test, use `go test -tags=all -run` (see [Testing](testing.md#one-test)).

## Structural review reports

The Structural review evidence workflow collects report-only type and lint
deltas for pull requests that change library code, starting with the pull
request event. Its job summary and `structural-review-RUN_ID-ATTEMPT` artifact
retain named base/head evidence. A trusted `workflow_run` publisher updates
one current-head PR comment as soon as that run completes, without waiting
for Code checks. Collection/upload are advisory and do not change required
checks, documentation-only policy or native selection. See
[Structural review](structural-review.md) for identity checks, limits, artifact
contents, exclusions and local commands.
