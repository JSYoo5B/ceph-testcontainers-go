# Maintained branches and release candidates

| Branch | Change path | Release responsibility |
| --- | --- | --- |
| `develop` | Default branch and base for feature, fix and CI pull requests. | The next feature release; freeze unrelated merges during candidate qualification. |
| `main` | Promote the reviewed `develop` tip by pull request. | Production history and publication point for feature releases. |
| `support/X.Y` | Register from that line's latest published stable tag only when a patch is needed. Patch by PR from the maintenance tip. | Independent patch qualification and publication, without next-version features. |
| `release/*` | Immutable historical refs; no new candidates or updates. | No ongoing qualification or maintenance responsibility. Published tags remain immutable. |

A maintainer records a COMMENT review of the exact PR head, addresses findings
and resolves review threads before merge. The repository has one maintainer:
rules require a PR, resolved conversations and zero approvals. The maintainer
checks the review comment; GitHub does not enforce it through approval count.
Use merge commits and the expected head SHA when merging. No rule grants a bypass.

Every active maintained branch requires the six GitHub Actions Code contexts.
The optional `Git Flow / requested CI` rule also requires `Required requested CI`;
`plan --requested-ci`, `apply --requested-ci` and `verify` manage it as described
in [CI](ci.md#enabling-the-branch-rule). `main` and each registered support line
require `Release candidate validated (<target>)`. Support PRs must be up to date.
Main is non-strict because its production merges need not be on develop; the
publication push must prove that its tree and parents equal the tested merge
before [reusing qualification](ci.md#promotion-reuse).

## Select and correct a candidate

A separate release branch is unnecessary. A promotion PR already identifies
the reviewed head, target, test merge, complete required matrix and publication
merge. It uses the existing PR event and Actions read token, without a
privileged ref-update workflow. A separate candidate branch would isolate
ongoing development, but would require another ref-update policy and event
handoff. An explicit dispatch would require a separate target-bound required
check and evidence handoff. The chosen flow uses the existing merge window:
freeze unrelated develop merges until publication. The cost is that next-version
features wait during qualification. No candidate-only branch is registered.

1. Review the intended develop tip and main tip as full SHAs. Open the promotion
   PR with `gh pr create --base main --head develop --title '<version> candidate'
   --body-file <prepared-description>`. Prepare the template body first. Use the
   maintainer's authenticated CLI or a normally authorized App token, not a
   workflow's `GITHUB_TOKEN`. GitHub's [event/token rules](https://docs.github.com/en/actions/concepts/security/github_token)
   can suppress push runs or require approval for PR events from that token.
2. Record the PR's head, base and test-merge SHAs. Its `opened` event runs the
   complete matrix on `github.sha`, the immutable test merge. Keep native,
   retry and cleanup records. A manual run's different gate cannot qualify it.
3. If a defect blocks the candidate, record the failed run/attempt and old
   candidate SHA. Review and merge the correction to develop through an ordinary
   PR. That merge advances the promotion's head and emits `synchronize`, which
   runs the complete matrix for the new test merge. Record the old/new head,
   correction PR and new run/attempt in the promotion PR. No second PR to move
   a candidate ref, protection change or new permission exception is needed.
   Repeat the same operation for another correction.
4. Check the actual event, head, target and tested merge in the new run. An
   unexpected develop update is a changed candidate, never permission to reuse
   the old run. Review that update and qualify again. A conflicting merge must
   be resolved through a reviewed develop PR before qualification can start.
5. Review the final exact head again and merge with
   `gh pr merge <promotion> --merge --match-head-commit <reviewed-head-sha>`.
   Freeze the actual main merge SHA and collect its publication evidence below.

Only blocking corrections merge during the window. Nonblocking CI/test fixes
wait until after publication, because any develop merge changes this candidate.
The full matrix includes every supported Ceph release, required profile and
network mode. A candidate change always needs fresh qualification. Mere
publication ref movement reuses the PR result only with matching tree, parents,
target, trusted run/attempt, coverage and complete native/cleanup evidence.

## Stabilization, hotfixes and propagation

Routine patches cover only the latest published stable line. An older-line
patch needs the maintainer's approval for that case; a support branch does not
expand eligibility. Do not seed support branches preemptively.

Check the published code to identify affected versions. Land the correction
and regression on develop when affected. If the original defect exists only
on the maintenance line, correct it there and record why newer code needs no
change. For an affected published version, register `support/X.Y` from its
latest stable tag, or use its existing maintenance tip. Branch from that tip,
cherry-pick the relevant fix with `git cherry-pick -x <fix-commit>`, adapt and
review it in a PR targeting `support/X.Y`. Never synchronize the whole develop
tree into a patch: it can contain next-version features. Inspect the patch's
diff from the previous published tag and prove the original failing condition
and its correction on that line. Carry corrections to each affected newer
line through its own reviewed PR; record when they are already present.

A support merge receives its own Code checks and Release matrix. It may reuse
its patch PR's complete qualification with exactly the same proof as main.
Publish from that support merge after `evidence` succeeds. A patch of the latest
stable line may be marked latest; an approved earlier-line patch must not be.
After routine eligibility ends, stop updates except for individually approved
patches. Existing maintenance refs retain their protections and tags.

## Register maintenance and verify rules

`git_flow.py` uses authenticated `gh`. Planning is read-only; applying needs
repository administration and ref-creation permission. Run one administrative
operation at a time. A registration installs and verifies the exact support
gate before releasing the name from the creation guard and seeding the ref.
Use the SHA printed by the plan. Plan and apply both require the highest
published stable patch on that line; changed source or tags require a new plan.

```sh
python3 .github/scripts/git_flow.py plan --line support/1.2 --from v1.2.0
python3 .github/scripts/git_flow.py apply --line support/1.2 --from v1.2.0 --at <planned-tag-sha>
python3 .github/scripts/git_flow.py verify
```

Retries reuse matching rules and seeds and refuse conflicting ones. An existing
advanced support branch is updated by PR, never registered again or reset.
`verify` checks active rulesets and effective branch rules, including unregistered
names. `v*` tag rules block update and deletion while permitting new tags.

### Retire candidate-only refs

After the policy PR has merged to develop, with no open PR using a release
line as head or target, run the reviewed tool:

```sh
python3 .github/scripts/git_flow.py plan --retire-release-lines
python3 .github/scripts/git_flow.py apply --retire-release-lines --policy-pr <merged-policy-pr>
python3 .github/scripts/git_flow.py verify
```

The plan accepts only known old/new rules. Apply verifies the tool against the
reviewed merge and its presence on develop. It first installs a no-bypass rule
blocking update, deletion and force-push of all `release/*` refs, then removes
their candidate gates and excludes them from the active maintained-branch Code
and requested-CI rules. Existing refs and all tags are unchanged; production
and support protections stay active. Unregistered release names remain reserved
and tooling refuses new release registrations. This is a one-time migration,
not a step of candidate correction. An interrupted apply can resume; concurrent
ref/ruleset changes or unknown drift require inspection and a fresh plan.
Deploy the workflow changes before preparing the next candidate. An older
support tag may lack the validation tooling; include the necessary tooling in
the first reviewed patch PR so its required checks can run.

## Publish the checked commit

Run the evidence command on the exact post-merge tip of the publication branch:

```sh
python3 .github/scripts/git_flow.py evidence --branch main --sha <full-production-merge-sha>
python3 .github/scripts/git_flow.py evidence --branch support/1.2 --sha <full-support-merge-sha>
```

It verifies push event, workflow path, branch, SHA, run/attempt and successful
named jobs. For a reuse it rechecks the promotion receipt and native records
against the repository and requires the publication run's own preserved copy.
It reports tested commit, source run, job records and first failures passed on
retry. Missing, failed, cancelled, stale or unclean evidence cannot qualify reuse.
Review native artifacts and failed attempts under [Preparing a release](releasing.md).

Publication needs separate authorization. Tag the literal qualified SHA and
verify the peeled remote tag matches; preserve existing tags. After a feature
release, merge main into develop by PR so its published tag is in develop's
ancestry for Go pseudo-versions. After a latest-line support patch, similarly
merge that support tip into develop by PR when its changes remain applicable,
so the latest tag is an ancestor. For an older-line exception, port only needed
corrections instead of merging the old maintenance history wholesale.
