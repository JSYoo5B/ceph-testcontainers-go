# Maintained branches and release candidates

| Branch | Change path | Release responsibility |
| --- | --- | --- |
| `develop` | Default branch and base for feature, fix and CI pull requests. | The next feature release; freeze unrelated merges during candidate qualification. |
| `main` | Promote the reviewed `develop` tip by pull request. | Production history and publication point for feature releases. |
| `support/X.Y` | Register from that line's latest published stable tag only when a patch is needed. Patch by PR from the maintenance tip. | Independent patch qualification and publication, without next-version features. |
| `release/*` | Reserved names; no branches or new registrations. | Candidates use the promotion PR; published-line patches use `support/X.Y`. |

A maintainer records a COMMENT review of the exact PR head, addresses findings
and resolves review threads before merge. The repository has one maintainer:
rules require a PR, resolved conversations and zero approvals. The maintainer
checks the review comment; GitHub does not enforce it through approval count.
Use merge commits and the expected head SHA when merging. No rule grants a bypass.

Every maintained branch requires the [Code checks](ci.md#code-checks) and
`Required requested CI`. `develop` also requires `Integration tests`, `main` and
`support/X.Y` require `Release tests`, which cover every supported release. A
pull request to `support/X.Y` must also be up to date. A pull request to `main`
need not be, because its merge commits are not on `develop`; the
[evidence](#publish-the-checked-commit) refuses a merge whose tree was not
tested. The rules are written in `.github/scripts/git_flow.py`.

## Select and correct a candidate

Both `Release tests` and the evidence command require the source of a promotion
to be `develop` of this repository. A fork's `develop` does not qualify.
Patch pull requests to `support/X.Y` can use ordinary topic branches.

A promotion pull request identifies the reviewed head, the target and the
tested merge. While it is open, only corrections that block the release merge
to develop, so features for the next version wait until publication.

1. Review the intended develop tip and main tip as full SHAs. Open the promotion
   PR with `gh pr create --base main --head develop --title '<version> candidate'
   --body-file <prepared-description>`. Compose the body from the template.
   Editing the title, the body or the base starts no run. Close and reopen the
   pull request, or push a commit, to test against a new base.
   Use the maintainer's authenticated CLI or a normally authorized App token, not a
   workflow's `GITHUB_TOKEN`. GitHub's [event/token rules](https://docs.github.com/en/actions/concepts/security/github_token)
   can suppress runs or require approval for PR events from that token.
2. Its checks run every automatic test on every supported release and network
   mode, on the merge commit that GitHub prepares (see
   [Release pull requests](ci.md#release-pull-requests)). A manual run cannot
   replace them.
3. If a defect blocks the candidate, record the failed run/attempt and old
   candidate SHA. Review and merge the correction to develop through an ordinary
   PR. That merge advances the promotion's head and emits `synchronize`, which
   runs every check for the new test merge. Record the old/new head,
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
A changed candidate always needs new runs, because no earlier result is reused.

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

The patch's pull request runs the same checks as a promotion.
Publish from that support merge after `evidence` succeeds. A patch of the latest
stable line may be marked latest; an approved earlier-line patch must not be.
After routine eligibility ends, stop updates except for individually approved
patches. Existing maintenance refs retain their protections and tags.

## Register maintenance and verify rules

`git_flow.py` uses authenticated `gh`. `plan` and `verify` only read. `apply`
needs repository administration.

```sh
python3 .github/scripts/git_flow.py plan --line support/1.2
python3 .github/scripts/git_flow.py apply --line support/1.2
python3 .github/scripts/git_flow.py verify
```

The new branch starts at the latest published stable patch of its line.
Rules are installed before the branch is created. A repeated `apply` changes
nothing. To change a rule, edit `git_flow.py` through a pull request, then run
`plan` and `apply` from the merged commit.

An existing
support branch is updated by PR, never registered again or reset.
`v*` tag rules block update and deletion while permitting new tags.

Published tags preserve release history. Keep published-line maintenance refs
under `support/X.Y`; do not retain duplicate `release/X.Y` refs. An existing
support branch does not authorize a patch on an older line. The reserved-name
and archived-release rules keep the unused release namespace protected.

An older support tag may lack the current validation tooling; include the
necessary tooling in the first reviewed patch PR so its required checks can
run.

## Publish the checked commit

Check out the exact post-merge tip of the publication branch and run the evidence
command there. It reads from the files of that commit which jobs a release needs:

```sh
python3 .github/scripts/git_flow.py evidence --branch main --sha <full-production-merge-sha>
python3 .github/scripts/git_flow.py evidence --branch support/1.2 --sha <full-support-merge-sha>
```

It requires that the commit is the tip of the branch and the merge of one pull
request, that the newest runs for that pull request and target passed every
required job and every topic on every supported release, and that the tree they
tested is the tree of the merge. A run for another pull request or target with
the same head does not count. The command skips a newer run only if its
`Tested tree` note identifies another pull request. A missing or ambiguous
note, including a cancellation before the note, stops qualification. If
`main` moved after the last run, the trees differ and the command refuses.
Merge `main` into `develop` then and promote again. Review failed attempts under
[Preparing a release](releasing.md).

Publication needs separate authorization. Tag the literal qualified SHA and
verify the peeled remote tag matches; preserve existing tags. After a feature
release, merge main into develop by PR so its published tag is in develop's
ancestry for Go pseudo-versions. After a latest-line support patch, similarly
merge that support tip into develop by PR when its changes remain applicable,
so the latest tag is an ancestor. For an older-line exception, port only needed
corrections instead of merging the old maintenance history wholesale.
