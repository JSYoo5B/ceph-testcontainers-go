# Writing documentation

Write for Go developers who are new to this library. Assume familiarity
with the Ceph service they use. Explain Testcontainers conventions when
they first matter. Link to the relevant section of the official Ceph
manual for basic operations and underlying concepts, especially when a
fixture behaves differently. Prefer the manual for the Ceph release in
question.

## Choose the right place

- The root README introduces the library, gives readers enough context to
  choose a starting point and indexes the main packages and documentation.
- A package README shows what the package can do and how to get started
  from its main types. Link to detailed guides in `docs/`. Keep subpackage
  introductions short. Link related packages where a comparison helps and
  show paths from the module root, such as `rbd/expect` and `cephfs/expect`.
- A walkthrough in `walkthrough/` is one complete Go test that a reader can
  run and adapt. Keep setup, a real client operation, an independent check
  and cleanup in one function, and mark where the reader's code goes. Put
  each topic in its own package and list it in the walkthrough README. CI
  compiles all of them, the ones with go-ceph in the job go-ceph programs, but
  no job runs them against Ceph, so run the documented command after changing
  one.
- Go doc gives each exported constant, variable, type, function and method
  a self-contained contract. Explain what a caller needs to know, especially
  preconditions, ownership, errors and surprising consequences. Name related
  symbols in plain text. Keep links, markup and usage examples out of symbol
  comments. Document new exports alongside their implementation.
- User guides explain how to use a capability and why it works. Optional
  best practices can recommend a combination of capabilities for a particular
  test and explain the tradeoffs. A new feature needs no matching scenario.
- Contributor guides explain how to change, test and release the library.
  Internal documentation explains implementation decisions.

The [documentation home](../README.md) separates guides, best practices,
concepts, internals and contributor instructions. Two pages can share a
subject and title when they answer different questions. Put reference
facts beside the task they affect. Use a comparison table when it helps a
decision. Choose searchable headings over a second hand-maintained keyword
index.

## Keep navigation predictable

Repository entry points such as README files, CONTRIBUTING.md and AGENTS.md
direct readers into `docs/`. Once there, keep the reading path inside
`docs/`. Name packages, symbols and source paths as needed. Do not send
readers back to package READMEs, source files or this module on pkg.go.dev
for an explanation. The [walkthrough index](../../walkthrough/README.md) is the
exception: its tests are examples to run, and the documentation and guide
indexes link to it. If the explanation is missing, mark the destination
with `TODO` in the draft and review those gaps together.

Link directly to authoritative external references, including the Ceph,
Testcontainers and Docker manuals and relevant companion projects. Explain
the point that matters here so readers can compare it with the reference.
Keep development history out of documentation. When an issue is the only
record of a native result, link it from the evidence for that claim and
summarize the observation alongside it. Cite a repository
discussion only when an otherwise unintelligible decision requires context
that the page cannot reasonably convey. Summarize the decision on the page.

## Keep changes local

Split a topic when it serves an independent purpose or unrelated changes
repeatedly touch the same passage. File length alone is a poor guide.
Extract substantial shared explanations into one guide. Repeating a
sentence or two is fine. Mention where the same principle applies so a
future editor can find the related passage.

Change an index or package README when a reader's path changes. Avoid
lists of every method, option or release on shared pages. Keep version
details where they affect a choice, and link to the guide that owns them.

Keep lists of test names and files out of hand-written guides. Name a pattern,
such as `TestKRBD*`; `python3 .github/scripts/tests.py list 'TestKRBD*'` shows
what it holds.
Use one sentence per line when editing shared prose and sort growing lists by title, one entry per line.

## Showing Go code

Use fragments in guides to show how to perform a task. Omit setup and
routine error handling that a Go developer can readily supply. Keep the
steps that determine the outcome. Show error handling when it is the
subject or when omitting it would hide the decision being taught.

In package README fragments, declare important results with their types
and assign with `=`. Keep `err` visible without declaring it and note
omissions once. Readers can distinguish daemon handles from observations
without an editor.

```go
// Error handling omitted for brevity.
var osds []*ceph.OSDContainer
osds, err = cluster.OSDs(ctx)

var states []ceph.OSDState
states, err = observer.OSDStates(ctx)
```

### Go Example tests

Use an `Example...` function primarily to teach a pitfall. Identify the
mistake and its consequence, then show the correct use in compilable Go.
For example, checking the startup error before registering cleanup can
leave a partial cluster behind. Show where cleanup belongs and handle the
error. Keep the example focused on that decision. A guide can walk through
the whole task without a corresponding Example test.

Follow the [testing guide](testing.md) for execution rules. Compiling a
Docker example checks the API calls without demonstrating native behavior.

## Reviewing a change

Describe the behavior at this Git revision. Readers of older releases can
use the corresponding tag. Explain differences between supported Ceph
versions where they matter today. Leave development history, retired
designs and migration accounting to Git history and release notes.

`make python` runs `.github/scripts/check_links.py`, also for a change of documents
only. It checks every relative link in tracked Markdown files: the file exists in
the repository, and an anchor matches a heading or an HTML id of the target. This
includes the incoming links of a section that moved. It does not read code blocks.

The author still has to check what it cannot see: links to other sites, anchors
into files that are not Markdown such as `#L10`, whether a link leads to the
passage that the text promises, and example types against the source. When moving a
section, preserve guidance that has no other home. Before a release, a focused review of affected
guides is [recommended](releasing.md#candidate-checklist).

## Evidence records

Give each independently archived JSON report a schema_version starting at 1.
Increment it for incompatible changes, independently of the archive manifest.
Use lower-case kebab-case for new enum values. Preserve released spellings
when extending an existing enum so stored evidence remains comparable.
