# Writing documentation

Write for developers who know Go and Ceph and are new to this library.
Start with what they want to test. Give them enough context to choose the
next step, then link to the page that explains it.

## Where to make a change

- The [root README](../../README.md) introduces the library and helps a
  reader choose a fixture. Keep the main example short enough to show what
  a test can do with the cluster it creates.
- A package README shows how to get started and where to go from the main
  value the package returns. Show the decisions that affect the next step,
  such as whether a client runs in a container or on the host.
- Go doc owns each exported symbol's contract, including when to use it,
  errors, resource ownership and limits. Document a new export alongside
  its implementation. See [API naming](api-naming.md) for review requirements.
- A user guide explains a task or scenario in depth. Keep shared concepts
  and examples in the repository so readers can use the guide at their
  release tag.
- [Contributing](../../CONTRIBUTING.md) directs contributors to development,
  testing and release procedures. Keep each procedure in one place.

Update a package README when the way a reader starts, chooses a path or
finds the next guide changes. Adding another method to an existing type
rarely changes that path. Lists of every option and method make unrelated
changes compete for the same lines and duplicate Go doc.

## Showing Go code

In package README fragments, declare important results with their types
and assign with `=`. Readers can see which value to use next without an
editor. For example, a test controls OSDs through handles and inspects
their state through observations.

```go
// Error handling omitted for brevity.
var osds []*ceph.OSDContainer
osds, err = cluster.OSDs(ctx)

var states []ceph.OSDState
states, err = observer.OSDStates(ctx)
```

Keep the name `err` visible when a call also returns an error. Omit its
declaration and mark omitted error handling once. Use ordinary error handling in runnable
examples and when the error path itself is the subject. Explain cleanup
where the reader first takes ownership, then link to the
[cleanup guide](../guides/contexts-and-cleanup.md) for details.

## Reviewing a change

Describe current behavior. Keep development history in issues, pull requests
and Git history. Leave out retired designs, rename histories and migration
accounting. Keep a warning when it explains a concrete mistake and its
consequence.

Check example types against the source and follow changed
links in rendered Markdown. When moving a section, check incoming links and
preserve guidance that has no other home. During drafting, mark a missing
destination with `TODO` so it can be found when reviewing the full path.
