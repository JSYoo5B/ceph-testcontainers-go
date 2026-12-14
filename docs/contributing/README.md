# Contributor guides

## Plan a change

- [Module contracts](module-contracts.md) cover fixture entry points, dependencies, images and publication privacy.
- [API purpose](../guides/api-purpose.md), [naming](api-naming.md) and [configuration composition](configuration-composition.md) guide public API design.
- [Writing documentation](documentation.md) covers package pages, guides, Go doc and Example tests.
- [Ceph compatibility](bug-compatibility.md) explains when to introduce or retire a workaround.

## Verify the result

- [Run local checks](testing.md#local-checks-without-docker) or [add an integration test](testing.md#writing-a-new-integration-test).
- [Run one native batch](testing.md#one-ci-batch-exactly-as-ci-runs-it) and [diagnose a failure](ci.md#reading-a-failing-batch).
- Review [test doubles](test-double-inventory.md), [structural reports](structural-review.md) and [CI selection](ci.md).

## Ship a change

Choose the [target branch](git-flow.md), check [compatibility](releasing.md#stable-versions-and-public-apis)
and follow the [release checklist](releasing.md#candidate-checklist).
