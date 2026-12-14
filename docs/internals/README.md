# Internals

Follow a resource from admission to recovery. For public usage, start
with the [user guides](../guides/README.md).

- [Image requirement checks](image-requirements.md) connect operations to probes and the image project's contracts.
- [Desktop module loading](desktop-module-loading.md) traces the setup helper and its journal.
- [MON volumes](mon-volume-storage.md) explain how a replacement recovers its identity and joins the quorum.
- [OSD storage](osd-storage.md) follows a store through bootstrap, detach and reopen.
- [Configuration composition](../contributing/configuration-composition.md) describes how explicit values survive option merging.
