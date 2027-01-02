# Temporary cluster settings

Import `github.com/JSYoo5B/ceph-testcontainers-go/override` alongside `ceph` to
put a running cluster into a policy or admission state that a test needs for a
while, and to put it back: fence one client session, hold an OSD flag, enable
or disable an MGR module, lower the full ratios, raise the debug level of one
OSD, MGR or MDS, set a central configuration entry or change the messenger
policy. Overrides
build test conditions; they are not a cluster administration tool. See
[API purpose and purpose tags](api-purpose.md).

## Order of use

1. **Start a cluster** with `ceph.Run`.
2. **Apply the override** the scenario needs:

   | Condition | Function | Handle |
   | --- | --- | --- |
   | Fence one client session | `AddBlocklist` | `BlocklistHandle` |
   | Hold a global OSD flag (`noout`, `nodown`, ...) | `SetOSDFlag` | `OSDFlagHandle` |
   | Keep one owned OSD in during a stop | `SetIndividualOSDNoOut` | `OSDFlagHandle` |
   | Enable or disable an MGR module | `SetMGRModule` | `MGRModuleHandle` |
   | Make the cluster (near)full with little data | `SetFullRatios` | `FullRatiosHandle` |
   | Raise one OSD, MGR or MDS runtime debug level | `SetDebugLevel` | `DebugLevelHandle` |
   | Set one central configuration entry | `SetConfig` | `ConfigHandle` |
   | Change accepted client connection modes | `SetMessengerPolicy` | `MessengerPolicyHandle` |

3. **Run the SUT** under the condition and check its behavior.
4. **Observe** the cluster side with the read-only APIs that stay in `ceph`
   (`Observer.BlocklistEntries`, `Observer.OSDFlags`, `Observer.MGRModules`,
   `Observer.FullRatios`, `Observer.Configuration`, `Observer.HealthDetails`).
   `BlocklistHandle.Status` tells the handle's own
   [fence](fault-injection.md#fencing-a-client-session) from an outside renewal.
5. **Restore** with the handle when the scenario needs the cluster back.

```go
hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
// hold is never nil: after a refusal its Restore does nothing.
t.Cleanup(func() {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := hold.Restore(cleanupCtx); err != nil {
		t.Errorf("restore noout: %v", err)
	}
})
if err != nil {
	t.Fatal(err)
}
// Stop an OSD and check the SUT while data is not rebalanced away.
```

To isolate one maintenance target, use
`override.SetIndividualOSDNoOut(ctx, cluster, osd.ID)`.
Only `noout` is supported. The override reads the selected OSD's explicit
state in `osd dump`, even when a global or inherited flag already suppresses
automatic out marking. It leaves an existing explicit bit in place. Check
the unprotected control separately and keep global settings independent.
Restore checks the original cluster FSID and registered OSD UUID. Do not
race external replacements or flag changes with either call. A native
numeric selector cannot enforce an expected UUID, and a repeated write
of the same bit leaves no ownership evidence.

## Concepts and limits

- Every function returns a non-nil handle, so its `Restore` can be registered before the
  error is checked. A refused call returns a handle that owns nothing; an
  uncertain one (the change may have been applied) returns a real handle
  whose `Restore` first waits for its outstanding native write. `Restore` undoes only what the call did, is
  shared by copies of the handle and is retryable with a fresh context. A lost
  native completion reply keeps ownership held and makes restoration return
  an error. Terminate the disposable cluster when completion cannot be proven.
- `Terminate` does not undo overrides: the change ends with the disposable
  cluster. There is no expiry or scope-exit restoration.
- One override per target: a second handle for the same session, flag,
  module, threshold set, daemon option or configuration key is refused.
- Ceph offers no compare-and-swap for these settings: other writers must not
  race an override and its restoration.
- Overrides verify the stored state, not its effect: a configuration entry can
  be shadowed by local configuration, some options apply only at daemon start,
  and a full-ratio change takes effect only when the OSDs report it.
- Debug levels are a narrow diagnostic window for one daemon and option around
  one operation, not a logging default; restore them with a context of their
  own and register them with `finalize.Finalization.TrackDebugLevel`. Each role
  has two options: `debug_ms` and its own subsystem (`debug_osd`, `debug_mgr`,
  `debug_mds`). The window follows the daemon's incarnation, not its name: an
  MDS or MGR that respawns (`ceph mds fail`, `ceph mgr fail`, a changed module
  set) comes back with a new GID and without the level, and its window ends
  `target-changed` instead of being restored.
- Fault settings such as `ms_blackhole_client` are not debug levels. For an
  ordered daemon-local recipe, compose `SetDebugLevel` with the daemon's admin
  socket as described in
  [Ordered runtime settings on one daemon](fault-injection.md#ordered-runtime-settings-on-one-daemon).

## Related guides

Scenarios
that combine overrides with faults are in
[Fault injection](fault-injection.md); failure archives in
[finalize](ceph-finalize.md).
