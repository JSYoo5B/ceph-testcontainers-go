# Fixture daemon timing

Timing profiles prepare disposable fixture state. They shorten selected daemon
waits whose native behavior has been checked, or, for the RGW sync lease
period, replace a wait the fixture itself shortened; they do not accelerate clocks,
physical I/O, authentication expiry or failure detection. Every profile is
opt-in. Separately, [CephFS mirroring](cephfs-mirror.md) always sets a
one-second directory scan interval on every owned daemon to shorten discovery
delays, even without a timing profile.

| Scenario | Configuration | Scope |
| --- | --- | --- |
| Repeated directory-pin handoffs | `fs.OverrideTiming(ctx, cephfs.TimingProfile{DirectoryPins: true})` | Current owned active MDSs; restore the returned configuration handles |
| Incremental RGW multisite sync | `multisite.Config{Timing: multisite.TimingProfile{IncrementalSync: true}}` through `WithConfig` | Gateways started by this fixture, including its added zones |
| A zone that does not answer for longer than half the gateways' 30-second sync lease period | `multisite.TopologyConfig{Timing: multisite.TimingProfile{SyncLeasePeriod: 5 * time.Minute}}` through `WithTopologyConfig`, or the same field of `multisite.Config` | Gateways started by this fixture, including its added zones |
| RBD journal replay polling | `rbdmirror.Config{Timing: rbdmirror.TimingProfile{JournalPolling: true}}` through `WithConfig` | Journal receiver daemons started by this mirror |

The startup profiles apply native arguments only to their owned daemons. They
outlive individual client requests and end when those daemons terminate; they
write no persistent central configuration entry. Their command-line settings
take precedence over local files and central configuration. Do not replace the
fixture's required command, entrypoint or internal environment with a Docker
customizer. A partial fixture returned with an error still needs termination.

For mClock startup I/O and allocation policy, see
[OSD startup calibration](osd-startup-benchmark.md).

## Profile details

Each package documents its profile beside the operations it shortens: the
qualified releases and native settings, what the profile leaves at native
timing, how its condition ends and what a test must still check. See
[CephFS directory-pin timing](cephfs.md#directory-pin-timing),
[RGW incremental sync timing](rgw-multisite.md#incremental-sync-timing),
[RGW sync lease period](rgw-multisite.md#sync-lease-period)
and [RBD journal polling timing](rbd-mirror.md#journal-polling-timing).

## Delays that define the assertion

The clone worker's `mgr/volumes/snapshot_clone_delay` defaults to zero. An
injected delay is useful when a test needs a pending clone long enough to
observe source protection, cancellation, duplicate-target refusal or a native
copy failure. It is a MGR-module setting shared across filesystems. A running
worker captures the delay; restoring the central setting does not shorten its
already-started sleep. Use existing `override.SetConfig` handles only in an
explicitly owned clone scenario, and preserve its full observation/setup
window. There is no default clone wait to remove and no filesystem-scoped
acceleration profile for this global setting.

Authentication ticket lifetimes and renewal windows are also part of the
assertion. `ceph.WithAuthConfig(ceph.AuthConfig{...})` already groups startup MON and
service TTLs. This fixture writes them into local configuration, which takes
precedence over a central override. Already issued tickets retain their encoded
validity; a server setting cannot retroactively shorten their expiry. Preserve
observation across the required number of lifetimes and outages beyond expiry.
See [Messenger client fixtures](messenger-client-fixtures.md).

## Rechecking a profile

Each profile accepts only the patches that it was measured on, one by one.
It reads the patch from the daemon's own binary, so a role image counts and
the cluster's release does not.

| Profile | Accepted patches | Supported releases it refuses |
| --- | --- | --- |
| `DirectoryPins` | 19.2.5, 19.2.7, 19.2.8, 20.2.4, 20.2.5, 20.2.6, 21.2.1, 21.2.2 | none |
| `JournalPolling` | 19.2.7, 19.2.8, 20.2.4, 20.2.5, 20.2.6, 21.2.1, 21.2.2 | none |
| `IncrementalSync` | 19.2.7, 19.2.8, 20.2.4, 20.2.5, 20.2.6, 21.2.1, 21.2.2 | none |

Other patches return `ceph.ErrNotImplemented`, except that RGW before
Ceph 18 lacks the poll options and returns `ceph.ErrUnsupported`.

The profiles were measured on Linux only. A configured value, or an effective one
that you read back, is no proof that a wait became shorter: measure the wait of
your own scenario if the test depends on it.
How to repeat the measurement is in
[Timing measurements](../contributing/testing.md#timing-measurements).
