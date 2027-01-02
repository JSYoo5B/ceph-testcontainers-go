# Image requirement checks

The library owns the operation requirement list in
`ceph/preflight/images.go`. Its
`imageContracts` registry has one entry per contract with its checks, its
container options and its probe. The zone boundary and Dashboard contracts need
several containers, so their entries name an observation that starts them
instead. Image tags and role names alone cannot establish that a requirement
was observed.
[`preflight.ObserveImages`](../guides/ceph-preflight.md) checks only the
contracts the caller requests. A complete role-image qualification remains the
images repository's responsibility.

The table identifies where each probe runs and how it classifies results.

| Contract | Probe implementation |
| --- | --- |
| Block I/O | `internal/blockio` image gate, also used by the keeper |
| Netem | `internal/netem` image report and `CheckImage` |
| Zone boundary | `ceph/internal/zoneimage` router/route-agent tool probe and shared refusal |
| Packet capture | `internal/captureprobe` image report and `CheckImage` |
| Clock | `internal/clockimage` file read and manifest/ELF admission |
| Native commands | `internal/supervised` Python supervisor and missing-interpreter classification |
| Offline store tools / MON validation | `probeOfflineImage` in `ceph/preflight/image_checks.go` uses the shared `internal/supervised` supervisor and preflight-only `shutil.which` lookups. |
| MON bootstrap | The marked image-tools block of `ceph/internal/scripts/mon.sh` and its bootstrap refusal parser |
| RGW metadata transport | `internal/roleprobe` curl lookup and missing-tool classification |
| Immutable object cache | `internal/supervised` Python supervisor plus `internal/rbdcache` image lookup and per-requirement refusal |
| Dashboard | `internal/mgrimage` refusal over `Observer.MGRModules` native metadata |

Maintain the offline executable lists in `imageContracts` by hand. Check the
four individual tool contracts against the commands callers pass to the OSD
and MON offline tools. For `ImageContractMonitorValidation`, check both
`recoveryStoreCheck` and `validateRecoveryStore` in `ceph/mon_recovery.go`.
Reopen runs those commands in the retained MON image. Changing a command
there does not update the preflight lookup automatically.

The `netem` contract checks the network fault helper's `sh`, `sleep`, `tc`, `ip`
and `python3` requirements. Zone setup uses the separate `zone-boundary`
contract: the `sleep`, `sh`, `cat`, `wc` and `ip` tools used by
`ceph.ZoneConfig.WithHelperImage`. A minimal zone helper can satisfy that
contract without carrying `tc` or `python3`. The zone image check reports a
missing `cat` or `wc` as a missing image requirement.

The immutable object cache contract checks the same Python supervisor as native
commands, including its required Linux process APIs. It also records the four
cache-specific image lookups separately: the `ctypes`/`renameat2` binding,
`flock`, the cache executable and the parent-cache plugin. A successful Python
binding lookup alone does not establish that supervised cache commands can run.

The Dashboard check creates an owned MON/MGR fixture with an explicit bootstrap
image. Importing the Python module with substitute embedded bindings is not
native `CanRun` evidence. The clock check reads an unstarted container and
applies the operation's admission checks; it does not load the interposer into
every supported target image.

## Compare the two repositories

The images repository documents the requirements in `docs/IMAGE_REQUIREMENTS.md`
and `docs/EXTENSIONS.md`. Its **Library preflight checks** table maps the library's
stable contract/check pairs to those requirements. Compare a pair of checkouts
before publishing a changed contract:

```sh
python3 .github/scripts/check_image_requirements.py \
  --images-root ../ceph-testcontainers-images
```

The comparison reads the registry and typed constants from library source; it
keeps no copied list of expected check keys. It requires exactly the documented
contract/check pairs, refuses duplicates and unsupported registry expressions,
and checks that every table row links to an existing requirement document and
heading. New, removed or misassigned requirements fail the comparison. The
tooling tests remove rows, change contract assignments and break links to verify
those failures. Neither the library nor the comparison imports or executes the
images repository's checker.

This is a source/documentation consistency check. It does not replace the
positive and missing-requirement native tests of each image contract,
or the images repository's image qualification and publication checks.
