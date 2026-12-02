# Image requirement checks

The library owns the operation requirement list in
[`ceph/preflight/images.go`](../../ceph/preflight/images.go). Its
`imageContracts` registry selects shared operation probes; the names of image
tags or roles never imply that a requirement was observed.
[`preflight.ObserveImages`](../../ceph/preflight/README.md) checks only the
contracts the caller requests. A complete role-image qualification remains the
images repository's responsibility.

The probes and their classification are shared at these source locations:

| Contract | Operation probe |
| --- | --- |
| Block I/O | `internal/blockio` image gate, also used by the keeper |
| Netem and zone helper | `internal/netem` image report and `CheckImage` |
| Packet capture | `internal/captureprobe` image report and `CheckImage` |
| Clock | `internal/clockimage` file read and manifest/ELF admission |
| Native commands | `internal/supervised` Python supervisor and missing-interpreter classification |
| MON bootstrap | The marked image-tools block of `ceph/internal/scripts/mon.sh` and its bootstrap refusal parser |
| RGW metadata transport | `internal/roleprobe` curl lookup and missing-tool classification |
| Immutable object cache | `internal/rbdcache` image lookup and per-requirement refusal |
| Dashboard | `internal/mgrimage` refusal over `Observer.MGRModules` native metadata |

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
positive and missing-requirement native tests of each shared operation probe,
or the images repository's image qualification and publication checks.
