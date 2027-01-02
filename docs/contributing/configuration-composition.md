# Value configuration composition

These are the composition rules of the value configurations and of the entry
points that take them: the `Run` groups (`ceph.ClusterConfig`, `ceph.ImageOptions`,
`ceph.OSDStorage`, `ceph.NetworkConfig`, `ceph.ZoneConfig`, `ceph.ClockConfig`,
`ceph.MonitorStorage`) and the operation values
(`ceph.OSDOptions`, `ceph.DaemonOptions`, `ceph.ClientOptions`,
`ceph.ClientContainerOptions`).

## Shape

- A configuration is a plain struct value with unexported fields and chainable
  `WithX` methods. Each method has a value receiver and returns a modified copy.
  There is no pointer builder, no shared mutable state and no universal options
  type: each operation domain has its own type (`OSDOptions` is not a Run
  option).
- An operation takes one trailing typed variadic of its value, for example
  `AddOSD(ctx, ...OSDOptions)`, `AddMonitor(ctx, name, ...DaemonOptions)`,
  `CreateClient(ctx, name, caps, ...ClientOptions)` and
  `WithClient(...ClientContainerOptions)`.
  Go allows only one trailing variadic, so a second input such as the daemon
  image is a field of the configuration type (`OSDOptions.WithImage`), never an
  untyped `...any` bag.
- A `WithX` method exists only when it sets a field that callers really vary.
  No method is added for visual uniformity.

## Composition rules

1. **Unspecified is not empty.** Every field records whether it was set. The
   zero value sets nothing. An explicit empty setting (`WithPlacement(OSDConfig{})`,
   `WithImage("")`) is a setting: the first is an explicit request for the
   defaults, the second is an invalid selection that is refused, never read as
   "no override".
2. **Order and scope.** An operation merges its values in argument order. A value
   that leaves a field unset never erases what another value set.
3. **One owner per field across values.** A field set by two values is refused
   with `ErrInvalidRequest`, also when both agree. There is no
   last-value-wins across values, so argument order never silently decides a
   conflict, and moving a value cannot change the effective configuration.
4. **Replacement within one value.** Calling the same `WithX` twice on one
   value replaces the earlier setting completely, so a derived value can
   override its base (`base.WithImage(a)` then `.WithImage(b)`). This is the one
   place where a later call wins.
5. **Validate the assembled configuration once.** The effective configuration
   (merged fields, cluster defaults resolved, placement normalized, image
   validated) is assembled and validated in one place before any external
   effect: before the topology lock, any registration and any container. A
   refusal changes no state and does not wait for a lock.
6. **Check ordering depends on the operation.** Run prepares options before
   checking the caller context. AddOSD checks the context before composing
   its options. Both reject invalid options before creating resources.
7. **Ownership.** A value owns its data. Copies must not share mutable storage:
   a configuration that holds a slice or map clones it with `slices.Clone` or
   `maps.Clone`, never with `append([]T(nil), v...)`, because the latter turns a
   non-nil empty slice into nil and so erases the explicit-empty distinction that
   validators such as the messenger mode list rely on. An option function
   takes this copy when it is created, not when it is applied: a later change
   to the caller's slice must not reach an option that already exists, and
   each application still resolves its own copy. Validation stays at
   application. Live handles that the operation is meant to reference (for
   example the `*ClientConfig` of a tenant attachment, whose identity the
   ownership check compares by pointer) keep their identity and are never
   cloned. `OSDOptions` holds only strings, so a struct
   copy is already independent.
8. **No second option surface for the dependency.** The grouped value is the
   primary API. The testcontainers escape stays narrow and is documented per
   entry point. Module settings that are `ceph.Option` values are applied to the
   settings and validated, they are not forwarded to a container request (their
   `Customize` does nothing on purpose).

## AddOSD

`AddOSD(ctx, ...OSDOptions)` takes placement and image in one value type:
`AddOSD(ctx, OSDOptions{}.WithPlacement(cfg).WithImage(img))`.

- Placement reuses `OSDConfig`. `WithPlacement` takes its five fields
  (`Host`, `Rack`, `Zone`, `Root`, `DeviceClass`) as one unit, so an explicit placement is never mixed field by field with another
  value's placement (rule 3).
- The image check is the same function as `DaemonOptions.WithImage`
  (`clusterutil.ValidateImageReference`), so MON, MGR, OSD and MDS images are validated alike.
  `DaemonOptions` is the value of `AddMonitor` and `AddManager`.
- Hosts, racks, zones, device class and root are validated and resolved by
  `resolveOSDDefaults` and `normalizeOSDConfig`.

## Run

`Run(ctx, img string, opts ...testcontainers.ContainerCustomizer)` and the
`rbd`, `cephfs` and `rgw` `Run` functions keep the testcontainers signature:
`Run` is the testcontainers-compatible entry point and its single trailing
variadic is the only place for configuration.
When you add an option, also decide how fixture files express it, as
[Reviewing a new Run option](#reviewing-a-new-run-option)
describes.

- **The grouped-carrier pattern (used by every Ceph configuration group).** A
  group is a plain value type with unexported fields and chainable,
  value-returning methods (`ClusterConfig`, `ImageOptions`, `OSDStorage`,
  `NetworkConfig`, `ZoneConfig`, `ClockConfig`, `MonitorStorage`). The value is **not** a customizer and has no `Customize`
  method; passing it straight to `Run` does not compile. Each group has exactly
  one carrier option function, `With<Group>(value) Option` (here
  `WithImageOptions(ImageOptions)`), a `ceph.Option` that `Run` already
  recognises, applies to the cluster settings and validates before any effect.
  The carrier's `Customize` does nothing, so a group never reaches a container
  request. The carrier is not a `WithX` per field: one function per group.
  Docker and container execution policy remains testcontainers-style `WithX`.
- **Service inputs are not forwarded.** `rbd.WithPools`, `cephfs.WithFilesystems`,
  `rgw.WithGateways` and every group carrier are `ceph.Option` values that `Run`
  applies to the settings; they never reach a container request. A test applies a service
  option together with an image set and fails if either is dropped.
- **The `img` argument with an image set.** It is not a second image input: empty
  or equal to the set's Essential (after `All` expansion) is accepted and
  anything else, including the set's MGR image, is `ErrInvalidRequest` before
  effects. Without an image set the argument is the aggregate image.
- **The MGR default.** MGR is the one role with a default: empty, it resolves
  to Essential (after `All` expansion), and `All` may be combined with MGR. It
  is a written rule of `ImageSet`, not a fallback, and no other role gets one.
- **Composition (rules 1 to 5).** The zero value selects nothing. An explicit set
  is a selection: an explicit empty set is refused, not read as unspecified. At
  most one `WithImageOptions` in the variadic selects a set; a second selection
  is refused even when equal, so argument order never decides a conflict. Within
  one value the later `WithImageSet` replaces the earlier one. Everything is
  validated once, before any container, network or volume is created, and
  missing roles that a requested feature needs are refused with no fallback to
  Essential.
- **Copies (rule 7).** `ImageOptions` holds an `ImageSet`, a struct of strings, so a
  struct copy is independent and there is no slice to clone. A member that
  holds a slice must use `slices.Clone`, which keeps nil and non-nil empty apart.
- **Raw customizers.** They reach the first MON's container request only, in
  argument order, after the module's own request options and before the
  messenger environment, the `WithConfigFile` file and the ownership label.

### Topology and placement group

```go
const image = "quay.io/ceph/ceph:v20.2.6"
cluster := ceph.ClusterConfig{}.WithMonitorCount(3).WithOSDCount(3).WithPoolDefaults(3, 2)
c, err := ceph.Run(ctx, image, ceph.WithClusterConfig(cluster))
```

The group holds the MON count, the managers, the initial OSDs, the default
CRUSH root, the pool defaults and the initial pools. Their combination rules
(pool defaults derived from the OSD count, a layout that can hold the default
root and the pools, no initial pools or services without initial OSDs, no
initial CephFS or RGW without initial managers) are checked together in `Run`
before any resource is created.

- **One field per choice.** `WithManagerCount` and `WithNoInitialManagers` set
  one field, and `WithOSDCount`, `WithInitialOSDs` and `WithNoInitialOSDs` set
  another, because each pair or triple is one choice. Within one value the
  later call replaces the earlier one; two values that set the field are
  refused, so "no OSDs" and "three OSDs" can never both be requested.
- **Rules applied.** The zero value changes nothing. A count below one, an
  empty layout, an invalid root and invalid pool defaults are refused as
  explicit invalid settings. `WithPools()` with no argument is an explicit empty
  list. A value is validated as a whole before any of its fields is written.
- **Copies (rule 7).** The layout is cloned with `slices.Clone` and the pools with
  their nested erasure-code settings, when they enter the value and again when
  the settings are written.

### Image group

`ImageOptions` holds the image set and the CephFS and RGW role images.
`WithCephFSImage` and `WithRGWImage` replace their role of the set, or of the
aggregate `Run` image without a set; each is set at most once across values and
a blank image is refused.

### OSD storage group

```go
const image = "quay.io/ceph/ceph:v20.2.6"
storage := ceph.OSDStorage{}.WithBlockSize(256 << 20).WithObjectStore(ceph.OSDMemStore)
cluster, err := ceph.Run(ctx, image, ceph.WithOSDStorage(storage))
```

- **Rules applied.** The zero value changes nothing. Every field records that it
  was set, so `WithBlockSize(0)`, `WithObjectStore("")` and `WithInMemory(0)` are
  refused as explicit invalid settings and never read as the default. Two
  `WithOSDStorage` options that set the same field are refused even when equal;
  different fields compose in any order. Within one value a later call replaces
  the earlier one. The combination rules refuse MemStore with in-memory,
  volume or bounded filesystem storage, and any two of in-memory
  (`WithInMemory`), volume (`WithVolume`) and bounded filesystem
  (`WithFilesystemLimit`) storage, before any resource is created.
- **Reconciliation with `OSDConfig` and `OSDOptions`.** `OSDConfig` is the
  per-OSD placement and `OSDOptions` (AddOSD) is per-call placement and image.
  These storage settings are cluster-wide, and AddOSD reads the cluster
  settings. The store each setting creates is a separate matter: by default
  each OSD keeps its file in its own container, `WithInMemory` and
  `WithVolume` keep every OSD's file in one volume that the cluster shares,
  and `WithFilesystemLimit` creates an independent bounded filesystem for each
  OSD. The selection stays cluster-wide even when the stores are per OSD:
  there is no per-OSD storage choice such as `OSDConfig{}.WithVolume()`, and
  `OSDConfig` does not carry storage. Placement stays in `OSDConfig`; storage
  stays cluster-wide in `OSDStorage`.
- **No slice or map member**, so a struct copy is independent. A member that holds
  one must use `slices.Clone`, which keeps nil and non-nil empty apart.

### Network and messenger group

```go
const image = "quay.io/ceph/ceph:v20.2.6"
network := ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressDualStack).WithSeparateClusterNetwork()
cluster, err := ceph.Run(ctx, image, ceph.WithNetworkConfig(network))
```

The group holds the address family, the separate cluster network, the host
address, the Messenger mode and the Messenger policy. Their combination rules
live together in `Run` (host address needs host network, host network excludes
a separate cluster network and non-IPv4 families, the mapped family excludes a
separate cluster network, a policy excludes `MessengerV2Secure`) and refuse
before any resource is created.

- **What stays out.** `WithHostNetwork` is Docker execution policy and stays a
  testcontainers-style function. `ClientContainerOptions.WithMessengerPolicy` is
  a setting of the `WithClient` container, not a `Run` setting.
- **Rules applied.** The zero value changes nothing. Every field records that it
  was set, so the default family `AddressIPv4` and `MessengerDefault` are settings
  (a second carrier cannot override them), while `WithHostAddress("")`, an unknown
  family or mode and an empty list in a policy are refused as explicit invalid
  settings. Two `WithNetworkConfig` options that set the same field are refused
  even when equal; different fields compose in any order. Within one value a
  later call replaces the earlier one. A value is validated as a whole before any
  of its fields is written, so a refused value changes no setting.
- **Copies (rule 7).** `MessengerPolicy` holds three slices. The value clones them
  with `slices.Clone` when the policy enters it and again when the settings are
  written, so a caller reusing its slices, a derived value and the settings never
  share storage, a nil list stays nil (Ceph's default) and a non-nil empty list
  stays empty and is refused.

### Zone group

```go
const image = "quay.io/ceph/ceph:v20.2.6"
zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(fault.NetemHelperImage)
cluster, err := ceph.Run(ctx, image, ceph.WithZoneConfig(zones),
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(ceph.OSDConfig{Zone: "a"}, ceph.OSDConfig{Zone: "b"})))
```

The group requires the zones, the default quorum zone and the boundary helper image.
Optional `WithMonitorZones`, `WithManagerZones`, `WithMDSZones` and `WithGatewayZones` lists place daemons by name.
`WithStretchMode` names the initial tiebreaker MON. It requires two data
zones and a third zone for that MON, and fixes the replicated pool policy
described in [Regional zones](../guides/regional-zones.md#stretch-mode).
An OSD's zone stays in `OSDConfig`, beside its
other CRUSH placement. The combination rules live in `Run`: zones need bridge
mode, IPv4, an explicit initial layout and a declared zone for every OSD, and
an OSD zone needs zones. For external clients and service overrides,
`Container.WithZone` is a customizer of that container, like `WithClient`.

- **Rules applied.** The zero value changes nothing; two `WithZoneConfig`
  options that set the same field are refused; within one value a later call
  replaces the earlier one. `WithZones` clones its names.

### Clock group

```go
const image = "quay.io/ceph/ceph:v20.2.6"
clock := ceph.ClockConfig{}.WithHelperImage(fault.ClockHelperImage).WithMonitors("a", "b", "c")
cluster, err := ceph.Run(ctx, image,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)), ceph.WithClockConfig(clock))
```

The group holds the clock helper image and the initial MONs to arm for
`fault.ApplyClockOffset`. The combination rules live in `Run`: armed MONs
need the helper image, which is never selected implicitly, and every armed
name must be one of the initial MONs. A MON that `AddMonitor` adds later is
armed with `DaemonOptions.WithClockInstrumentation`, a setting of that
operation, not of `Run`.

- **Rules applied.** The zero value arms nothing. A blank or invalid helper
  image, an empty `WithMonitors()` and a MON named twice are refused as
  explicit invalid settings. Two `WithClockConfig` options that set the same
  field are refused; within one value a later call replaces the earlier one. A
  value is validated as a whole before any of its fields is written.
- **Copies (rule 7).** `WithMonitors` clones its names with `slices.Clone`, and
  the value is cloned again when the settings are written.

### MON storage group

```go
const image = "quay.io/ceph/ceph:v20.2.6"
storage := ceph.MonitorStorage{}.WithVolume()
cluster, err := ceph.Run(ctx, image, ceph.WithMonitorStorage(storage))
```

The group holds where every MON of the cluster, including MONs added later,
keeps its store. The combination rule lives in `Run`: a volume store needs
IPv4 addresses, because a replacement MON binds the address the monmap pins.

- **Rules applied.** The zero value changes nothing. Two `WithMonitorStorage`
  options that both set the volume are refused. `WithFilesystemLimit` takes a
  positive size, and two options that both set it are refused even when equal.
  Within one value a later call replaces the earlier one. `Run` refuses the
  limit together with `WithVolume`, also when they come from two options.
- **No slice or map member**, so a struct copy is independent.

### What stays a function

Docker and container execution policy (`WithHostNetwork`, `WithManagerPorts`,
`WithIdleEntrypoint`, `WithStartupTimeout`) stays a testcontainers-style `WithX`. `WithConfigFile`
follows the `WithConfigFile` convention of testcontainers-go modules, and
`WithAuthConfig` already carries one `AuthConfig` value. Each value group has one preferred carrier.
The deprecated WithAuth and multisite.WithTopology forward to WithAuthConfig
and multisite.WithTopologyConfig respectively.

## Cross-cluster fixture `Run`

`rbd/mirror`, `cephfs/mirror` and `rgw/multisite` have the same single entry
point as every module, `Run(ctx, img string, opts ...testcontainers.ContainerCustomizer)`.

- `img` is the image of the containers the fixture creates (the rbd-mirror,
  cephfs-mirror or gateway daemons) and is required. It is never derived from
  the clusters.
- The fixture configuration is a plain `Config` struct carried by exactly one
  `WithConfig` option. The option's `Customize` does nothing. `Run` refuses a
  missing carrier and a second one before it queries any cluster
  (`multicluster.SplitConfig`). The carrier copies the slices of its config.
- `rgw/multisite` is a released exception to the one-carrier rule, kept
  under the [compatibility policy](releasing.md#stable-versions-and-public-apis):
  `WithConfig` carries a two-zone `Config` with generated realm and zone
  names, and `WithTopologyConfig` carries a `TopologyConfig` of any shape with named
  zones. Both translate their carrier into one internal input of one realm
  builder, each with its own defaults and zone mapping. It is not a pattern
  for new fixtures, which have one carrier.
- The other customizers reach the daemon containers.

## Client entry points stay separate

`Container.WithClient` copies the admin keyring and takes no lock, closed check
or identity validation. `ClientConfig.WithIdentity` copies a scoped keyring,
takes the topology lock, and refuses a terminated cluster, a descriptor from
another cluster, an incomplete creation, a revoked identity and a stale key; its
input is a live `*ClientConfig` handle compared by pointer. They are different
privilege contracts, not configuration variants, so both names stay.

## Reviewing a new Run option

Identify the Run call that consumes the option and how it composes with other settings.
For portable startup values, document the field, omission and explicit zero behavior in the [startup inventory](../../config/README.md#startup-inventory).
Use a named binding for caller-owned inputs such as TLS material and test missing references without exposing values.
For staged operations, explain the exclusion and where to apply the setting.
Check that new fixture carriers cannot enter the raw Customizers list as values or pointers.

Review all roots in the v1 contract tests (`config/wire_test.go`) before accepting an additive field.
If a shared Go type grows a field that v1 should exclude, give the document its own restricted type and map it explicitly.
Update the affected example and add a valid mapping and an invalid case to the conformance tests.
Keep existing field meanings stable across additions.

Update the matching Draft-07 schemas (`config/schemas`) for the common and direct mappings together. Keep the standalone legacy schemas aligned with the legacy wire types.
For a new kind add its direct schema, common branch, wire root, decoder and valid and invalid fixtures in the schema tests (`config/schema_test.go`).
The standard CI unit suite runs these tests, including the mirror documents.
It compares properties recursively with the independent wire expectations, compiles the schemas locally and under simulated tag URLs, and compares the examples and rejection corpus with the decoders.
An omitted field and a stale count bound exercise both failure modes.
