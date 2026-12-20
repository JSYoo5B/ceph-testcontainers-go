# Fixture configuration v1

Use [minimal](examples/minimal.json) for ordinary defaults, [quorum](examples/quorum.json) for MON-only tests, [hosts](examples/hosts.json) for host failure domains or [volumes](examples/volumes.json) for an initialized RBD pool.
Use [regions](examples/regions.json) for three availability zones of one storage cluster.
Use [realm](examples/realm.json) with DecodeMultisite to link two independent storage clusters.
Copy the file from the same Git tag as your module into your test package.
We suggest naming it `ceph-testcontainers.json`. Read it with os.ReadFile or embed its bytes.
Pass the result of Decode as one option to ceph.Run or a service wrapper.
A logical host is a CRUSH bucket on the fixture engine, with no implication about physical co-location.

## Wire contract

Use the [cluster guide](../docs/guides/cluster.md#fixture-configuration-files) and [Go example](example_test.go) to load a file.
The closed JSON object keeps types explicit and needs only standard library tokens for duplicate detection.
Three generated placements need only `{"Version":1,"OSDs":{"Count":3}}`.
An ordered Layout can express h1, h2, h1 without grouping by host and losing order.
Literal references suffice, so v1 has no expression evaluator, templates or reconciliation.
[JSON object uniqueness](https://www.rfc-editor.org/rfc/rfc8259#section-4) is mandatory here.
Supporting [YAML scalar resolution](https://yaml.org/spec/1.2.2/#102-json-schema) and aliases would add a second interpretation without adding a placement.

Require one UTF-8 JSON object with integer Version 1.
Reject unknown versions, unknown or case-changed fields, repeated decoded keys, null anywhere, extra roots and trailing non-whitespace.
All decoders return errors matching `ceph.ErrInvalidRequest` for refused documents and bindings.
The root Version is checked before schema fields in either key order.
Decoder errors identify the containing field or array index and omit input values.
Use plain nonnegative decimal integers within Go int range (signed int64 for bytes), JSON booleans and literal strings.
Objects are unordered and arrays retain order.
Omit any optional field to leave its grouped setting available to other options.
Within a plain Go value such as a pool, auth or filesystem, omission uses that member's Go zero value, as does an explicit zero, false or empty string.
An empty such object requests its defaults subject to required names.
Empty grouping objects set nothing except the required choices below.
A changed interpretation requires a new version.
Decode checks shape and choices. Run validates settings after composition and before allocation, including names, ranges, references, images and service prerequisites.

## Startup inventory

Each row selects the corresponding Go setter or struct fields in [configuration composition](../docs/contributing/configuration-composition.md).

| Document field | Go owner and observable effect |
| --- | --- |
| Monitors | ClusterConfig.WithMonitorCount, positive quorum size (1, even allowed) |
| Managers | WithManagerCount or WithNoInitialManagers, exactly one positive Count or None true (default one active, extras standby) |
| OSDs | WithOSDCount, WithNoInitialOSDs or WithInitialOSDs, exactly one positive Count, None true or nonempty Layout (default two up/in) |
| DefaultCRUSHRoot, OSDs.Layout[] | WithDefaultCRUSHRoot (default `default`), OSDConfig strings Root (inherits), Zone, Rack, Host (osd-ID), DeviceClass. Names use letters, digits, underscore, dot or dash, start alphanumeric or underscore and respect the OSD namespace and unique bucket parent. Zone also selects the network. |
| PoolDefaults | WithPoolDefaults requires both Replicas and MinSize, 1 ≤ MinSize ≤ Replicas ≤ 10. Defaults min(2, positive OSD count) and 1. |
| Pools | WithPools, an array of PoolConfig. Empty owns the list with no generic pools. Unique Name required. Name, Application, CRUSHRoot and DeviceClass use up to 128 CRUSH name characters. PGNum takes a positive uint32 that fits int, or 0 for 8, with autoscaling off. Replicas and MinSize 0 inherit. FailureDomain is osd (default), host, rack or zone. CRUSHRoot and DeviceClass filter eligible distinct domains before placement. NoHashPSPool true disables hashpspool. |
| Pool ErasureCode | Optional object with K ≥ 2, M ≥ 1, sum ≤ 128. Require that many domains and zero Replicas. MinSize ranges from K to K+M and defaults to K+1. AllowOverwrites enables partial writes for data pools. |
| OSDStorage | WithOSDStorage applies across OSDs. ObjectStore bluestore (default) or memstore. BlockSize ≥ 64 MiB (default 1 GiB sparse). InMemory bounds a shared tmpfs and FilesystemLimit bounds each OSD filesystem separately, both in positive bytes. Volume true requests persistent container storage. Use one backing choice and keep BlueStore settings off MemStore. StartupBenchmark native or skip sets the flag, omission leaves it untouched. |
| MonitorStorage | WithMonitorStorage selects Volume true (IPv4) or positive FilesystemLimit bytes, otherwise ordinary container storage. |
| Network | WithNetworkConfig selects AddressFamily ipv4 (default), ipv6, mapped or dual, SeparateClusterNetwork true for a second bridge, MessengerMode default, v2Only or v2Secure. MessengerPolicy contains Monitors, Managers and OSDs ordered nonempty arrays of crc or secure. Omitted lists inherit. Secure-only fixes all modes. |
| Zones | WithZoneConfig Names lists at least two unique zone strings (1–63 name characters), QuorumZone references one. Monitors and Managers are arrays of Name and Zone pairs for named daemons, including future additions. Empty lists select no overrides. Unlisted names use QuorumZone. Every initial OSD needs a declared Zone. Use IPv4 bridge and supply HelperImage in this object or through ZoneConfig.WithHelperImage. |
| ClockMonitors | ClockConfig.WithMonitors, nonempty unique initial MON names starting at a, with ClockHelperImage or ClockConfig.WithHelperImage. Arms instrumentation only. |
| Auth | WithAuth owns one AuthConfig. KeyType aes or aes256k subject to image support, omission retains image defaults. ServiceCipher and PreferredCipher default to KeyType. Omitted or empty AllowedCiphers selects their distinct union. Otherwise list each required type once. Cipher settings need KeyType. MonTicketTTL and ServiceTicketTTL are nonnegative Go duration strings such as "10.5s", zero leaves defaults. |
| RBD | rbd.WithPools array of replicated pools, initialized in order. Empty suppresses the rbd.Run default pool rbd. |
| CephFS | cephfs.WithFilesystems nonempty array. Name uses up to 110 pool name characters starting with a letter or underscore and defaults to tc-cephfs. MetadataPool and DataPool are pools named with -metadata and -data suffixes by default. AdditionalDataPools is a pool array (empty adds none). ActiveMDS 1–256 defaults to 1, StandbyMDS 0–2147483647 defaults to 0. StandbyReplay enables replay. NoInitialMDS true requires zero counts and no replay. |
| RGW | rgw.WithGateways nonempty array. Name starts with a letter or digit followed by pool name characters and defaults to default and Region to us-east-1. Region rejects leading or trailing whitespace, an initial dash and control characters. SkipUserCreation true omits the generated test user. |

Plain Run adds no services.
cephfs.Run and rgw.Run each supply their own omitted list as `[{}]`.
Even an empty RBD list registers a service, so all services need OSDs and CephFS and RGW also need managers.
Repeated document ownership of a grouped field, host mode, startup timeout, auth or service kind fails even for equal settings in either order with Go.
Wrapper defaults yield to explicit settings.

## Execution and external inputs

The file can select the full image set and execution policy.
Run also accepts disjoint typed options beside the document.
Use trusted files and supply only the bindings they should be able to select.

| Field | Equivalent and constraints |
| --- | --- |
| Images.Set | ImageOptions.WithImageSet with string fields All, Essential, MGR, Client, CephFS, RBDAux and RGW. All supplies every role and allows only MGR alongside it. Otherwise supply Essential. MGR inherits Essential and other roles need explicit images when used. |
| Images.CephFS, Images.RGW | WithCephFSImage and WithRGWImage override their respective role in the set. Empty overrides fail. |
| Network.HostNetwork | true selects WithHostNetwork. Omission defaults to bridge. Host mode requires IPv4 and excludes separate networks, regional zones and published manager ports. |
| Network.HostAddress | WithHostAddress requires host mode. Omission selects loopback in host mode. |
| ManagerPorts | WithManagerPorts takes a nonempty array of distinct TCP port numbers from 1 to 65535 in bridge mode. Omission publishes none. |
| StartupTimeout | WithStartupTimeout takes a positive Go duration string such as "6m". Default 3 minutes. |
| ConfigFiles | Ordered array of objects with exactly one string Text (native ceph.conf) or Ref (name in Bindings.ConfigFiles). Run reads each bound path just like WithConfigFile. The same reserved keys, syntax and 64 KiB limits apply. Later entries replace earlier values across files, including adjacent WithConfigFile options. |
| RGW[].Realm, Zonegroup, Zone | Scope strings for an existing realm. Setting a gateway scope does not provision that realm. |
| RGW[].TLS | Name of an rgw.TLSConfig in Bindings.TLS. Omit for plain HTTP. The gateway option copies certificate and key bytes. |
| Customizers | Ordered array of names in Bindings.Customizers. Only supply raw container customizers. Pass decoded documents and typed settings directly to their Run calls. Decode rejects nested documents and fixture options, including pointers to typed options. They run on the first MON at the document's position among the other options. Preserve its bootstrap settings. |

With Images.Set, pass an empty positional image or the resolved essential image.
Without it, supply a positional image.
Use a tag appropriate for the selected release and workload.
For example, this file supplies every role from one image and requests a named TLS listener.

```json
{
  "Version": 1,
  "Images": {"Set": {"All":"quay.io/ceph/ceph:v20.2.5"}},
  "Network": {"HostNetwork":true, "HostAddress":"127.0.0.1"},
  "ConfigFiles": [{"Ref":"site"}],
  "RGW": [{"Name":"objects","TLS":"listener"}],
  "Customizers": ["labels"]
}
```

Resolve names in Go before using the standard startup and cleanup sequence.

```go
opt, err := config.Decode(data, config.Bindings{
    ConfigFiles: map[string]string{"site": configPath},
    TLS: map[string]rgw.TLSConfig{"listener": tlsConfig},
    Customizers: map[string]testcontainers.ContainerCustomizer{
        "labels": testcontainers.WithLabels(map[string]string{"suite":"objects"}),
    },
})
```

Missing references fail Decode without reading a file or invoking a callback.
Empty ConfigFiles and Customizers arrays do nothing.
The caller owns file contents and callback state across runs.
Use WithIdleEntrypoint on client containers.
Client grants, live handles, manager changes before gateway startup, faults and mirror peers require staged operations.
Run derives FSIDs, runtime IDs, addresses, ports and credentials.

## RGW multisite

Use DecodeMultisite for a separate Version 1 realm document.
It returns one option for multisite.Run and takes a map of cluster names to live handles.
Each reference must resolve to a different fresh storage cluster with the same network mode.
Leave standalone RGW off these clusters.
Pass the gateway image to multisite.Run.
Optional Realm names the realm (generated by default) and SetupImage overrides the RGW administration image for all zones.
Timing.IncrementalSync is a boolean for qualified releases.
Timing.SyncLeasePeriod is a duration string, zero for the fixture default or 30–238609294 whole seconds.

Choose exactly one layout.

- Pair is multisite.WithConfig. Source and Destination reference clusters. Source is metadata master. SourceZone and DestinationZone default to generated names. Zonegroup defaults to us-east-1.
- Zones is multisite.WithTopology with at least two entries, each with Name and Cluster. An optional entry Zonegroup must match the common Zonegroup (default us-east-1). MetadataMaster selects a zone by name, defaulting to the first.
- Zonegroups is multisite.WithTopology with named groups, each with a nonempty Zones array and optional MasterZone. MasterZonegroup selects the metadata master's group. Omitted master names select the first group and first member respectively. There must be at least two zones overall.

Run checks group membership, unique zone names, master references, timing and cluster prerequisites.
A realm shares metadata across groups. Object data replicates within a group.
Register termination of the returned fixture before checking startup errors, then terminate the storage clusters after the fixture.

## Mirror setup

Use [RBD](examples/rbd-mirror.json) or [CephFS](examples/cephfs-mirror.json) after creating the two storage clusters and their resources.
Each file supplies one complete WithConfig option to the corresponding mirror.Run.
Bind Source and Destination to distinct handles in MirrorBindings.Clusters.
Use the same network mode on both clusters.
Pass the daemon image (rbd-aux or cephfs) and any raw daemon customizers directly to Run.
Mirror documents accept neither Images nor Customizers.
Do not combine the decoded option with another WithConfig.
See the [Go examples](mirror_example_test.go) for cleanup order.

DaemonCount defaults to one when absent or zero.
NoInitialDaemons true requires a zero or omitted count and sets up policy and peers without starting a daemon.
Use AddDaemon later.
Keep later peer changes and fault injection in the test.
Terminate even a partial mirror before terminating either caller-owned cluster.
Termination releases fixture resources and does not promise to undo native policies.

### RBD

Pool names the same initialized pool on each side.
SourceNamespace and DestinationNamespace each default to the unnamed namespace.
Named namespaces must already exist and can differ.
SourceSite and DestinationSite default to source and destination and must differ.
Scope image (default) uses Mode snapshot by default and also accepts journal.
Scope pool enrolls journaled images and only accepts journal, its default.
Timing.JournalPolling true selects one-second polling in journal mode on qualified releases (20.2.4 and 20.2.5).
Omit it for native timing.

### CephFS

SourceFilesystem and DestinationFilesystem name existing filesystems.
DestinationSite defaults to destination.
Directories must list at least one absolute path, with no duplicates or nested paths after cleaning.
Optional OriginalProcessClientFactory names a callback in MirrorBindings.OriginalProcessClientFactories for observing original daemon processes during interrupted removals.
Omission disables the observer.
The fixture invokes the callback at daemon setup and closes each returned Docker client.
Decode only resolves the name.

## Conformance

| Valid document and Go equivalent | Invalid variant and result |
| --- | --- |
| minimal = ceph.Run(ctx, image), 1/1/2 | `{"Version":2}` fails Version |
| quorum = ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs(), 1/0/0 | `{"Version":1,"Managers":{"None":false}}` fails Managers |
| hosts = WithMonitorCount(3), WithInitialOSDs with h1/h2/h3, WithPoolDefaults(3,2), WithPools with app-data, application rados and host domain | Add Count 3 beside Layout → OSDs selector error. Change h2 to h1 → Run finds two eligible hosts for three replicas. |
| volumes = rbd.WithPools(ceph.PoolConfig{Name:"volumes"}) | `{"Version":1,"RBD":[],"OSDs":{"None":true}}` fails Run |

### Reviewing a new Run option

Identify the Run call that consumes the option and how it composes with other settings.
For portable startup values, document the field, omission and explicit zero behavior in the inventory above.
Use a named binding for caller-owned inputs such as TLS material and test missing references without exposing values.
For staged operations, explain the exclusion and where to apply the setting.
Check that new fixture carriers cannot enter the raw Customizers list as values or pointers.

Review all roots in [the v1 contract tests](wire_test.go) before accepting an additive field.
If a shared Go type grows a field that v1 should exclude, give the document its own restricted type and map it explicitly.
Update the affected example and add a valid mapping and an invalid case to the conformance tests.
Keep existing field meanings stable across additions.
