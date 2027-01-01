# Fixture configuration v1

Start with [a YAML fixture](examples/volumes.fixture.yaml).
Pass its bytes to Decode and supply the returned option to ceph.Run as in the [Go example](example_test.go).
The [equivalent JSON](examples/volumes.fixture.json) works with the same call.
For editor completion and validation, follow [Editing fixture files](../docs/guides/fixture-files.md).

```yaml
cephtestcontainers: v1
Cluster:
  RBD:
    Pools:
      - Name: volumes
```

Use [hosts YAML](examples/hosts.fixture.yaml) or [JSON](examples/hosts.fixture.json) for host failure domains.
Use [quorum YAML](examples/quorum.fixture.yaml) or [JSON](examples/quorum.fixture.json) for MON-only tests.
Use [regional YAML](examples/regions.fixture.yaml) or [JSON](examples/regions.fixture.json) for placement across three zones within one cluster.
Use [stretch YAML](examples/stretch.fixture.yaml) or [JSON](examples/stretch.fixture.json) for two data sites and a witness zone running in Ceph stretch mode.
For independent clusters bound as america and europe, use the [realm YAML](examples/realm.fixture.yaml) or [JSON](examples/realm.fixture.json).
The mirror examples use east and west.
The [CephFS example](examples/cephfs-mirror.fixture.yaml) also needs a factory named observer.
See [Mirror setup](#mirror-setup) for ownership and prerequisites.

### Legacy examples

Use [minimal](examples/minimal.json) for ordinary defaults, [quorum](examples/quorum.json) for MON-only tests, [hosts](examples/hosts.json) for host failure domains or [volumes](examples/volumes.json) for an initialized RBD pool.
Use [regions](examples/regions.json) for three availability zones of one storage cluster.
Use [realm](examples/realm.json) with DecodeMultisite to link two independent storage clusters.
Copy the file from the same Git tag as your module into your test package.
Choose a filename specific to the fixture kind for legacy schema mappings. Read it with os.ReadFile or embed its bytes.
Pass the result of Decode as one option to ceph.Run or a service wrapper.
A logical host is a CRUSH bucket on the fixture engine, with no implication about physical co-location.

## Wire contract

Use the [cluster guide](../docs/guides/cluster.md#fixture-configuration-files) and [Go example](example_test.go) to load a file.
Use one UTF-8 mapping. The required fields are case-sensitive.
Set `cephtestcontainers` to the fixture format version `v1` and add exactly one of the following keys.
Its value holds the settings. Only `Cluster` accepts an empty object.
Use a filename mapping for editor support or a YAML modeline.

| kind | Decoder | Caller inputs |
| --- | --- | --- |
| Cluster | Decode | Optional Bindings |
| RGWMultisite | DecodeMultisite | MultisiteBindings with a Clusters map of distinct live clusters |
| RBDMirror | DecodeRBDMirror | MirrorBindings |
| CephFSMirror | DecodeCephFSMirror | MirrorBindings |

Legacy documents use the integer `Version: 1` alongside the settings at the root.
The chosen Go decoder identifies their kind. Only legacy files allow a root `$schema` string.
Decode ignores this hint and never accesses the network.
For example, `{"Version":1,"OSDs":{"Count":3}}` and `{"cephtestcontainers":"v1","Cluster":{"OSDCount":3}}` request identical placement.
An ordered InitialOSDs list can express h1, h2, h1 without grouping by host and losing order.

### Syntax

Use UTF-8 without a leading byte order mark (BOM).
After JSON whitespace, an opening `{` or `[` selects strict JSON, even if parsing fails.
For YAML use a block mapping at the root. Nested flow collections, comments and quoted or block strings are supported.
Use lowercase true and false, ordinary decimal integers without signs, separators or leading zeros, and strings.
Quote ambiguous strings such as numbers, dates, null and booleans. Use quotes for portability with readers that treat yes and no as booleans.
The YAML 1.2 subset excludes floats, timestamps, explicit type tags, anchors, aliases, merge keys, non-string keys and additional documents.
Placeholders such as `'${REGION}'` stay literal. No templates or environment expansion run.
Use Go duration strings such as `"6m"` or `"10.5s"`.
YAML block strings normalize CRLF to LF. In the regional example, `|` keeps one final newline, `|-` removes it and `|+` keeps trailing empty lines.
For exact CRLF content use double-quoted escapes in either format.

Reject unknown versions, unknown or case-changed fields, repeated decoded keys, null anywhere, extra roots and trailing non-whitespace.
All decoders return errors matching `ceph.ErrInvalidRequest` for refused documents and bindings.
The decoder selects the version before validating settings regardless of key order.
Decoder errors omit input values. Settings paths start at the kind key (such as `$.Cluster`) for envelopes and `$` for legacy documents. JSON byte offsets refer to the original document, including the envelope.
Unknown YAML root fields report the key's line. YAML syntax errors report the one-based line of the problem or the start of the enclosing construct when that is the only mark available.
Errors without a source mark, such as undefined aliases, omit the line number. Typed checks use field paths without offsets into converted JSON.
Use plain nonnegative decimal integers within Go int range (signed int64 for bytes), JSON booleans and literal strings.
Objects are unordered and arrays retain order.
Omit any optional field to leave its grouped setting available to other options.
Within a plain Go value such as a pool, auth or filesystem, omission uses that member's Go zero value, as does an explicit zero, false or empty string.
An empty such object requests its defaults subject to required names.
Empty grouping objects set nothing except the required choices below.
A changed interpretation requires a new version.
Decode checks shape and choices. Run validates settings after composition and before allocation, including names, ranges, references, images and service prerequisites.

## Startup inventory

Under Cluster, omit the With prefix from Go options. Group related setters by their Go type and service options by package.
Each row selects the corresponding Go setter or struct fields in [configuration composition](../docs/contributing/configuration-composition.md).

| Document field | Go owner and observable effect |
| --- | --- |
| MonitorCount | ClusterConfig.WithMonitorCount, positive quorum size (1, even allowed) |
| ManagerCount, NoInitialManagers | WithManagerCount or WithNoInitialManagers. Choose a positive count or true. Omission gives one active manager. Additional managers are standbys. |
| OSDCount, NoInitialOSDs, InitialOSDs | WithOSDCount, WithNoInitialOSDs or WithInitialOSDs. Choose a positive count, true or a nonempty list. Omission gives two OSDs up and in. |
| DefaultCRUSHRoot, InitialOSDs[] | WithDefaultCRUSHRoot (default `default`), OSDConfig strings Root (inherits), Zone, Rack, Host (osd-ID), DeviceClass. Names use letters, digits, underscore, dot or dash, start alphanumeric or underscore and respect the OSD namespace and unique bucket parent. Zone also selects the network. |
| PoolDefaults | WithPoolDefaults requires both Replicas and MinSize, 1 ≤ MinSize ≤ Replicas ≤ 10. Defaults min(2, positive OSD count) and 1. |
| Pools | WithPools, an array of PoolConfig. Empty owns the list with no generic pools. Unique Name required. Name, Application, CRUSHRoot and DeviceClass use up to 128 CRUSH name characters. PGNum takes a positive uint32 that fits int, or 0 for 8, with autoscaling off. Replicas and MinSize 0 inherit. FailureDomain is osd (default), host, rack or zone. CRUSHRoot and DeviceClass filter eligible distinct domains before placement. NoHashPSPool true disables hashpspool. |
| Pool ErasureCode | Optional object with K ≥ 2, M ≥ 1, sum ≤ 128. Require that many domains and zero Replicas. MinSize ranges from K to K+M and defaults to K+1. AllowOverwrites enables partial writes for data pools. |
| OSDStorage | WithOSDStorage applies across OSDs. ObjectStore bluestore (default) or memstore. BlockSize sets each sparse BlueStore block size or MemStore capacity (≥ 64 MiB, default 1 GiB). InMemory bounds a shared tmpfs and FilesystemLimit bounds each OSD filesystem separately, both in positive bytes. Volume true requests persistent container storage. Choose at most one of InMemory, FilesystemLimit and Volume. All three conflict with MemStore. StartupBenchmark native or skip sets the flag, omission leaves it untouched. |
| MonitorStorage | WithMonitorStorage selects Volume true (IPv4) or positive FilesystemLimit bytes, otherwise ordinary container storage. |
| NetworkConfig | WithNetworkConfig selects AddressFamily ipv4 (default), ipv6, mapped or dual, SeparateClusterNetwork true for a second bridge, MessengerMode default, v2Only or v2Secure. MessengerPolicy contains Monitors, Managers and OSDs ordered nonempty arrays of crc or secure. Omitted lists inherit. Secure-only fixes all modes. |
| ZoneConfig | WithZoneConfig. Zones lists at least two unique zone strings (1–63 name characters), QuorumZone references one. MonitorZones and ManagerZones are arrays of Name and Zone pairs for named daemons, including future additions. MDSZones and GatewayZones use the same pairs for initial instances only. Use the MDS ID (filesystem name followed by a dash and zero-based index, except a for the first tc-cephfs daemon) or gateway Name (default when omitted). Duplicate names within a list, unknown zones and missing initial instances fail before allocation. RGW.Gateways[].Zone still selects the realm zone. Empty lists select no overrides. Unlisted names use QuorumZone. Every initial OSD needs a declared Zone. Use IPv4 bridge and supply HelperImage in this object or through ZoneConfig.WithHelperImage. |
| ZoneConfig.StretchMode | ZoneConfig.WithStretchMode. String naming the initial MON that serves as tiebreaker, such as `c`, not its zone. Omission keeps ordinary regional placement, whatever the zones look like. Run refuses an empty name, a zone name or any other name that is not an initial MON. Needs three Zones, with the tiebreaker the only MON and no OSD in its zone, and in each other zone a MON and OSDs on at least two hosts. Omit PoolDefaults and pool policies or use four replicas, MinSize 2 and FailureDomain host. Legacy documents cannot select it. |
| ClockConfig.Monitors | ClockConfig.WithMonitors, nonempty unique initial MON names starting at a, with ClockConfig.HelperImage or ClockConfig.WithHelperImage. Arms instrumentation only. |
| AuthConfig | WithAuthConfig owns one AuthConfig. KeyType aes or aes256k subject to image support, omission retains image defaults. ServiceCipher and PreferredCipher default to KeyType. Omitted or empty AllowedCiphers selects their distinct union. Otherwise list each required type once. Cipher settings need KeyType. MonTicketTTL and ServiceTicketTTL are nonnegative Go duration strings such as "10.5s", zero leaves defaults. |
| RBD.Pools | rbd.WithPools array of replicated pools, initialized in order. Empty suppresses the rbd.Run default pool rbd. |
| CephFS.Filesystems | cephfs.WithFilesystems nonempty array. Name uses up to 110 pool name characters starting with a letter or underscore and defaults to tc-cephfs. MetadataPool and DataPool must be replicated pools named with -metadata and -data suffixes by default. AdditionalDataPools accepts replicated or erasure-coded pools (empty adds none). ActiveMDS 1–256 defaults to 1, StandbyMDS 0–2147483647 defaults to 0. StandbyReplay enables replay. NoInitialMDS true requires zero counts and no replay. |
| RGW.Gateways | rgw.WithGateways nonempty array. Name starts with a letter or digit followed by pool name characters and defaults to default and Region to us-east-1. Region rejects leading or trailing whitespace, an initial dash and control characters. SkipUserCreation true omits the generated test user. |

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
| ImageOptions.ImageSet | ImageOptions.WithImageSet with string fields All, Essential, MGR, Client, CephFS, RBDAux and RGW. All supplies every role and allows only MGR alongside it. Otherwise supply Essential. MGR inherits Essential and other roles need explicit images when used. |
| ImageOptions.CephFSImage, ImageOptions.RGWImage | WithCephFSImage and WithRGWImage override their respective role in the set. Empty overrides fail. |
| HostNetwork | true selects WithHostNetwork. Omission defaults to bridge. Host mode requires IPv4 and excludes separate networks, regional zones and published manager ports. |
| NetworkConfig.HostAddress | WithHostAddress requires host mode. Omission selects loopback in host mode. |
| ManagerPorts | WithManagerPorts takes a nonempty array of distinct TCP port numbers from 1 to 65535 in bridge mode. Omission publishes none. |
| StartupTimeout | WithStartupTimeout takes a positive Go duration string such as "6m". Default 3 minutes. |
| ConfigFile | Ordered array of objects with exactly one string Text (native ceph.conf) or Ref (name in Bindings.ConfigFiles). Run reads each bound path just like WithConfigFile. The same reserved keys, syntax and 64 KiB limits apply. Later entries replace earlier values across files, including adjacent WithConfigFile options. |
| RGW.Gateways[].Realm, Zonegroup, Zone | Scope strings for an existing realm. Setting a gateway scope does not provision that realm. |
| RGW.Gateways[].TLS | Name of an rgw.TLSConfig in Bindings.TLS. Omit for plain HTTP. The gateway option copies certificate and key bytes. |
| Customizers | Ordered array of names in Bindings.Customizers. Only supply raw container customizers. Pass decoded documents and typed settings directly to their Run calls. Decode rejects nested documents and fixture options, including pointers to typed options. They run on the first MON at the document's position among the other options. Preserve its bootstrap settings. |

With ImageOptions.ImageSet, pass an empty positional image or the resolved essential image.
Without it, supply a positional image.
Use a tag appropriate for the selected release and workload.
For example, this file supplies every role from one image and requests a named TLS listener.

```json
{
  "cephtestcontainers": "v1",
  "Cluster": {
    "ImageOptions": {"ImageSet": {"All":"quay.io/ceph/ceph:v20.2.6"}},
    "HostNetwork": true,
    "NetworkConfig": {"HostAddress":"127.0.0.1"},
    "ConfigFile": [{"Ref":"site"}],
    "RGW": {"Gateways":[{"Name":"objects","TLS":"listener"}]},
    "Customizers": ["labels"]
  }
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
Empty ConfigFile and Customizers arrays do nothing.
The caller owns file contents and callback state across runs.
Use WithIdleEntrypoint on client containers.
Client grants, live handles, manager changes before gateway startup, faults and mirror peers require staged operations.
Run derives FSIDs, runtime IDs, addresses, ports and credentials.

## RGW multisite

Use DecodeMultisite for a separate RGWMultisite document.
Pass MultisiteBindings with Clusters mapping names to live handles. The decoder returns one option for multisite.Run.
Each reference must resolve to a different fresh storage cluster with the same network mode.
Leave standalone RGW off these clusters.
Pass the gateway image to multisite.Run.
Inside Config or TopologyConfig, optional Realm names the realm (generated by default) and SetupImage overrides the RGW administration image for all zones.
Timing.IncrementalSync is a boolean for gateways on the patches that the [daemon timing guide](../docs/guides/daemon-timing.md#rechecking-a-profile) lists.
Timing.SyncLeasePeriod is a duration string, zero for the fixture default or 30–238609294 whole seconds.

Choose exactly one layout.

- Config is multisite.WithConfig. Source and Destination reference clusters. Source is metadata master. SourceZone and DestinationZone default to generated names. Zonegroup defaults to us-east-1.
- TopologyConfig.Zones is multisite.WithTopologyConfig with at least two entries, each with Name and Cluster. An optional entry Zonegroup must match the common Zonegroup (default us-east-1). MetadataMaster selects a zone by name, defaulting to the first.
- TopologyConfig.Zonegroups is multisite.WithTopologyConfig with named groups, each with a nonempty Zones array and optional MasterZone. MasterZonegroup selects the metadata master's group. Omitted master names select the first group and first member respectively. There must be at least two zones overall.

Run checks group membership, unique zone names, master references, timing and cluster prerequisites.
A realm shares metadata across groups. Object data replicates within a group.
Register termination of the returned fixture before checking startup errors, then terminate the storage clusters after the fixture.

## Mirror setup

Use [RBD](examples/rbd-mirror.fixture.json) or [CephFS](examples/cephfs-mirror.fixture.json) after creating the two storage clusters and their resources.
Each file supplies one complete WithConfig option to the corresponding mirror.Run.
Bind Source and Destination to distinct handles in MirrorBindings.Clusters.
Use the same network mode on both clusters.
Pass the daemon image (rbd-aux or cephfs) and any raw daemon customizers directly to Run.
Mirror documents accept neither ImageOptions nor Customizers.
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
Timing.JournalPolling true selects one-second polling in journal mode on the patches that the [daemon timing guide](../docs/guides/daemon-timing.md#rechecking-a-profile) lists.
Omit it for native timing.

### CephFS

SourceFilesystem and DestinationFilesystem name existing filesystems.
DestinationSite defaults to destination.
Directories must list at least one absolute path, with no duplicates or nested paths after cleaning.
Optional OriginalProcessClientFactory names a callback in MirrorBindings.OriginalProcessClientFactories for observing original daemon processes during interrupted removals.
Omission disables the observer.
The fixture invokes the callback at daemon setup and closes each returned Docker client.
Decode only resolves the name.

## Legacy conformance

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

Update the matching [Draft-07 schemas](schemas) for the common and direct mappings together. Keep the standalone legacy schemas aligned with the legacy wire types.
For a new kind add its direct schema, common branch, wire root, decoder and valid and invalid fixtures in [schema tests](schema_test.go).
The standard CI unit suite runs these tests, including the mirror documents.
It compares properties recursively with the independent wire expectations, compiles the schemas locally and under simulated tag URLs, and compares the examples and rejection corpus with the decoders.
An omitted field and a stale count bound exercise both failure modes.
