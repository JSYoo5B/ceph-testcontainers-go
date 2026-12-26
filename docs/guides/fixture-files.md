# Editing fixture files

Start with a file named `storage.fixture.yaml` beside a local `schemas` directory.
This example selects three OSDs in one storage cluster.

```yaml
# yaml-language-server: $schema=./schemas/fixture.json
cephtestcontainers: v1
Cluster:
  OSDCount: 3
```

For JSON, map `storage.fixture.json` as described below.

```json
{
  "cephtestcontainers": "v1",
  "Cluster": {"OSDCount": 3}
}
```

Feed either file to config.Decode as in [Fixture configuration files](cluster.md#fixture-configuration-files).
The YAML language server reads the optional modeline as an editor hint. Go treats it as a comment.
Use exactly one kind key. The distinct version and kind keys avoid the Kubernetes manifest detection observed with `apiVersion` and `kind` in GoLand.
Only legacy documents with integer Version accept an inline JSON schema hint. For a legacy cluster use the following file.

```json
{
  "$schema": "./schemas/v1/legacy-Cluster.json",
  "Version": 1,
  "OSDs": {"Count": 3}
}
```

Decode never fetches the schema.
Keep credentials, TLS material, live clusters and callbacks in Go.
The document [refers to them by name](#supply-go-values-by-name).

## Supply Go values by name

A Cluster document can name a configuration file, a TLS configuration or a container customizer that the test supplies in `config.Bindings`.

| Document field | Binding | Effect |
| --- | --- | --- |
| `ConfigFile: [{Ref: site}]` | `ConfigFiles["site"]`, a path | Run reads the file as with `ceph.WithConfigFile`. Use `Text` instead of `Ref` to keep the settings in the document. |
| `RGW.Gateways[].TLS: listener` | `TLS["listener"]`, an `rgw.TLSConfig` | The gateway serves HTTPS with that certificate and key. |
| `Customizers: [labels]` | `Customizers["labels"]`, a testcontainers customizer | Run applies it to the first MON only. |

```yaml
cephtestcontainers: v1
Cluster:
  ConfigFile:
    - Ref: site
  RGW:
    Gateways:
      - Name: objects
        TLS: listener
  Customizers: [labels]
```

```go
opt, err := config.Decode(data, config.Bindings{
    ConfigFiles: map[string]string{"site": configPath},
    TLS:         map[string]rgw.TLSConfig{"listener": tlsConfig},
    Customizers: map[string]testcontainers.ContainerCustomizer{
        "labels": testcontainers.WithLabels(map[string]string{"suite": "objects"}),
    },
})
```

Pass opt to `ceph.Run` or a service wrapper as usual.
A name without a binding fails Decode with `ceph.ErrInvalidRequest`, before any file is read.
Keep the bound files in place until Run returns, because Run reads them.
`Customizers` accepts raw container customizers only.
Pass fixture options such as `ceph.WithClusterConfig` and other decoded documents directly to their Run call.

## Decode a mirror document

An RBDMirror or CephFSMirror document describes a mirror between two live clusters.
Start both clusters first and create the pool or the filesystems that the document names.
Then bind the cluster names in `config.MirrorBindings` and pass the decoded option to the `Run` of `rbd/mirror` or `cephfs/mirror`.

| Kind | Decoder | Daemon image for Run |
| --- | --- | --- |
| RBDMirror | `config.DecodeRBDMirror` | rbd-aux role or aggregate |
| CephFSMirror | `config.DecodeCephFSMirror` | cephfs role or aggregate |

For [rbd-mirror.fixture.yaml](../../config/examples/rbd-mirror.fixture.yaml), bind east and west to different clusters with the same network mode.

```go
opt, err := config.DecodeRBDMirror(data, config.MirrorBindings{
    Clusters: map[string]*ceph.Container{"east": east, "west": west},
})
if err != nil {
    t.Fatal(err)
}
link, err := rbdmirror.Run(ctx, mirrorImage, opt)
if link != nil {
    t.Cleanup(func() {
        cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
        defer cancel()
        if err := link.Terminate(cleanup); err != nil {
            t.Error(err)
        }
    })
}
if err != nil {
    t.Fatal(err)
}
```

Register the cleanup of both clusters before this code.
Test cleanups run in reverse order, so the mirror terminates while its clusters are still live.
Terminate a partial mirror returned with an error in the same way.

The decoded option is the complete `WithConfig` of the mirror, so do not add another one.
Mirror documents accept neither `ImageOptions` nor `Customizers`.
Pass the image and any daemon customizers to Run.

[cephfs-mirror.fixture.yaml](../../config/examples/cephfs-mirror.fixture.yaml) also sets `OriginalProcessClientFactory: observer`.
This optional field names a function that returns a Docker client.
The mirror uses the client to observe the original daemon process when a removal is interrupted, and closes it.
Omit the field to run without the observer, or bind the function.

```go
opt, err := config.DecodeCephFSMirror(data, config.MirrorBindings{
    Clusters: map[string]*ceph.Container{"east": east, "west": west},
    OriginalProcessClientFactories: map[string]func(context.Context) (*mobycl.Client, error){
        "observer": func(ctx context.Context) (*mobycl.Client, error) {
            docker, err := testcontainers.NewDockerClientWithOpts(ctx)
            if err != nil {
                return nil, err
            }
            return docker.Client, nil
        },
    },
})
```

Here `mobycl` is `github.com/moby/moby/client`.
See [RBD mirroring](rbd-mirror.md) and [CephFS mirroring](cephfs-mirror.md) for what to do with the running mirror.

## Select a snapshot

Run the following in the consuming module.

```sh
go list -m -f '{{.Version}} {{.Dir}}' github.com/JSYoo5B/ceph-testcontainers-go
```

Copy the entire `config/schemas` directory from that module to your project.
The common schema keeps nested references inside the file. Each direct or legacy schema also works on its own.
A local copy works with catalog downloads disabled. For a local module replacement, copy from the replacement source.

For remote use, substitute a published module tag containing the schemas for TAG in
`https://raw.githubusercontent.com/JSYoo5B/ceph-testcontainers-go/TAG/config/schemas/fixture.json`.
Use the resulting URL in the YAML modeline or editor mapping.
This is a URL template for releases that ship these files. For unreleased work use the local checkout.
Avoid moving branch URLs.

The document API normally follows the Go module major (the product number).
Use `v1` throughout v1.x.y and normally `v2` with v2.x.y.
`cephtestcontainers` identifies the fixture file format independently of the full module tag and Ceph release.
Draft-07 specifies the schema language independently.
Compatible additions such as optional fields, enum choices and kinds update the same v1 directory.
Existing documents retain their meaning and defaults. Older readers may refuse newer settings.
For example, imagine v1.90.0 without ClockConfig.HelperImage and v1.91.0 with that optional field.
Both support an empty Cluster object, but only the latter schema offers ClockConfig.HelperImage.
These are illustrative snapshots, not published versions.
Field removal, renaming, changed types or semantics, behavior-changing defaults and new mandatory inputs that invalidate earlier documents require a new API version.
Schedule these changes with the next Go major and document the reason and compatibility impact of any exception.
The rules apply equally to YAML and JSON.

## Map files without hints

Use one association per file. To use mappings, omit the in-file hints.
For GoLand, open Settings → Languages & Frameworks → Schemas and DTDs → JSON Schema Mappings.
Add a project mapping to `schemas/fixture.json`, select JSON Schema version 7 and add the two file patterns `*.fixture.json` and `*.fixture.yaml`.
Enable YAML support for YAML files.

For VS Code, install Red Hat YAML (`redhat.vscode-yaml`). JSON support is built in.
With the schemas at the workspace root, use these workspace settings.

```json
{
  "json.schemaDownload.enable": false,
  "yaml.schemaStore.enable": false,
  "json.schemas": [
    {"fileMatch": ["*.fixture.json"], "url": "./schemas/fixture.json"}
  ],
  "yaml.schemas": {
    "./schemas/fixture.json": "*.fixture.yaml"
  }
}
```

If the editor combines alternatives or offers unrelated fields, map a specific file directly.
For example, associate `*.realm.ceph.yaml` with `schemas/v1/RGWMultisite.json`.
Use the same paths for JSON and YAML. For legacy files with integer Version 1, select by the intended Go decoder because their root properties can overlap.

| Decoder | Direct file under schemas/v1 | Legacy file under schemas/v1 |
| --- | --- | --- |
| Decode | Cluster.json | legacy-Cluster.json |
| DecodeMultisite | RGWMultisite.json | legacy-RGWMultisite.json |
| DecodeRBDMirror | RBDMirror.json | legacy-RBDMirror.json |
| DecodeCephFSMirror | CephFSMirror.json | legacy-CephFSMirror.json |

## Check the association

Invoke basic completion inside `{}` in JSON or on the first line in YAML.
Expect `cephtestcontainers` with value `v1` and the four kind keys. A direct mapping offers only its own kind.
Remove the version or the kind to check required-field diagnostics.

- Under Cluster, hover over OSDCount. Choose at most one of OSDCount, NoInitialOSDs and InitialOSDs. Try combining two to see a diagnostic. NetworkConfig.AddressFamily offers ipv4, ipv6, mapped and dual.
- Under RGWMultisite, use Config with Source and Destination or TopologyConfig with either Zones or Zonegroups. Combining layouts is invalid. The [realm example](../../config/examples/realm.fixture.yaml) needs distinct live clusters named america and europe.
- For either mirror bind east and west. The CephFS example also needs the observer process client factory. See [Decode a mirror document](#decode-a-mirror-document).

### Editor checks

The checks used local common and direct mappings for JSON and YAML. They exercised the editors' completion, documentation and inspection providers, including nested fields, enum values, missing keys, invalid combinations and the saved [examples](../../config/examples).
Both editors displayed the OSDCount description. Completion can still suggest a setting that validation will reject.

| Editor | Observed behavior |
| --- | --- |
| GoLand 2026.3.1 with bundled JSON and YAML support | With Kubernetes 263.8311.214 enabled and disabled, the same fixture keys appeared. After OSDCount, completion omitted InitialOSDs and NoInitialOSDs. External references between schema files had previously left nested completion empty. |
| VS Code 1.151.1 with built-in JSON and Red Hat YAML 2.0.0 | Both formats offered InitialOSDs and NoInitialOSDs after OSDCount and diagnosed the conflict once entered. YAML also offered object snippets. |

If Kubernetes suggestions appear, check for other associations matching the file and use the direct mapping above. Avoid mapping all YAML files in a project.

### Runtime checks

The schema can describe a port range or a layout choice.
Decode also checks original key spelling and duplicates, exact integer syntax and machine range, duration parsing and binding availability.
Run composes settings with Go options, checks conflicting owners and validates prerequisites such as images, placement capacity and live cluster state.
A document can omit settings supplied by Go. Passing schema validation alone cannot establish that a fixture will start.
