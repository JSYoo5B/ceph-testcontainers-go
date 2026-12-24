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
- For either mirror bind east and west. The CephFS example also needs the observer process client factory. See [the binding requirements](../../config/README.md#mirror-setup).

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
