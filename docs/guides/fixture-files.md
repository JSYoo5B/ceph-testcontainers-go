# Editing fixture files

Start with a file named `storage.fixture.yaml` beside a local `schemas` directory.
This example selects three OSDs in one storage cluster.

```yaml
# yaml-language-server: $schema=./schemas/fixture.json
apiVersion: v1
kind: Cluster
spec:
  OSDs:
    Count: 3
```

For a program that writes JSON, use `storage.fixture.json`.

```json
{
  "$schema": "./schemas/fixture.json",
  "apiVersion": "v1",
  "kind": "Cluster",
  "spec": {"OSDs": {"Count": 3}}
}
```

Feed either file to config.Decode as in [Fixture configuration files](cluster.md#fixture-configuration-files).
The modeline is a comment. The Go decoder ignores the optional root $schema string and never fetches it.
Keep credentials, TLS material, live clusters and callbacks in Go.

## Select a snapshot

Run the following in the consuming module.

```sh
go list -m -f '{{.Version}} {{.Dir}}' github.com/JSYoo5B/ceph-testcontainers-go
```

Copy the entire `config/schemas` directory from that module to your project.
Keep the directory structure intact. The common entry refers to `v1/Cluster.json` and the other kinds by relative path.
Legacy entries reference individual properties in their sibling files.
A local copy works with catalog downloads disabled. For a local module replacement, copy from the replacement source.

For remote use, substitute a published module tag containing the schemas for TAG in
`https://raw.githubusercontent.com/JSYoo5B/ceph-testcontainers-go/TAG/config/schemas/fixture.json`.
Use the resulting URL in the JSON hint, YAML modeline or editor mapping.
This is a URL template for releases that ship these files. For unreleased work use the local checkout.
Relative references stay under the chosen tag. Avoid moving branch URLs.

The document API normally follows the Go module major (the product number).
Use `v1` throughout v1.x.y and normally `v2` with v2.x.y.
Neither the full module tag nor the Ceph release belongs in apiVersion.
Draft-07 specifies the schema language independently.
Compatible additions such as optional fields, enum choices and kinds update the same v1 directory.
Existing documents retain their meaning and defaults. Older readers may refuse newer settings.
For example, imagine v1.90.0 without ClockHelperImage and v1.91.0 with that optional field.
Both support an empty Cluster spec, but only the latter schema offers ClockHelperImage.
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

Start with an empty object in JSON or an empty apiVersion value in YAML.
Request completion for apiVersion and kind, then add spec.
Check the missing-field diagnostic by removing spec.
For Cluster, hover over OSDs and try Count, None or Layout. Combining Count and Layout should produce a diagnostic.
Check Network.AddressFamily for ipv4, ipv6, mapped and dual.
For RGWMultisite, choose exactly one of Pair, Zones and Zonegroups.
For example, use the [multi-zonegroup example](cluster.md#multiple-zones) with america and europe bound to distinct live clusters.
Mixing Pair and Zones should fail validation.

The schema can describe a port range or a layout choice.
Decode also checks original key spelling and duplicates, exact integer syntax and machine range, duration parsing and binding availability.
Run composes settings with Go options, checks conflicting owners and validates prerequisites such as images, placement capacity and live cluster state.
A document can omit settings supplied by Go. Passing schema validation alone cannot establish that a fixture will start.
