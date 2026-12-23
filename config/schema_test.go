package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	mobycl "github.com/moby/moby/client"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func jsonValue(t *testing.T, b []byte) any {
	t.Helper()
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// The independent contract includes Version at each legacy root. The
// envelope moves that discriminator out of spec without moving any settings.
func compareSchema(s *jsonschema.Schema, typ reflect.Type, path string, root bool) error {
	if s == nil {
		return fmt.Errorf("%s: missing schema", path)
	}
	if s.Ref != nil {
		s = s.Ref
	}
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	want := map[reflect.Kind]string{reflect.Struct: "object", reflect.Slice: "array", reflect.Int: "integer", reflect.Int64: "integer", reflect.String: "string", reflect.Bool: "boolean"}[typ.Kind()]
	if s.Description == "" || s.Types == nil || !reflect.DeepEqual(s.Types.ToStrings(), []string{want}) {
		return fmt.Errorf("%s: require described %s", path, want)
	}
	switch typ.Kind() {
	case reflect.Slice:
		item, _ := s.Items.(*jsonschema.Schema)
		return compareSchema(item, typ.Elem(), path+"[]", false)
	case reflect.Struct:
		count := 0
		for i := range typ.NumField() {
			f := typ.Field(i)
			if root && f.Name == "Version" {
				continue
			}
			count++
			if err := compareSchema(s.Properties[f.Name], f.Type, path+"."+f.Name, false); err != nil {
				return err
			}
		}
		if count != len(s.Properties) || s.AdditionalProperties != false {
			return fmt.Errorf("%s: unexpected or open properties", path)
		}
	}
	return nil
}

func TestSchemaContract(t *testing.T) {
	for kind, wire := range map[string]any{"Cluster": v1Cluster{}, "RGWMultisite": v1Realm{}, "RBDMirror": v1RBDMirror{}, "CephFSMirror": v1CephFSMirror{}} {
		c := jsonschema.NewCompiler()
		s := c.MustCompile("schemas/v1/" + kind + ".json")
		legacy := c.MustCompile("schemas/v1/legacy-" + kind + ".json")
		spec := s.Properties["spec"]
		if err := compareSchema(spec, reflect.TypeOf(wire), kind, true); err != nil {
			t.Fatal(err)
		}
		if len(legacy.Properties) != len(spec.Properties)+2 {
			t.Fatal(kind, "legacy fields")
		}
		for name, field := range spec.Properties {
			if ref := legacy.Properties[name]; ref == nil || ref.Ref != field {
				t.Errorf("%s.%s: legacy reference drift", kind, name)
			}
		}
	}
}

func decodeFixture(kind string, b []byte) error {
	clusters := map[string]*ceph.Container{"america": {}, "europe": {}, "east": {}, "west": {}}
	bindings := MirrorBindings{Clusters: clusters, OriginalProcessClientFactories: map[string]func(context.Context) (*mobycl.Client, error){"observer": func(context.Context) (*mobycl.Client, error) { panic("unexpected invocation") }}}
	var err error
	switch kind {
	case "Cluster":
		_, err = Decode(b)
	case "RGWMultisite":
		_, err = DecodeMultisite(b, MultisiteBindings{Clusters: clusters})
	case "RBDMirror":
		_, err = DecodeRBDMirror(b, bindings)
	case "CephFSMirror":
		_, err = DecodeCephFSMirror(b, bindings)
	default:
		panic("unknown kind")
	}
	return err
}

func TestSchemaExamples(t *testing.T) {
	c := jsonschema.NewCompiler()
	common := c.MustCompile("schemas/fixture.json")
	paths, err := filepath.Glob("examples/*")
	if err != nil || len(paths) == 0 {
		t.Fatal("missing examples", err)
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			name := strings.Split(filepath.Base(path), ".")[0]
			kind := map[string]string{"realm": "RGWMultisite", "rbd-mirror": "RBDMirror", "cephfs-mirror": "CephFSMirror"}[name]
			if kind == "" {
				kind = "Cluster"
			}
			b := readFile(t, path)
			if err := decodeFixture(kind, b); err != nil {
				t.Fatal(err)
			}
			if strings.HasSuffix(path, ".yaml") {
				wire := map[string]any{"Cluster": document{}, "RGWMultisite": realm{}, "RBDMirror": rbdDocument{}, "CephFSMirror": fsDocument{}}[kind]
				converted, err := yamlJSON(b, kind, reflect.TypeOf(wire))
				if err != nil {
					t.Fatal(err)
				}
				b = converted
			}
			v := jsonValue(t, b)
			if strings.Contains(path, ".fixture.") {
				if err := common.Validate(v); err != nil {
					t.Fatal(err)
				}
			} else {
				kind = "legacy-" + kind
			}
			if err := c.MustCompile("schemas/v1/" + kind + ".json").Validate(v); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSchemaRefusals(t *testing.T) {
	c := jsonschema.NewCompiler()
	common := c.MustCompile("schemas/fixture.json")
	for kind, invalid := range map[string][]string{
		"Cluster":      {`"OSDs":{}`, `"OSDs":{"Count":0}`, `"OSDs":{"Count":1,"Layout":[{}]}`, `"OSDs":{"None":false}`, `"OSDs":{"Layout":[]}`, `"Zones":{"Names":[null]}`, `"Network":{"AddressFamily":"auto"}`, `"CephFS":[{"DataPool":{"Unknown":1}}]`, `"PoolDefaults":{"Replicas":2}`, `"ConfigFiles":[{"Text":"","Ref":"a"}]`},
		"RGWMultisite": {`"Pair":{"Source":"east"}`, `"Zones":[]`, `"Zonegroups":[{}]`, `"Pair":{"Source":"east","Destination":"west"},"Zones":[]`, `"Zones":[{"Cluster":"east"},{"Cluster":"west"}],"MasterZonegroup":"us"`},
		"RBDMirror":    {`"Source":"east","Destination":"west","Pool":"p","Scope":"pool","Mode":"snapshot"`},
		"CephFSMirror": {`"Source":"east","Destination":"west","SourceFilesystem":"a","DestinationFilesystem":"b","Directories":[]`},
	} {
		for _, fields := range invalid {
			for _, legacy := range []bool{true, false} {
				b := []byte(`{"apiVersion":"v1","kind":"` + kind + `","spec":{` + fields + `}}`)
				schema := common
				if legacy {
					b = []byte(`{"Version":1,` + fields + `}`)
					schema = c.MustCompile("schemas/v1/legacy-" + kind + ".json")
				}
				if schema.Validate(jsonValue(t, b)) == nil || !errors.Is(decodeFixture(kind, b), ceph.ErrInvalidRequest) {
					t.Errorf("expected both refusals for %s", b)
				}
			}
		}
	}
}

// Model two unpublished snapshots under distinct pinned URLs. A missing
// resource fails compilation because only the local tree is registered.
func snapshot(t *testing.T, tag string, earlier bool) *jsonschema.Schema {
	t.Helper()
	base := "https://raw.githubusercontent.com/JSYoo5B/ceph-testcontainers-go/" + tag + "/config/schemas/"
	c := jsonschema.NewCompiler()
	paths, err := filepath.Glob("schemas/v1/*.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range append(paths, "schemas/fixture.json") {
		v := jsonValue(t, readFile(t, path))
		verifyRelative(t, v)
		if earlier && path == "schemas/v1/Cluster.json" {
			props := v.(map[string]any)["properties"].(map[string]any)["spec"].(map[string]any)["properties"].(map[string]any)
			delete(props, "ClockHelperImage")
		}
		if err := c.AddResource(base+strings.TrimPrefix(path, "schemas/"), v); err != nil {
			t.Fatal(err)
		}
	}
	if !earlier {
		for _, path := range paths {
			c.MustCompile(base + strings.TrimPrefix(path, "schemas/"))
		}
	}
	return c.MustCompile(base + "fixture.json")
}

func verifyRelative(t *testing.T, v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if k == "$id" || k == "$ref" && strings.ContainsAny(val.(string), ":\\") {
				t.Fatalf("nonlocal schema reference %v", val)
			}
			if k == "$ref" && (strings.HasPrefix(val.(string), "/") || strings.Contains(val.(string), "..")) {
				t.Fatalf("escaping reference %v", val)
			}
			verifyRelative(t, val)
		}
	case []any:
		for _, val := range x {
			verifyRelative(t, val)
		}
	}
}

func TestPinnedSchemaEvolution(t *testing.T) {
	for _, early := range []bool{true, false} {
		tag := "v1.91.0"
		if early {
			tag = "v1.90.0"
		}
		s := snapshot(t, tag, early)
		old := example(t, "minimal.fixture")
		if s.Validate(jsonValue(t, old)) != nil {
			t.Fatal("lost earlier document")
		}
		added := []byte(`{"apiVersion":"v1","kind":"Cluster","spec":{"ClockHelperImage":"helper:v1"}}`)
		if (s.Validate(jsonValue(t, added)) == nil) == early {
			t.Fatal("snapshot constraint drift")
		}
		var cluster *jsonschema.Schema
		for _, branch := range s.OneOf {
			if branch.Ref.Title == "Cluster" {
				cluster = branch.Ref.Properties["spec"]
			}
		}
		if cluster == nil {
			t.Fatal("missing Cluster branch")
		}
		if (cluster.Properties["ClockHelperImage"] == nil) != early || (compareSchema(cluster, reflect.TypeFor[v1Cluster](), "Cluster", true) != nil) != early {
			t.Fatal("undetected option drift")
		}
	}
}

// Lower the bound in a private copy. The wire shape still matches but
// the rejection corpus must detect that the schema admits a zero count.
func TestStaleCountConstraint(t *testing.T) {
	b := readFile(t, "schemas/v1/Cluster.json")
	v := jsonValue(t, b).(map[string]any)
	count := v
	for _, name := range []string{"spec", "OSDs", "Count"} {
		count = count["properties"].(map[string]any)[name].(map[string]any)
	}
	delete(count, "minimum")
	c := jsonschema.NewCompiler()
	if err := c.AddResource("stale.json", v); err != nil {
		t.Fatal(err)
	}
	bad := []byte(`{"apiVersion":"v1","kind":"Cluster","spec":{"OSDs":{"Count":0}}}`)
	if c.MustCompile("stale.json").Validate(jsonValue(t, bad)) != nil || !errors.Is(decodeFixture("Cluster", bad), ceph.ErrInvalidRequest) {
		t.Fatal("expected a schema/decoder disagreement")
	}
}

func TestSchemaEnvelope(t *testing.T) {
	common := jsonschema.NewCompiler().MustCompile("schemas/fixture.json")
	for _, input := range []string{
		`{"kind":"Cluster","spec":{}}`, `{"apiVersion":"v1","spec":{}}`,
		`{"apiVersion":"v1","kind":"Cluster"}`,
		`{"apiVersion":"v2","kind":"Cluster","spec":{}}`,
		`{"apiVersion":"v1","kind":"Other","spec":{}}`,
		`{"apiVersion":"v1","kind":"Cluster","spec":{},"Version":1}`,
		`{"apiVersion":"v1","kind":"Cluster","spec":{"Version":1}}`,
		`{"apiVersion":"v1","kind":"Cluster","spec":{},"$schema":42}`,
	} {
		if common.Validate(jsonValue(t, []byte(input))) == nil || !errors.Is(decodeFixture("Cluster", []byte(input)), ceph.ErrInvalidRequest) {
			t.Errorf("accepted invalid envelope %s", input)
		}
	}
}
