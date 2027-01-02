package gwbase

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestRGWPlacementRuntimeScopeRejectsAmbiguity(t *testing.T) {
	valid := `{"services":{"osd":{"daemons":{"summary":""}},"rgw":{"daemons":{"summary":"","1":{"metadata":{"hostname":"fixture","pid":"1","frontend_config#0":"beast port=7480","realm_id":"realm","realm_name":"r","zone_id":"z","zone_name":"zone","zonegroup_id":"g","zonegroup_name":"group"}}}}}}`
	scope, err := decodeRuntimeScope([]byte(valid), "fixture", "beast port=7480")
	if err != nil || scope.RealmID != "realm" {
		t.Fatal("native scope was not derived")
	}
	for _, data := range []string{strings.Replace(valid, `"zone_id":"z"`, `"zone_id":""`, 1), strings.Replace(valid, `"pid":"1"`, `"pid":"2"`, 1), `{"services":null}`, "not-json"} {
		if _, err := decodeRuntimeScope([]byte(data), "fixture", "beast port=7480"); err == nil {
			t.Fatal("missing runtime identity accepted")
		}
	}
	var duplicate map[string]any
	if err := json.Unmarshal([]byte(valid), &duplicate); err != nil {
		t.Fatal(err)
	}
	daemons := duplicate["services"].(map[string]any)["rgw"].(map[string]any)["daemons"].(map[string]any)
	daemons["2"] = map[string]any{"metadata": map[string]string{"hostname": "fixture", "pid": "1", "frontend_config#0": "beast port=7480", "realm_id": "other", "zone_id": "other-z", "zone_name": "other-zone", "zonegroup_id": "other-g", "zonegroup_name": "other-group"}}
	data, _ := json.Marshal(duplicate)
	if _, err := decodeRuntimeScope(data, "fixture", "beast port=7480"); err == nil {
		t.Fatal("two different runtime scopes for one hostname were accepted")
	}
	// Host mode shares hostname and PID 1 across gateways. The actual daemon
	// listener must select exactly the requested gateway's native scope.
	first := daemons["1"].(map[string]any)["metadata"].(map[string]any)
	first["frontend_config#0"] = "beast endpoint=127.0.0.1:42001"
	second := daemons["2"].(map[string]any)["metadata"].(map[string]string)
	second["frontend_config#0"] = "beast endpoint=127.0.0.1:42002"
	data, _ = json.Marshal(duplicate)
	scope, err = decodeRuntimeScope(data, "fixture", "beast endpoint=127.0.0.1:42001")
	if err != nil || scope.RealmID != "realm" || scope.ZoneID != "z" {
		t.Fatalf("host listener did not select first native scope: %+v error=%v", scope, err)
	}
	scope, err = decodeRuntimeScope(data, "fixture", "beast endpoint=127.0.0.1:42002")
	if err != nil || scope.RealmID != "other" || scope.ZoneID != "other-z" {
		t.Fatalf("host listener did not select second native scope: %+v error=%v", scope, err)
	}
	daemons["2"] = "malformed daemon"
	data, _ = json.Marshal(duplicate)
	if _, err := decodeRuntimeScope(data, "fixture", "beast endpoint=127.0.0.1:42001"); err == nil {
		t.Fatal("malformed native daemon accepted")
	}
}

func TestRuntimeScopeIdentifiesTLSListeners(t *testing.T) {
	for _, tc := range []struct {
		name, registration string
		host               bool
	}{
		{"bridge", `"frontend_config#0":"beast port=7480","frontend_config#1":"beast ssl_port=7481 ssl_certificate=/tc/rgw-tls.pem"`, false},
		{"host", `"frontend_config#0":"beast endpoint=127.0.0.1:7480 ssl_endpoint=127.0.0.1:7481 ssl_certificate=/tc/rgw-tls.pem"`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte(fmt.Sprintf(`{"services":{"rgw":{"daemons":{"1":{"metadata":{
				"hostname":"fixture","pid":"1",%s,
				"zonegroup_id":"group-id","zonegroup_name":"group","zone_id":"zone-id","zone_name":"zone"
			}}}}}}`, tc.registration))
			core := NewCore(Params{Ports: Ports{HTTP: 7480, TLS: 7481}, PublicAddress: "127.0.0.1"})
			scope, err := decodeRuntimeScope(data, "fixture", core.frontendConfig(tc.host))
			if err != nil || scope.ZoneID != "zone-id" {
				t.Fatalf("TLS listener scope = %+v, %v", scope, err)
			}
			for _, ports := range [][2]int{{7480, 0}, {7480, 7482}, {7482, 7481}} {
				core := NewCore(Params{Ports: Ports{HTTP: ports[0], TLS: ports[1]}, PublicAddress: "127.0.0.1"})
				if _, err := decodeRuntimeScope(data, "fixture", core.frontendConfig(tc.host)); !errors.Is(err, errScopePending) {
					t.Fatalf("other listener ports %v matched: %v", ports, err)
				}
			}
		})
	}
}

func TestBucketIdentityDecoderRefusesCaseAndDuplicateMembers(t *testing.T) {
	const valid = `{"bucket":"b","tenant":"t","id":"instance","marker":"m","owner":"t$u","zonegroup":"g","usage":{}}`
	identity, err := DecodeBucketIdentity([]byte(valid))
	if err != nil || identity.Bucket != "b" || identity.Tenant != "t" || identity.ID != "instance" || identity.Marker != "m" || identity.Owner != "t$u" ||
		identity.Zonegroup != "g" || !identity.Has("tenant") || !identity.Has("zonegroup") {
		t.Fatalf("valid document: %+v, %v", identity, err)
	}
	if missing, err := DecodeBucketIdentity([]byte(`{"bucket":"b","id":"instance"}`)); err != nil || missing.Has("tenant") || missing.Tenant != "" {
		t.Fatalf("a missing tenant: %+v, %v", missing, err)
	}
	for name, document := range map[string]string{
		"cased id":           `{"bucket":"b","ID":"instance"}`,
		"cased bucket":       `{"Bucket":"b","id":"instance"}`,
		"duplicate id":       `{"bucket":"b","id":"old","id":"instance"}`,
		"duplicate bucket":   `{"bucket":"a","bucket":"b","id":"instance"}`,
		"duplicate in usage": `{"bucket":"b","id":"instance","usage":{"x":1,"x":2}}`,
		"null tenant":        `{"bucket":"b","tenant":null,"id":"instance"}`,
		"no id":              `{"bucket":"b"}`,
	} {
		if _, err := DecodeBucketIdentity([]byte(document)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}
