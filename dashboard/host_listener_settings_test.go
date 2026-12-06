package dashboard

import (
	"strconv"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
)

// TestHostListenerSettingsKeepManagerNames passes the settings that a
// host-network Dashboard writes for every form of MGR name through the
// normalization of override.SetConfig: each localized port keeps its
// manager's name, and no two managers share an override.
func TestHostListenerSettingsKeepManagerNames(t *testing.T) {
	names := []string{"node-a", "node_a", "node.a", "NodeA", "7"}
	ports := []int{8443, 8444, 8445, 8446, 8447}
	settings := hostListenerSettings("192.0.2.10", names, ports)
	if len(settings) != len(names)+1 || settings[0].Name != "mgr/dashboard/server_addr" || settings[0].Value != "192.0.2.10" {
		t.Fatalf("settings %+v", settings)
	}
	keys := map[string]bool{}
	for i, setting := range settings {
		normalized, err := overridehook.NormalizeConfigSetting(setting)
		if err != nil || normalized != setting {
			t.Fatalf("setting %+v normalized to %+v: %v", setting, normalized, err)
		}
		if i > 0 && (setting.Name != "mgr/dashboard/"+names[i-1]+"/ssl_server_port" || setting.Value != strconv.Itoa(ports[i-1])) {
			t.Fatalf("manager %s: %+v", names[i-1], setting)
		}
		key := overridehook.ConfigWho(setting) + "/" + setting.Name
		if keys[key] {
			t.Fatalf("two settings share %s", key)
		}
		keys[key] = true
	}
}
