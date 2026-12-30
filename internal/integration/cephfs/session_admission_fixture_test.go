package cephfs_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Run the admission actor with a minimal binding. An absent option and a
// supported option with an empty default must produce different evidence
// before mount. A failed lookup or write must never look like a refusal.
func TestCephFSAdmissionActorFeatures(t *testing.T) {
	const binding = `
import sys
class Error(Exception):
    pass
class LibCephFS:
    def __init__(self, **kwargs):
        self.mode = sys.argv[10]
    def conf_get(self, key):
        if key == "fsid":
            return "test-fsid"
        assert key == "client_debug_inject_features"
        if self.mode == "read error":
            raise Error(5, "lookup failed")
        return None if self.mode == "absent" else ""
    def conf_set(self, key, value):
        if key == "client_debug_inject_features" and self.mode == "write error":
            raise Error(2, "setting failed")
    def init(self):
        pass
    def get_instance_id(self):
        return 42
    def mount(self, **kwargs):
        raise Error(1)
    def shutdown(self):
        pass
sys.modules["cephfs"] = sys.modules[__name__]
`
	for _, tc := range []struct {
		mode, features, wantError string
	}{
		{"absent", "-", ""},
		{"empty default", "-", ""},
		{"read error", "-", "lookup failed"},
		{"write error", "0,1", "setting failed"},
		{"mount refused", "0,1", ""},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "mount"), []byte("token"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, "python3", "-c", binding+string(cephFSAdmissionActor),
				"fs", dir, "token", "admin", "-", "/", "-", tc.features, "", tc.mode).CombinedOutput()
			first, readErr := os.ReadFile(filepath.Join(dir, "receipt-1"))
			if tc.wantError != "" {
				if err == nil || !strings.Contains(string(out), tc.wantError) || !os.IsNotExist(readErr) {
					t.Fatalf("want configuration error before init, got receipt %s, %v, %s", first, err, out)
				}
				return
			}
			if err != nil || readErr != nil {
				t.Fatalf("actor: %v, receipt: %v, %s", err, readErr, out)
			}
			var init cephFSActorReceipt
			if err := json.Unmarshal(first, &init); err != nil || init.CanInjectFeatures == nil || *init.CanInjectFeatures != (tc.mode != "absent") {
				t.Fatalf("feature injection evidence: %s (%v)", first, err)
			}
			second, err := os.ReadFile(filepath.Join(dir, "receipt-2"))
			var mount cephFSActorReceipt
			if err != nil || json.Unmarshal(second, &mount) != nil || mount.Errno != 1 {
				t.Fatalf("mount refusal: %s (%v)", second, err)
			}
		})
	}
}
