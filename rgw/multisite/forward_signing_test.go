package multisite

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// Record the gateway startup arguments without starting a daemon. The native
// topology test verifies what the selected signer actually sends.
func TestForwardSigningScope(t *testing.T) {
	dir := t.TempDir()
	for name, script := range map[string]string{"mkdir": "exit 0", "radosgw": `printf '%s\n' "$@"`} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	f := &Fixture{realm: rgwRealmAccess{config: realmSpec{SourceZone: "master", Zonegroup: "us"}, zoneGroups: map[string]string{"remote": "eu"}}}
	stopped := errors.New("captured startup arguments")
	start := func(_ context.Context, config rgw.Config, opts ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
		req := &testcontainers.GenericContainerRequest{}
		for _, option := range opts {
			if err := option.Customize(req); err != nil {
				return nil, err
			}
		}
		cmd := exec.Command("sh", "../../ceph/internal/scripts/rgw.sh")
		cmd.Env = []string{"PATH=" + dir + ":" + os.Getenv("PATH"), "CEPH_RGW_REALM=realm", "CEPH_RGW_ZONE=" + config.Zone}
		for k, v := range req.Env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("script: %v %s", err, data)
		}
		args := strings.Fields(string(data))
		var beast []string
		for _, arg := range args {
			if strings.HasPrefix(strings.ReplaceAll(arg, "_", "-"), "--rgw-beast-enable-async") {
				beast = append(beast, arg)
			}
		}
		if !slices.Equal(beast, wantBeastArgs) {
			t.Fatalf("zone %s Beast arguments %q, want %q", config.Zone, beast, wantBeastArgs)
		}
		i := slices.Index(args, "--rgw-s3-client-max-sig-ver")
		want := forwardV2 && config.Zone != "master"
		if (i >= 0) != want || (i >= 0 && (i+1 >= len(args) || args[i+1] != "2" || slices.Contains(args[i+1:], args[i]))) || strings.Contains(string(data), "sigv4-insecure") {
			t.Fatalf("zone %s want outbound v2=%t, got %q", config.Zone, want, args)
		}
		return nil, stopped
	}
	for _, zone := range []string{"master", "replica", "remote"} {
		if _, err := f.runGateway(t.Context(), "image", zoneCluster(), nil, "gateway", zone, start); !errors.Is(err, stopped) {
			t.Fatal(err)
		}
		override := testcontainers.WithEnv(map[string]string{"CEPH_RGW_FORWARD_V2": "1"})
		if _, err := f.runGateway(t.Context(), "image", zoneCluster(), nil, "gateway", zone, start, override); err == nil || !strings.Contains(err.Error(), "forwarding signer") {
			t.Fatalf("marker override: %v", err)
		}
		override = testcontainers.WithEnv(map[string]string{"CEPH_RGW_SYNC_BEAST": "1"})
		if _, err := f.runGateway(t.Context(), "image", zoneCluster(), nil, "gateway", zone, start, override); err == nil || !strings.Contains(err.Error(), "Beast") {
			t.Fatalf("Beast marker override: %v", err)
		}
	}
}
