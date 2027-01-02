package integration_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func TestIntegrationImage(t *testing.T) {
	const essential, client = "sha256:" + "1111111111111111111111111111111111111111111111111111111111111111", "sha256:" + "2222222222222222222222222222222222222222222222222222222222222222"
	for name, test := range map[string]struct {
		env      map[string]string
		variable string
		want     string
		err      string
	}{
		"essential":         {map[string]string{"CEPH_TEST_ESSENTIAL_IMAGE": essential}, "CEPH_TEST_ESSENTIAL_IMAGE", essential, ""},
		"missing feature":   {map[string]string{"CEPH_TEST_ESSENTIAL_IMAGE": essential}, "CEPH_TEST_CEPHFS_IMAGE", "", "CEPH_TEST_CEPHFS_IMAGE is required"},
		"local default":     {map[string]string{}, "CEPH_TEST_CLIENT_IMAGE", harness.DefaultImage, ""},
		"aggregate":         {map[string]string{"CEPH_TEST_IMAGE": essential}, "CEPH_TEST_CLIENT_IMAGE", essential, ""},
		"selected client":   {map[string]string{"CEPH_TEST_ESSENTIAL_IMAGE": essential, "CEPH_TEST_CLIENT_IMAGE": client}, "CEPH_TEST_CLIENT_IMAGE", client, ""},
		"undeclared role":   {map[string]string{"SCENARIO_IMAGE_LAYOUT": "roles", "CEPH_TEST_ESSENTIAL_IMAGE": essential}, "CEPH_TEST_RGW_IMAGE", "", "CEPH_TEST_RGW_IMAGE is required"},
		"missing essential": {map[string]string{"SCENARIO_IMAGE_LAYOUT": "roles"}, "CEPH_TEST_ESSENTIAL_IMAGE", "", "CEPH_TEST_ESSENTIAL_IMAGE is required"},
		// The optional mgr-modules role: supplied when declared, never
		// replaced by the essential image when a role run lacks it.
		"mgr-modules":           {map[string]string{"SCENARIO_IMAGE_LAYOUT": "roles", "CEPH_TEST_ESSENTIAL_IMAGE": essential, "CEPH_TEST_MGR_MODULES_IMAGE": client}, "CEPH_TEST_MGR_MODULES_IMAGE", client, ""},
		"missing mgr-modules":   {map[string]string{"SCENARIO_IMAGE_LAYOUT": "roles", "CEPH_TEST_ESSENTIAL_IMAGE": essential}, "CEPH_TEST_MGR_MODULES_IMAGE", "", "CEPH_TEST_MGR_MODULES_IMAGE is required"},
		"aggregate mgr-modules": {map[string]string{"CEPH_TEST_IMAGE": essential}, "CEPH_TEST_MGR_MODULES_IMAGE", essential, ""},
	} {
		image, err := harness.IntegrationImage(func(key string) string { return test.env[key] }, test.variable)
		if test.err != "" {
			if err == nil || !strings.Contains(err.Error(), test.err) {
				t.Errorf("%s: image %q, error %v, want %q", name, image, err, test.err)
			}
			continue
		}
		if err != nil || image != test.want {
			t.Errorf("%s: image %q, error %v, want %q", name, image, err, test.want)
		}
	}
}

func TestRGWImage(t *testing.T) {
	const control = "CTG_RGW_IMAGE_CONTROL"
	if os.Getenv(control) != "" {
		t.Log("RGW_IMAGE=" + harness.RGWImage(t))
		return
	}
	for _, tc := range []struct {
		name, essential, rgw, aggregate string
		want                            string
		fails                           bool
	}{
		{name: "role", essential: "example/essential", rgw: "example/rgw", want: "RGW_IMAGE=example/rgw"},
		{name: "missing role", essential: "example/essential", want: "CEPH_TEST_RGW_IMAGE is required by the selected roles; no fallback", fails: true},
		{name: "aggregate", aggregate: "example/all", want: "RGW_IMAGE=example/all"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// RGWImage ends its test on a missing role, so each case runs in a child.
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRGWImage$", "-test.v")
			cmd.Env = append(os.Environ(), control+"=1", "SCENARIO_IMAGE_LAYOUT=",
				"CEPH_TEST_ESSENTIAL_IMAGE="+tc.essential, "CEPH_TEST_RGW_IMAGE="+tc.rgw, "CEPH_TEST_IMAGE="+tc.aggregate)
			output, err := cmd.CombinedOutput()
			if (err != nil) != tc.fails || !strings.Contains(string(output), tc.want) {
				t.Fatalf("want %q, failure %t; got %v\n%s", tc.want, tc.fails, err, output)
			}
		})
	}
}
