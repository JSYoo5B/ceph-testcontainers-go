//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

const testImage = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-all"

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
		"local default":     {map[string]string{}, "CEPH_TEST_CLIENT_IMAGE", testImage, ""},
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
