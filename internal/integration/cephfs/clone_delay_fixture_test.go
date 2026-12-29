package cephfs_test

import (
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func TestCloneDelaySettings(t *testing.T) {
	row := harness.ReleaseCapabilities[harness.CapabilityCephFSCloneNoWait]
	delay := ceph.ConfigSetting{Section: "mgr", Name: "mgr/volumes/snapshot_clone_delay", Value: "30"}
	queue := ceph.ConfigSetting{Section: "mgr", Name: "mgr/volumes/snapshot_clone_no_wait", Value: "false"}
	for version, want := range map[string][]ceph.ConfigSetting{
		"17.2.6": {delay}, "18.2.2": {delay}, "18.2.4": {queue, delay}, "19.2.0": {queue, delay},
	} {
		supported, err := harness.ClassifyRelease(row, version)
		if err != nil {
			t.Fatal(err)
		}
		if got := cloneDelaySettings(30, supported); !slices.Equal(got, want) {
			t.Errorf("clone settings for %s = %+v, want %+v", version, got, want)
		}
	}
}
