package cephfs

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

func TestMDSWaitsForTheWholeStartupTimeout(t *testing.T) {
	const timeout = 10 * time.Minute
	cluster := testhelper.TestCluster(nil, testhelper.TestConfig{StartupTimeout: timeout})
	fs := newFilesystem(cluster, Config{Name: "ready"}, nil)
	clustertest.CheckReadyTimeout(t, timeout, 1, fs.fleet().daemonOptions("ready-0", []byte("key"))...)
}
