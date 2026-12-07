package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Every wrapper must preserve the complete testcontainers.Container interface;
// service-specific endpoint/name helpers must not shadow its methods.
var (
	_ testcontainers.Container = (*Container)(nil)
	_ testcontainers.Container = (*OSDContainer)(nil)
	_ testcontainers.Container = (*MonitorContainer)(nil)
	_ testcontainers.Container = (*ManagerContainer)(nil)
)

func TestInvalidSettingsDoNotCreateResources(t *testing.T) {
	for _, test := range []struct {
		name string
		opt  Option
	}{
		{"OSD count", WithClusterConfig(ClusterConfig{}.WithOSDCount(0))},
		{"MON count", WithClusterConfig(ClusterConfig{}.WithMonitorCount(0))},
		{"MGR count", WithClusterConfig(ClusterConfig{}.WithManagerCount(-1))},
		{"empty OSD layout", WithClusterConfig(ClusterConfig{}.WithInitialOSDs())},
		{"invalid OSD layout", WithClusterConfig(ClusterConfig{}.WithInitialOSDs(OSDConfig{Host: "bad host"}))},
		{"conflicting OSD host", WithClusterConfig(ClusterConfig{}.WithInitialOSDs(OSDConfig{Host: "host1", Rack: "rack1"}, OSDConfig{Host: "host1", Rack: "rack2"}))},
		{"invalid pool defaults", WithClusterConfig(ClusterConfig{}.WithPoolDefaults(2, 3))},
		{"OSD block size", WithOSDStorage(OSDStorage{}.WithBlockSize(0))},
		{"negative OSD block size", WithOSDStorage(OSDStorage{}.WithBlockSize(-1))},
		{"small OSD block size", WithOSDStorage(OSDStorage{}.WithBlockSize((64 << 20) - 1))},
		{"startup timeout", WithStartupTimeout(0)},
		{"unknown OSD object store", WithOSDStorage(OSDStorage{}.WithObjectStore("filestore"))},
		{"host address requires host mode", WithNetworkConfig(NetworkConfig{}.WithHostAddress("127.0.0.1"))},
		{"host address empty", WithNetworkConfig(NetworkConfig{}.WithHostAddress(""))},
		{"host address unspecified", WithNetworkConfig(NetworkConfig{}.WithHostAddress("0.0.0.0"))},
		{"host address broadcast", WithNetworkConfig(NetworkConfig{}.WithHostAddress("255.255.255.255"))},
		{"host address multicast", WithNetworkConfig(NetworkConfig{}.WithHostAddress("224.0.0.1"))},
		{"host address IPv6", WithNetworkConfig(NetworkConfig{}.WithHostAddress("::1"))},
	} {
		t.Run(test.name, func(t *testing.T) {
			cluster, err := Run(context.Background(), "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all", test.opt)
			if err == nil || cluster != nil {
				t.Fatalf("invalid setting allocated resources: cluster=%v error=%v", cluster, err)
			}
		})
	}
}

func TestConnectionConfigCopiesCredentials(t *testing.T) {
	cluster := &Container{bootstrap: bootstrapRecord{config: []byte("config"), keyring: []byte("keyring")}}
	cc, err := cluster.ConnectionConfig(t.Context())
	config := cc.Conf
	keyring := cc.Keyring
	if err != nil {
		t.Fatal(err)
	}
	config[0], keyring[0] = 'x', 'x'
	if string(cluster.bootstrap.config) != "config" || string(cluster.bootstrap.keyring) != "keyring" {
		t.Fatal("exported credentials alias the cluster bootstrap data")
	}
	cluster.closed = true
	if _, err := cluster.ConnectionConfig(t.Context()); err == nil {
		t.Fatal("terminated cluster exported credentials")
	}
	if _, err := (&Container{}).ConnectionConfig(t.Context()); err == nil {
		t.Fatal("incomplete bootstrap exported credentials")
	}
}

func TestCleanupRetainsFailuresAndAcceptsMissingDaemons(t *testing.T) {
	missing := &hostNetworkFixtureContainer{terminationErr: errdefs.ErrNotFound}
	manager := &hostNetworkFixtureContainer{failTerminationOnce: true}
	cluster := &Container{
		Container: missing,
		fleet:     osdFleetState{osdHandles: osdRegistry{owned: map[int]*OSDContainer{0: {Container: missing}}}},
		members:   membershipState{roster: memberRoster{firstMgr: manager, services: map[string]testcontainers.Container{"rgw": missing}}},
	}
	if err := cluster.Terminate(t.Context()); err == nil || cluster.members.roster.initialManager() != manager {
		t.Fatal("failed manager cleanup lost ownership")
	}
	if !cluster.members.monitorTerminated || cluster.fleet.osdHandles.count() != 0 || len(cluster.members.roster.services) != 0 {
		t.Fatal("missing daemons remained owned after cleanup")
	}
	if err := cluster.Terminate(t.Context()); err != nil || cluster.members.roster.initialManager() != nil {
		t.Fatalf("failed manager cleanup did not recover: %v", err)
	}
	if missing.terminations != 3 || manager.terminations != 2 {
		t.Fatal("cleanup repeated completed removals or skipped a failed removal")
	}
}

func TestCLIJSONSurvivesStderrWarnings(t *testing.T) {
	output, err := command(context.Background(), &commandContainer{}, "ceph", "status", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(output) {
		t.Fatalf("stderr contaminated CLI JSON: %q", output)
	}
	_, err = command(context.Background(), &commandContainer{exitCode: 1}, "ceph", "status")
	if err == nil || !strings.Contains(err.Error(), "diagnostic on stderr") {
		t.Fatalf("missing stderr on failed command: %v", err)
	}
}

type commandContainer struct {
	testcontainers.Container
	exitCode int
}

func (c *commandContainer) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	var framed bytes.Buffer
	for _, stream := range []struct {
		kind stdcopy.StdType
		text string
	}{
		{stdcopy.Stdout, `{"fsid":"test"}`}, {stdcopy.Stderr, "diagnostic on stderr"},
	} {
		var header [8]byte
		header[0] = byte(stream.kind)
		binary.BigEndian.PutUint32(header[4:], uint32(len(stream.text)))
		framed.Write(header[:])
		framed.WriteString(stream.text)
	}
	return c.exitCode, &framed, nil
}

func TestMemStoreRefusesBlueStoreOnlySettings(t *testing.T) {
	cluster, err := Run(context.Background(), "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all", WithOSDStorage(OSDStorage{}.WithObjectStore(OSDMemStore).WithInMemory(1<<30)))
	if err == nil || cluster != nil || !strings.Contains(err.Error(), "OSDMemStore") {
		t.Fatalf("MemStore with in-memory BlueStore files allocated resources: %v %v", cluster, err)
	}
	if (options{}).objectStore() != OSDBlueStore {
		t.Fatal("the default OSD object store is not BlueStore")
	}
}
