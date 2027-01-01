package ceph

import (
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

func TestContainersWaitForTheWholeStartupTimeout(t *testing.T) {
	const timeout = 10 * time.Minute
	c := monitorLifecycleFixture(&monitorLifecycleControl{})
	c.settings.startupTimeout = timeout
	c.settings.publicAddress = "127.0.0.1"
	c.nets.public = &testcontainers.DockerNetwork{Name: "tc-public"}
	c.bootstrap.config = []byte("[global]\nfsid = synthetic\n")
	store := newOSDMemoryStorage(1 << 30)
	owner := c.startup.ownedLabel()
	for name, opts := range map[string][]testcontainers.ContainerCustomizer{
		"first MON":               c.firstMonitorOptions("fsid", nil, nil),
		"first MON on host ports": c.firstMonitorOptions("fsid", []int{41000, 41001}, nil),
		"joining MON":             c.monitorJoinOptions(monitorJoin{name: "b"}, nil),
		"MON on host ports":       c.monitorJoinOptions(monitorJoin{name: "b"}, []int{41000, 41001}),
		"MGR":                     c.monitorTopology().managerOptions("a", []byte("key")),
		"OSD":                     {c.newOSDLaunchRecipe(&OSDContainer{ID: 1}, []byte("key"))},
		"admin CLI":               c.adminCLIOptions("control"),
		"bounded store keeper":    store.boundedKeeperOptions([]byte("program"), timeout, owner),
		"OSD memory keeper":       store.keeperOptions(timeout, owner),
		"host port allocator":     hostPortAllocatorOptions("127.0.0.1", "2", "", timeout),
	} {
		t.Run(name, func(t *testing.T) { clustertest.CheckReadyTimeout(t, timeout, 1, opts...) })
	}
}
