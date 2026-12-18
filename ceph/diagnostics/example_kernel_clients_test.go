package diagnostics_test

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

// A test that manages its own cleanup collects the evidence of its kernel
// RBD mapping and CephFS kernel mount before it terminates them, with a
// fresh context: the identity each fixture confirmed, what the engine kernel
// shows now, the image's watcher of the mapping's kernel client and the MDS
// session of the mount. A failed observation leaves a gap in the report,
// never an empty result. This example is compiled, not run.
func ExampleCollectKernelClients() {
	var (
		cluster *ceph.Container        // from ceph.Run
		mapping *krbd.Container        // from krbd.Run
		mounted *kernelmount.Container // from kernelmount.Run
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	report, err := diagnostics.CollectKernelClients(ctx, cluster, []diagnostics.KernelClientTarget{
		{Name: "volume", RBDMapping: mapping},
		{Name: "tree", CephFSMount: mounted},
	}, diagnostics.KernelClientConfig{})
	if report != nil {
		for _, target := range report.Targets {
			if target.RBDMountState != "" {
				fmt.Printf("%s mapping=%s filesystem=%s recorded=%+v current=%+v holders=%+v\n",
					target.Name, target.State, target.RBDMountState, target.RecordedRBDMount, target.CurrentRBDMount, target.Holders)
			}
		}
		data, _ := json.MarshalIndent(report, "", "  ")
		fmt.Printf("kernel clients:\n%s\n", data)
	}
	if err != nil {
		fmt.Println("kernel client evidence incomplete:", err)
	}
	// Terminate the consumers, then mounted and mapping.
}
