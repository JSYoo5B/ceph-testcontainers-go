package preflight_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
)

// Check image contracts independently of the engine capability verdicts.
func ExampleObserveImages() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	report, err := preflight.ObserveImages(ctx,
		preflight.ImageRequest{Image: blockio.HelperImage, Contract: preflight.ImageContractBlockIO},
		preflight.ImageRequest{Image: fault.NetemHelperImage, Contract: preflight.ImageContractNetem},
	)
	if err != nil {
		fmt.Println("image checks incomplete:", err)
	}
	if report == nil {
		return
	}
	for _, image := range report.Images {
		fmt.Println(image.Contract, image.Verdict())
	}
	data, _ := json.MarshalIndent(report, "", "  ")
	_ = os.WriteFile("image-preflight.json", data, 0o644)
}

// Observe the block I/O and network profile prerequisites of the selected
// engine before any cluster starts, each with the image its operation runs,
// print the summary, keep the same snapshot as JSON and decide from the
// typed verdicts.
func ExampleObserve() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	report, err := preflight.Observe(ctx, preflight.Request{
		Capabilities: []preflight.Capability{
			preflight.CapabilityBlockIODelay, preflight.CapabilityBlockIOEIO, preflight.CapabilityNetworkPeers,
		},
		Level:  preflight.LevelHelper,
		Images: preflight.Images{BlockIO: blockio.HelperImage, Netem: fault.NetemHelperImage},
	})
	if report != nil {
		fmt.Print(report)
		data, _ := json.MarshalIndent(report, "", "  ")
		_ = os.WriteFile("preflight.json", data, 0o644)
	}
	if err != nil {
		fmt.Println("preflight incomplete:", err)
	}
	switch report.Verdict(preflight.CapabilityBlockIODelay) {
	case preflight.StateObserved:
		// Start the backend and the cluster, then apply the delay.
	case preflight.StateUnavailable:
		// The engine lacks a prerequisite: skip the delay case on this engine.
	default:
		// Unknown: nothing proves the prerequisite missing; run the case and
		// let blockio report what fails.
	}
	if report.Verdict(preflight.CapabilityNetworkPeers) == preflight.StateUnavailable {
		// The engine cannot shape selected peers.
		fmt.Println("skip the partition case on this engine")
	}
}
