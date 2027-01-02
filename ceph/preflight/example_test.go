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
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

// An engine capability says nothing about the tools in a particular
// image. Check each image contract before using it.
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
	saveReport("image-preflight.json", report)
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
		saveReport("preflight.json", report)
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

// Before any cluster starts, observe whether the selected engine admits a
// kernel RBD mapping and a CephFS kernel mount from the client image, keep
// the snapshot, and decide each client from its typed verdict and checks.
// Pass the same Ext4 value to krbd.Config.Filesystem. A snapshot source
// skips the formatter lookup. Omit Filesystem for a raw mapping.
// Neither probe maps, mounts, formats or loads a module.
func ExampleObserve_kernelClients() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	report, err := preflight.Observe(ctx, preflight.Request{
		Capabilities: []preflight.Capability{preflight.CapabilityKernelRBD, preflight.CapabilityKernelCephFS},
		Filesystem:   krbd.Ext4{SizeMiB: 64, FormatImage: "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1"},
		Level:        preflight.LevelHelper,
		Images:       preflight.Images{Ceph: "quay.io/ceph/ceph:v20.2.6"},
	})
	if err != nil {
		fmt.Println("preflight incomplete:", err)
	}
	if report == nil {
		return
	}
	saveReport("kernel-preflight.json", report)
	for _, capability := range []preflight.Capability{preflight.CapabilityKernelRBD, preflight.CapabilityKernelCephFS} {
		switch report.Verdict(capability) {
		case preflight.StateObserved:
			// Start the cluster and map or mount from a client container.
		case preflight.StateUnavailable:
			// Skip this client's cases on this engine; the other client is
			// judged on its own.
			fmt.Println("skip", capability)
		default:
			// Unknown: nothing proves a prerequisite missing or present.
			fmt.Println("undecided", capability)
		}
	}
	if check, ok := report.Lookup(preflight.CheckKeyKernelRBDDriver); ok && check.State == preflight.StateUnavailable {
		// The engine kernel has no rbd driver: load one on the engine first.
		fmt.Println(check.Guidance)
	}
}

func saveReport(path string, report any) {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		panic(err)
	}
}

// A saved capture report can have only successful rows and still lack
// evidence for a bridge target. A recorded absence answers a different
// question. This reduced snapshot also includes a Docker API check.
func ExampleReport_Coverage() {
	const saved = `{
		"schema_version":1, "level":"helper",
		"capabilities":["engine","volume.subpath","capture"],
		"checks":[
			{"key":"engine.info","capabilities":["engine","volume.subpath","capture"],"state":"observed"},
			{"key":"engine.os","capabilities":["volume.subpath","capture"],"state":"observed"},
			{"key":"volume.subpath","capabilities":["volume.subpath"],"state":"unavailable","kind":"environment"},
			{"key":"capture.helper-start","capabilities":["capture"],"state":"observed"},
			{"key":"capture.net-raw","capabilities":["capture"],"state":"observed"}
		]
	}`
	var report preflight.Report
	if err := json.Unmarshal([]byte(saved), &report); err != nil {
		panic(err)
	}
	for _, capability := range []preflight.Capability{
		preflight.CapabilityPacketCapture, preflight.CapabilityVolumeSubpath, preflight.CapabilityIPv6,
	} {
		result := report.Coverage(preflight.Operation{Capability: capability})
		fmt.Println(capability, "recorded", report.Verdict(capability))
		switch {
		case len(result.Gaps) > 0:
			for _, gap := range result.Gaps {
				fmt.Println(gap.Key, gap.Reason)
			}
		case !result.Requested:
			fmt.Println("never requested")
		case result.Complete:
			fmt.Println("complete", result.Verdict)
		}
	}
	// Output:
	// capture recorded observed
	// capture.sandbox missing
	// volume.subpath recorded unavailable
	// complete unavailable
	// ipv6 recorded not-run
	// never requested
}
