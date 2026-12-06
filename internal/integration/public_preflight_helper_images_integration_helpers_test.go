//go:build integration && ci_optional && ci_batch_block_io

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clockimage"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// requireImageVerdict also verifies removal on the successful and refused
// paths. A malformed or inconclusive report cannot satisfy the negative control.
func requireImageVerdict(t *testing.T, ctx context.Context, request preflight.ImageRequest, want preflight.State) {
	t.Helper()
	report, err := preflight.ObserveImages(ctx, request)
	if err != nil {
		t.Fatalf("image %s observation: %v", request.Contract, err)
	}
	if len(report.Images) != 1 || report.Images[0].Verdict() != want {
		t.Fatalf("image %s verdict: %+v", request.Contract, report)
	}
	for _, check := range report.Images[0].Checks {
		if check.State != want || (want == preflight.StateUnavailable && check.Kind != preflight.KindImage) {
			t.Fatalf("image requirement: %+v", check)
		}
	}
	for _, helper := range report.Helpers {
		if !helper.Released {
			t.Fatalf("helper cleanup unconfirmed: %+v", helper)
		}
	}
	t.Logf("contract=%s image=%s verdict=%s helpers=%d all-released=true", request.Contract, request.Image, want, len(report.Helpers))
}

func testPreflightHelperImageContracts(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	image, options := harness.NativeIntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, append(options, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithNoInitialManagers()))...)
	if cluster != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := cluster.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		contract preflight.ImageContract
		image    string
		tools    []string
	}{
		{preflight.ImageContractBlockIO, blockIOHelperImage(t), []string{"sh", "sleep", "python3", "dmsetup", "losetup", "blockdev"}},
		{preflight.ImageContractNetem, harness.NetemImage(t), []string{"sh", "sleep", "python3", "tc", "ip"}},
		{preflight.ImageContractCapture, "ghcr.io/jsyoo5b/ceph-testcontainers-images:extension-capture-v1", []string{"sh", "sleep", "python3", "tcpdump"}},
		{preflight.ImageContractClock, fault.ClockHelperImage, []string{"manifest", "interposer"}},
	}
	for _, test := range cases {
		t.Run(string(test.contract), func(t *testing.T) {
			requireImageVerdict(t, ctx, preflight.ImageRequest{Image: test.image, Contract: test.contract}, preflight.StateObserved)
			inspected, err := docker.ImageInspect(ctx, test.image)
			if err != nil {
				t.Fatal(err)
			}
			user := inspected.Config.User
			for _, tool := range test.tools {
				t.Run("missing-"+tool, func(t *testing.T) {
					dockerfile := ""
					if test.contract == preflight.ImageContractClock {
						keep := clockimage.InterposerPath
						if tool == "interposer" {
							keep = clockimage.ManifestPath
						}
						dockerfile = fmt.Sprintf("FROM scratch\nCOPY --from=0 %s %s\n", keep, keep)
					} else {
						dockerfile = "USER 0\nRUN command -v " + tool + ` >/dev/null && for d in /usr/local/sbin /usr/local/bin /usr/sbin /usr/bin /sbin /bin; do rm -f "$d/` + tool + `"; done; hash -r; ! command -v ` + tool + " >/dev/null\n"
						if user != "" {
							dockerfile += "USER " + user + "\n"
						}
					}
					broken := buildMGRTestImage(t, ctx, docker.Client, test.image, dockerfile, map[string]string{})
					requireImageVerdict(t, ctx, preflight.ImageRequest{Image: broken, Contract: test.contract}, preflight.StateUnavailable)
					var operationErr error
					switch test.contract {
					case preflight.ImageContractBlockIO:
						backend, err := blockio.Run(ctx, broken, blockio.WithConfig(blockio.Config{Size: blockio.MinSize}))
						operationErr = err
						if backend != nil {
							cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
							defer cancel()
							if err := backend.Terminate(cleanup); err != nil {
								t.Error(err)
							}
						}
					case preflight.ImageContractNetem:
						lease, err := fault.ApplyNetworkProfile(ctx, cluster, cluster.Container, fault.NetworkProfile{HelperImage: broken, Plane: ceph.PublicNetworkPlane, Delay: time.Millisecond})
						operationErr = err
						if lease != nil {
							cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
							defer cancel()
							if err := lease.Restore(cleanup); err != nil {
								t.Error(err)
							}
						}
					case preflight.ImageContractCapture:
						session, err := capture.Start(ctx, cluster.Container, capture.Request{HelperImage: broken, Network: facts.NetworkName, Interface: "eth0", Filter: "tcp", SnapLen: 128, MaxPackets: 2, Output: filepath.Join(t.TempDir(), "negative.pcap")})
						operationErr = err
						if session != nil {
							cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
							defer cancel()
							if _, err := session.Stop(cleanup); err != nil {
								t.Error(err)
							}
						}
					case preflight.ImageContractClock:
						refused, err := ceph.Run(ctx, image, append(options, ceph.WithClockConfig(ceph.ClockConfig{}.WithHelperImage(broken).WithMonitors("a")))...)
						operationErr = err
						if refused != nil {
							cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
							defer cancel()
							if err := refused.Terminate(cleanup); err != nil {
								t.Error(err)
							}
						}
					}
					if !errors.Is(operationErr, ceph.ErrImageCapability) {
						t.Fatalf("operation did not refuse the missing %s as an image capability: %v", tool, operationErr)
					}
					if errors.Is(operationErr, ceph.ErrEnvironmentUnavailable) {
						t.Fatalf("operation also misclassified missing %s as environment: %v", tool, operationErr)
					}
					requireNoPreflightHelpers(ctx, t, docker)
				})
			}
		})
	}
}
