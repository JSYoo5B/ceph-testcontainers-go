//go:build all || (integration && (!ci || (ci_environment && (!ci_batch || ci_batch_packet_capture || ci_batch_packet_capture_killed))))

package capture_test

import (
	"archive/tar"
	"context"
	"errors"
	"io"

	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Contract 1 fixes the helper's output path.
const helperCaptureFile = "/tmp/ceph-testcontainers-capture.pcap"

// helperCaptureSnapshot reads the helper's capture file from a running
// helper: its size and bytes at the moment of the copy.
func helperCaptureSnapshot(ctx context.Context, docker *testcontainers.DockerClient, helper string) ([]byte, error) {
	result, err := docker.CopyFromContainer(ctx, helper, mobycl.CopyFromContainerOptions{SourcePath: helperCaptureFile})
	if err != nil {
		return nil, err
	}
	defer func() { _ = result.Content.Close() }()
	archive := tar.NewReader(result.Content)
	header, err := archive.Next()
	if err != nil {
		return nil, err
	}
	if header.Typeflag != tar.TypeReg || header.Size > 64<<20 {
		return nil, errors.New("the capture file is not a regular file of a readable size")
	}
	return io.ReadAll(io.LimitReader(archive, header.Size))
}
