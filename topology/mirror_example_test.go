package topology_test

import (
	"context"
	"os"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	fsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/topology"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// Supply two live clusters with the resources named in the file.
// Checking the startup error first can leak a partial mirror. Register
// cleanup before the error check and keep both clusters alive until it runs.
func ExampleDecodeRBDMirror() {
	run := func(ctx context.Context, east, west *ceph.Container) {
		data, err := os.ReadFile("examples/rbd-mirror.json")
		if err != nil {
			panic(err)
		}
		opt, err := topology.DecodeRBDMirror(data, topology.MirrorBindings{Clusters: map[string]*ceph.Container{"east": east, "west": west}})
		if err != nil {
			panic(err)
		}
		link, err := rbdmirror.Run(ctx, "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-rbd-aux", opt)
		if link != nil {
			defer func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				if err := link.Terminate(cleanup); err != nil {
					panic(err)
				}
			}()
		}
		if err != nil {
			panic(err)
		}
		// Exercise replication here while both clusters are live.
	}
	_ = run
}

// Supply two live clusters with the resources named in the file.
// Checking the startup error first can leak a partial mirror. Register
// cleanup before the error check and keep both clusters alive until it runs.
func ExampleDecodeCephFSMirror() {
	run := func(ctx context.Context, east, west *ceph.Container) {
		data, err := os.ReadFile("examples/cephfs-mirror.json")
		if err != nil {
			panic(err)
		}
		factory := func(ctx context.Context) (*mobycl.Client, error) {
			client, err := testcontainers.NewDockerClientWithOpts(ctx)
			if err != nil {
				return nil, err
			}
			return client.Client, nil
		}
		opt, err := topology.DecodeCephFSMirror(data, topology.MirrorBindings{
			Clusters:                       map[string]*ceph.Container{"east": east, "west": west},
			OriginalProcessClientFactories: map[string]func(context.Context) (*mobycl.Client, error){"observer": factory},
		})
		if err != nil {
			panic(err)
		}
		link, err := fsmirror.Run(ctx, "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-cephfs", opt)
		if link != nil {
			defer func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				if err := link.Terminate(cleanup); err != nil {
					panic(err)
				}
			}()
		}
		if err != nil {
			panic(err)
		}
		// Exercise replication here while both clusters are live.
	}
	_ = run
}
