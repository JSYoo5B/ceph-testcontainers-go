package mirror_test

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

func ExampleTimingProfile() {
	// The journal polling profile is qualified only for Ceph 19.2.7, 20.2.4, 20.2.5 and 21.2.1
	// and refuses other releases, so this example names the official 20.2.5
	// image.
	const image = "quay.io/ceph/ceph:v20.2.5"
	ctx := context.Background()
	source, err := rbd.Run(ctx, image)
	if source != nil {
		defer func() { _ = source.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	destination, err := rbd.Run(ctx, image)
	if destination != nil {
		defer func() { _ = destination.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	link, err := rbdmirror.Run(ctx, image, rbdmirror.WithConfig(rbdmirror.Config{
		Source: source.Container, Destination: destination.Container, Pool: "rbd", Mode: rbdmirror.ModeJournal,
		Timing: rbdmirror.TimingProfile{JournalPolling: true},
	}))
	if link != nil {
		defer func() { _ = link.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	// Enable the intended journal images and exercise the application. The
	// one-second polling condition belongs to this mirror's daemon lifetime.
}
