package faulthook

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// MultisiteLink describes the exact endpoints selected for a site fault.
type MultisiteLink struct {
	Home, Peer                *ceph.Container
	Sender, Receiver, Network string
}

// Keep the fixture's live membership check on the selected endpoint. This
// avoids a process-wide registry and a dependency from fault to multisite.
type multisiteSender struct {
	testcontainers.Container
	check func(context.Context, MultisiteLink) error
}

func BindMultisite(c testcontainers.Container, check func(context.Context, MultisiteLink) error) testcontainers.Container {
	return &multisiteSender{c, check}
}

func CheckMultisite(ctx context.Context, c testcontainers.Container, link MultisiteLink) (bool, error) {
	sender, ok := c.(*multisiteSender)
	if !ok {
		return false, nil
	}
	return true, sender.check(ctx, link)
}
