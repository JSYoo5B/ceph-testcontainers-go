package cephfs_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
)

func ExampleFilesystem_WaitReady_select() {
	// This unavailable descriptor verifies expected API-error delivery and the
	// one-shot channel lifecycle without Docker. It is not a ready fixture or a
	// replacement for Run/Start; real callers use their owned filesystem.
	fs := &cephfs.Filesystem{}
	waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	resultCh := make(chan error, 1)
	var results <-chan error = resultCh // One result for one consumer, not a broadcast.
	joined := make(chan struct{})
	defer func() { cancel(); <-joined }() // Register before launching the worker.
	go func() {
		defer close(joined)
		resultCh <- fs.WaitReady(waitCtx)
		close(resultCh)
	}()

	var outcomeErr error
	var open bool
	select {
	case outcomeErr, open = <-results:
	case <-waitCtx.Done():
		cancel()
		<-joined
		outcomeErr, open = <-results
	}
	cancel()
	<-joined // Join before callbacks or fixture cleanup with a fresh context.
	if !open {
		panic("wait closed without a terminal result")
	}
	if _, open := <-results; open {
		panic("wait sent more than one terminal result")
	}
	consume := func(err error) {
		fmt.Println("consumer received error:", err != nil)
	}
	consume(outcomeErr) // Caller code after join, outside the wait's fixture gates.
	fmt.Println("worker joined and channel closed")
	// Output:
	// consumer received error: true
	// worker joined and channel closed
}

// A successful removal can leave work in the volumes module. Check the
// observation error before interpreting zero, even on a fresh filesystem.
func ExampleFilesystem_PendingSubvolumeDeletions() {
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, "quay.io/ceph/ceph:v20.2.6")
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	fs := cephfs.Filesystems(cluster.Container)[0]
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "scratch"})
	if err != nil {
		panic(err)
	}
	if err := volume.Remove(ctx); err != nil {
		panic(err)
	}
	pending, err := fs.PendingSubvolumeDeletions(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Printf("pending across %s: %d\n", fs.FilesystemName, pending)
}
