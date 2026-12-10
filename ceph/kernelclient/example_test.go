package kernelclient_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

// A later process, without the handles of a test process that was killed,
// releases the mappings and mounts that process left on the engine. Anything
// still held, pending or of unclear ownership stays and is named. This
// example is compiled, not run.
func ExampleRecover() {
	const helperImage = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-client"
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	inventory, err := kernelclient.Inspect(ctx, helperImage)
	if err != nil {
		panic(err) // ErrBusy while a kernel command still runs
	}
	for _, r := range inventory.Unresolved() {
		fmt.Println("before:", r.Kind, r.ID, r.Outcome, r.Detail)
	}
	inventory, err = kernelclient.Recover(ctx, helperImage)
	var unresolved *kernelclient.UnresolvedError
	if errors.As(err, &unresolved) {
		for _, r := range unresolved.Resources {
			fmt.Println("left:", r.Kind, r.ID, r.Outcome, r.Detail, r.Holders)
		}
		return
	}
	if err != nil {
		panic(err)
	}
	for _, r := range inventory.Resources {
		fmt.Println("after:", r.Kind, r.ID, r.Outcome, r.Action)
	}
}
