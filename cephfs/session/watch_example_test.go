package session_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
)

// The watch selects one client by its native ID and reports its session
// until the MDS that held it no longer lists it. Gaps, such as samples taken
// while a standby takes over, never remove it. The blocklist is read on its
// own: the removal does not say why the session went away. This example is
// compiled, not run.
func ExampleWatch() {
	const image = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all"
	ctx := context.Background()
	cluster, err := cephfs.Run(ctx, image)
	if cluster != nil {
		defer func() { _ = cluster.Terminate(context.Background()) }()
	}
	if err != nil {
		panic(err)
	}
	fs := cephfs.Filesystems(cluster.Container)[0]
	// The SUT mounts fs from a client with hostname "sut".
	sessions, err := session.List(ctx, fs)
	if err != nil {
		panic(err)
	}
	i := slices.IndexFunc(sessions, func(s session.Session) bool { return s.Hostname == "sut" && s.ID != 0 })
	if i < 0 {
		panic("no mounted session for sut")
	}
	client := sessions[i]
	watchCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	w, err := session.Watch(watchCtx, fs, ceph.WatchConfig{}, client.ID)
	if err != nil {
		panic(err)
	}
	defer func() { _ = w.Stop() }() // before the cluster's Terminate
	sameSession := func(s session.Session) bool {
		return s.ID == client.ID && s.Rank == client.Rank && s.Address == client.Address
	}
	if !slices.ContainsFunc((<-w.Events()).Sessions, sameSession) {
		panic("target session absent from baseline")
	}
	// ... freeze the SUT with fault.Pause ...
	for event := range w.Events() {
		if slices.Contains(event.Rebaselined, client.Rank) {
			panic("target rank changed holder before removal")
		}
		if !slices.ContainsFunc(event.Removed, sameSession) {
			continue
		}
		observer, err := ceph.Observe(cluster.Container)
		if err != nil {
			panic(err)
		}
		entries, err := observer.BlocklistEntries(ctx)
		if err != nil {
			panic(err)
		}
		blocklisted := slices.ContainsFunc(entries, func(e ceph.BlocklistEntry) bool { return e.Address == client.Address })
		fmt.Println("session removed; address blocklisted:", blocklisted)
		return
	}
	panic(fmt.Sprintf("watch ended before session removal: %v", w.Stop()))
}
