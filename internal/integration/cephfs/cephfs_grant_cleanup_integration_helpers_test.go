//go:build all || (integration && features)

package cephfs_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
)

func testGrantCleanupAfterClientChange(t *testing.T, ctx context.Context, volume *subvolume.Subvolume) {
	for _, action := range []string{"remove", "replace"} {
		grant, err := volume.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "cleanup-" + action, Access: "rw"})
		if err != nil {
			t.Fatal(err)
		}
		client := grant.Client
		if action == "remove" {
			err = client.Remove(ctx)
		} else {
			client, err = client.ReplaceKey(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := grant.Deauthorize(ctx); err != nil {
			t.Fatalf("deauthorize after %s: %v", action, err)
		}
		if action == "replace" {
			if _, err := client.Capabilities(ctx); err != nil {
				t.Fatal(err)
			}
			if err := client.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}
