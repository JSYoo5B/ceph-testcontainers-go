package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestAdoptAdminKeyringRejectsInvalidInputs(t *testing.T) {
	c := &Container{}
	c.bootstrap.recordKeyring([]byte("original"))
	images := ImageSet{All: "example.invalid/ceph:test"}
	for _, input := range []string{"[client.other]\nkey = private", "[client.admin]\nkey = private!", "[client.admin]\nkey = private\nkey = private"} {
		err := c.AdoptAdminKeyring(t.Context(), []byte(input), images)
		if !errors.Is(err, ErrInvalidRequest) || strings.Contains(err.Error(), "private") {
			t.Fatal("expected a redacted invalid request")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.AdoptAdminKeyring(ctx, nil, images); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled adoption: %v", err)
	}
	_, key := c.bootstrap.clones()
	if string(key) != "original" {
		t.Fatal("rejected adoption changed the bootstrap keyring")
	}
}
