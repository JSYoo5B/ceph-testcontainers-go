package subvolume

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestFileQuotaEvidence(t *testing.T) {
	for _, bad := range []string{`{}`, `{"inode":1,"value":0}`, `{"inode":1,"present":true}`, `{"inode":1,"present":false,"value":1}`, `{"inode":1,"present":true,"value":-1}`} {
		if _, err := decodeQuota([]byte(bad)); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestFileQuotaRecovery(t *testing.T) {
	_, ctr, v, _ := snapshotFixture(t)
	key := "fixture " + v.Path
	ctr.Output[key] = `{"inode":12,"present":false,"value":0}`
	if h, err := v.OverrideFileQuota(t.Context(), 0); h != nil || err == nil {
		t.Fatal("zero accepted")
	}
	// The canned client keeps the old readback across the write.
	h, err := v.OverrideFileQuota(t.Context(), 3)
	if h == nil || err == nil {
		t.Fatalf("lost partial handle: %v %v calls=%v", h, err, ctr.Calls)
	}
	copyHandle := *h
	if _, err := v.OverrideFileQuota(t.Context(), 2); err == nil || v.Remove(t.Context()) == nil || v.RemoveRetainingSnapshots(t.Context()) == nil {
		t.Fatal("lost reservation")
	}
	ctr.Output[key] = `{"inode":13,"present":true,"value":3}`
	if h.Restore(t.Context()) == nil {
		t.Fatal("replacement accepted")
	}
	ctr.Output[key] = `{"inode":12,"present":true,"value":4}`
	if !errors.Is(h.Restore(t.Context()), ceph.ErrInvalidRequest) || !errors.Is(copyHandle.Restore(t.Context()), ceph.ErrInvalidRequest) {
		t.Fatal("outside edit not preserved")
	}
	h, err = v.OverrideFileQuota(t.Context(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestFileQuotaSameNameReplacement(t *testing.T) {
	_, ctr, v, _ := snapshotFixture(t)
	ctr.Output["fixture "+v.Path] = `{"inode":12,"present":true,"value":3}`
	h, err := v.OverrideFileQuota(t.Context(), 3)
	if err != nil {
		t.Fatal(err)
	}
	ctr.Output[retainedInfo] = strings.ReplaceAll(ctr.Output[retainedInfo], "unique-id", "replacement")
	ctr.Calls = nil
	if h.Restore(t.Context()) == nil {
		t.Fatal("restored against a replacement")
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, v.Path) {
			t.Fatal("replacement reached quota command", call)
		}
	}
}
