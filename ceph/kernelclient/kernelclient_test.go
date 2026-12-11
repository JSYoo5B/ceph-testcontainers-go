package kernelclient

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
)

func TestRefusalKinds(t *testing.T) {
	for kind, want := range map[string][]error{
		"conflict":     {ErrUnresolved, ceph.ErrInvalidRequest},
		"pending":      {ErrBusy, ceph.ErrEnvironmentUnavailable},
		"unregistered": {ceph.ErrEnvironmentUnavailable},
		"unsupported":  {ceph.ErrUnsupported},
		"invalid":      {ceph.ErrInvalidRequest},
		"other":        {ceph.ErrNativeFailure},
	} {
		raw := `{"status": "refused", "kind": "` + kind + `", "message": "m", "lock_holder": "{}", "resources": [{"id": "x", "kind": "krbd", "outcome": "orphaned", "native": {"id": "0", "client_id": "client1"}}]}`
		reply := kernelowner.Reply{Status: kernelowner.StatusRefused, Kind: kind, Message: "m", Raw: []byte(raw)}
		err := kernelowner.Refusal("op", reply)
		for _, target := range want {
			if !errors.Is(err, target) {
				t.Errorf("%s: %v is not %v", kind, err, target)
			}
		}
		if kind == "conflict" {
			var unresolved *UnresolvedError
			if !errors.As(err, &unresolved) || len(unresolved.Resources) != 1 || unresolved.Resources[0].Outcome != OutcomeOrphaned ||
				unresolved.Resources[0].RBD == nil || unresolved.Resources[0].RBD.ClientID != "client1" {
				t.Errorf("conflict: %#v", err)
			}
		}
	}
}

func TestUnresolvedOutcomes(t *testing.T) {
	unresolved := map[Outcome]bool{OutcomeOwned: false, OutcomeOrphaned: true, OutcomeReleased: false, OutcomeRetained: true,
		OutcomeAmbiguous: true, OutcomePending: true, OutcomeInaccessible: true, OutcomeStale: false}
	inventory := &Inventory{}
	for outcome, want := range unresolved {
		if outcome.Unresolved() != want {
			t.Errorf("%s unresolved %t", outcome, !want)
		}
		inventory.Resources = append(inventory.Resources, Resource{ID: string(outcome), Outcome: outcome})
	}
	if got := len(inventory.Unresolved()); got != 5 {
		t.Errorf("%d unresolved resources, want 5", got)
	}
}

func TestDecodeCephFS(t *testing.T) {
	raw := `{"status": "ok", "boot": "b", "resources": [{"id": "y", "kind": "cephfs", "outcome": "retained", "native": {"point": "/run/p", "dev": "0:105", "fstype": "ceph"}, "holders": [{"pid": 7, "container": "abc"}]}]}`
	inventory, err := decode(kernelowner.Reply{Status: kernelowner.StatusOK, Raw: []byte(raw)})
	if err != nil {
		t.Fatal(err)
	}
	r := inventory.Resources[0]
	if inventory.Boot != "b" || r.Outcome != OutcomeRetained || r.CephFS == nil || r.CephFS.SuperblockDevice != "0:105" || r.RBD != nil || r.Holders[0].ContainerID != "abc" {
		t.Fatalf("%+v", r)
	}
}

func TestInspectNeedsImage(t *testing.T) {
	if _, err := Inspect(t.Context(), ""); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
	if _, err := Recover(t.Context(), ""); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
}

func TestDecodeRBDFilesystem(t *testing.T) {
	raw := `{"status": "ok", "boot": "b", "resources": [{"id": "z", "kind": "krbd", "outcome": "retained", "native": {"id": "1", "client_id": "client9", "major": 252, "minor": 16}, "mount": {"point": "/run/p", "dev": "252:16", "fstype": "ext4", "source": "/dev/rbd1", "uuid": "u"}, "holders": [{"pid": 7}]},
{"id": "w", "kind": "krbd", "outcome": "orphaned", "native": {"id": "2"}, "mount": {}}]}`
	inventory, err := decode(kernelowner.Reply{Status: kernelowner.StatusOK, Raw: []byte(raw)})
	if err != nil {
		t.Fatal(err)
	}
	r := inventory.Resources[0]
	if r.RBD == nil || r.RBD.Major != 252 || r.Mount == nil || r.Mount.Device != "252:16" || r.Mount.Type != "ext4" || r.Mount.UUID != "u" || r.CephFS != nil {
		t.Fatalf("%+v", r)
	}
	if plain := inventory.Resources[1]; plain.Mount != nil || plain.RBD == nil {
		t.Fatalf("a mapping without a filesystem: %+v", plain)
	}
}
