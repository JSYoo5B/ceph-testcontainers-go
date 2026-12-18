package kernelclient

import (
	"encoding/json"
	"errors"
	"strings"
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
				unresolved.Resources[0].RBDMapping == nil || unresolved.Resources[0].RBDMapping.ClientID != "client1" {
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
	if inventory.Boot != "b" || r.Outcome != OutcomeRetained || r.CephFSMount == nil || r.CephFSMount.SuperblockDevice != "0:105" || r.RBDMapping != nil || r.Holders[0].ContainerID != "abc" {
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
	if r.RBDMapping == nil || r.RBDMapping.Major != 252 || r.RBDMount == nil || r.RBDMount.Device != "252:16" || r.RBDMount.Type != "ext4" || r.RBDMount.UUID != "u" || r.CephFSMount != nil {
		t.Fatalf("%+v", r)
	}
	if plain := inventory.Resources[1]; plain.RBDMount != nil || plain.RBDMapping == nil {
		t.Fatalf("a mapping without a filesystem: %+v", plain)
	}
}

func TestUnresolvedErrorGroupsHoldersByRecord(t *testing.T) {
	err := &UnresolvedError{Op: "release", Resources: []Resource{
		{Kind: KindCephFSMount, ID: "a", Outcome: OutcomeRetained, Detail: "busy", Holders: []Holder{
			{Namespace: "mnt:[1]", PID: 7, Command: "private", ContainerID: "abc", MountPoints: []string{"/data", "/line\nbreak"}},
			{Namespace: "mnt:[2]", PID: 8, MountPoints: []string{"/copy"}},
		}},
		{Kind: KindRBDMapping, ID: "b", Outcome: OutcomeRetained, Detail: "busy", Holders: []Holder{
			{Namespace: "mnt:[3]", PID: 9, ContainerID: "def", MountPoints: []string{"/data"}},
		}},
		{Kind: KindRBDMapping, ID: "c", Outcome: OutcomeAmbiguous, Detail: "unknown"},
	}}
	want := "release: unresolved kernel client resources: cephfs a retained (busy)" +
		` holder(namespace="mnt:[1]" pid=7 container="abc" mounts=["/data" "/line\nbreak"])` +
		` holder(namespace="mnt:[2]" pid=8 container="" mounts=["/copy"])` +
		`; krbd b retained (busy) holder(namespace="mnt:[3]" pid=9 container="def" mounts=["/data"])` +
		"; krbd c ambiguous (unknown); run kernelclient.Recover after the owners are gone"
	if got := err.Error(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestInventoryJSON(t *testing.T) {
	inv, err := decode(kernelowner.Reply{Raw: []byte(`{"boot":"b","resources":[{"kind":"krbd","outcome":"owned","mount_phase":"confirmed","spec":{"fsid":"cluster","user":"client"},` +
		`"native":{"id":"3","pool_ns":"ns","name":"image","current_snap":"-","size":64},"mount":{"point":"/data","dev":"252:0","fstype":"ext4"},` +
		`"holders":[{"pid":7,"container":"abc","points":["/x"]}]},{"kind":"cephfs","native":{"mount_id":"4","point":"/m","dev":"0:5","fstype":"ceph"}}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(inv)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"boot":"b"`, `"resources":[`, `"outcome":"owned"`, `"request":{"cluster_fsid":"cluster","client":"client"`,
		`"rbd_mapping":{"device":"3"`, `"namespace":"ns","image":"image"`, `"snapshot":"-"`, `"size_bytes":64`,
		`"rbd_mount":{"mount_point":"/data","mount_id":"","device":"252:0","type":"ext4"`, `"rbd_mount_phase":"confirmed"`,
		`"holders":[{"namespace":"","pid":7,"command":"","container_id":"abc","mount_points":["/x"]}]`,
		`"cephfs_mount":{"mount_point":"/m","mount_id":"4","superblock_device":"0:5","type":"ceph"`} {
		if !strings.Contains(string(data), key) {
			t.Errorf("missing %s in %s", key, data)
		}
	}
	for _, wire := range []string{`"spec"`, `"user"`, `"fsid"`, `"pool_ns"`, `"current_snap"`, `"points"`, `"fstype"`, `"Boot"`, `"Resources"`} {
		if strings.Contains(string(data), wire) {
			t.Errorf("the owner key %s leaks into %s", wire, data)
		}
	}
}

// TestUndecodableIdentityIsInaccessible makes a resource whose native or
// mount identity is present and does not decode inaccessible, rather than a
// resource without an identity under the outcome the owner reported.
func TestUndecodableIdentityIsInaccessible(t *testing.T) {
	inv, err := decode(kernelowner.Reply{Raw: []byte(`{"boot":"b","resources":[` +
		`{"id":"a","kind":"krbd","outcome":"orphaned","native":{"id":"3","major":"252"}},` +
		`{"id":"b","kind":"krbd","outcome":"released","native":{"id":"4"},"mount":{"point":7}},` +
		`{"id":"c","kind":"cephfs","outcome":"orphaned","native":["point"]},` +
		`{"id":"d","kind":"krbd","outcome":"released","native":{},"mount":null}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inv.Resources[:3] {
		if r.Outcome != OutcomeInaccessible || !strings.Contains(r.Detail, "does not decode") || !r.Outcome.Unresolved() {
			t.Errorf("%s: %s (%s)", r.ID, r.Outcome, r.Detail)
		}
	}
	if r := inv.Resources[3]; r.Outcome != OutcomeReleased || r.RBDMapping != nil || r.RBDMount != nil {
		t.Errorf("an empty identity: %+v", r)
	}
}
