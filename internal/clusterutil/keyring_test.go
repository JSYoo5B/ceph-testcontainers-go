package clusterutil

import (
	"slices"
	"testing"
)

func TestKeyringKeysReadsOneSectionWithEitherHeaderSpacing(t *testing.T) {
	keyring := []byte("[client.admin]\n\tkey = ADMIN\n[ osd.0 ]\n\tkey = FIRST \ncaps mon = \"allow profile osd\"\nkey=SECOND\n[osd.1]\nkey = OTHER\n")
	got := KeyringKeys(keyring, "osd.0")
	if !slices.Equal(got, []KeyringKeyLine{{Value: "FIRST", Line: 3}, {Value: "SECOND", Line: 5}}) {
		t.Fatalf("osd.0 keys = %+v", got)
	}
	if key := KeyringKey(keyring, "osd.0"); key != "FIRST" {
		t.Fatalf("KeyringKey = %q", key)
	}
	if key := KeyringKey(keyring, "client.admin"); key != "ADMIN" {
		t.Fatalf("client.admin key = %q", key)
	}
	if keys := KeyringKeys(keyring, "osd.2"); keys != nil {
		t.Fatalf("a missing section has keys %+v", keys)
	}
}
