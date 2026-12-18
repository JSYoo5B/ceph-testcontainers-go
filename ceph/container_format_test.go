package ceph

import (
	"fmt"
	"strings"
	"testing"
)

func TestContainerFormatPrintsNoCredentials(t *testing.T) {
	const keyring = "[client.admin]\n\tkey = AQBADMIN==\n"
	c := &Container{}
	c.bootstrap.recordKeyring([]byte(keyring))
	c.ledger.authRecords.keys = map[string]string{"client.app": "AQBCLIENT=="}
	c.ledger.authRecords.secrets = map[string]bool{"AQBSECRET==": true}
	embedding := struct{ *Container }{c}
	field := struct{ Cluster *Container }{c}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d", "%c", "%t"} {
		if got := fmt.Sprintf(verb, c); got != "Ceph cluster" {
			t.Errorf("%s printed %q", verb, got)
		}
		for _, v := range []any{embedding, &embedding, field} {
			got := fmt.Sprintf(verb, v)
			// "AQB" as text, as %d byte values and as %x hex digits.
			if strings.Contains(got, "AQB") || strings.Contains(got, "65 81 66") || strings.Contains(got, "415142") {
				t.Errorf("%T %s printed credential bytes: %q", v, verb, got)
			}
		}
	}
}
