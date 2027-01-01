package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/account"
)

func TestAccountRefusalNamesTheCreatingGateway(t *testing.T) {
	for _, test := range []struct {
		name, gateway, target string
		account               *account.Account
		accepted              bool
	}{
		{name: "default gateway", gateway: "default", target: "gateway default", accepted: true},
		{name: "named gateway", gateway: "plain-sibling", target: "gateway plain-sibling", accepted: true},
		{name: "generated name", gateway: "rgw-primary-1a2b3c", target: "gateway rgw-primary-1a2b3c", accepted: true},
		{name: "sibling", gateway: "plain-sibling", target: "gateway tls-replace"},
		{name: "default instead of named", gateway: "identities", target: "gateway default"},
		{name: "cluster", gateway: "identities", target: "cluster"},
		{name: "handle returned", gateway: "identities", target: "gateway identities", account: &account.Account{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := checkAccountRefusal(&ceph.OperationError{Target: test.target}, &rgw.Gateway{DaemonName: test.gateway}, test.account)
			if (err == nil) != test.accepted {
				t.Fatalf("checkAccountRefusal = %v, want accepted=%t", err, test.accepted)
			}
		})
	}
}
