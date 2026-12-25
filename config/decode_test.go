package config

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func example(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("examples/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDocuments(t *testing.T) {
	for _, name := range []string{"minimal", "hosts", "quorum", "volumes"} {
		d, _, err := parse(example(t, name))
		if err != nil {
			t.Fatal(err)
		}
		switch name {
		case "minimal":
			if d.OSDs != nil || d.Managers != nil || d.Monitors != nil || d.RBD != nil {
				t.Fatal(d)
			}
		case "hosts":
			if *d.Monitors != 3 || d.OSDs.Layout[1].Host != "h2" || d.PoolDefaults.Replicas != 3 || d.PoolDefaults.MinSize != 2 || d.Pools[0].FailureDomain != "host" {
				t.Fatal(d)
			}
		case "quorum":
			if !*d.Managers.None || !*d.OSDs.None {
				t.Fatal(d)
			}
		case "volumes":
			if d.RBD[0].Name != "volumes" {
				t.Fatal(d)
			}
		}
	}
	b := []byte(`{"Version":1,"Pools":[],"RBD":[],"OSDs":{"Layout":[{"Host":"a"},{"Host":"b"},{"Host":"c"}]},"CephFS":[{"AdditionalDataPools":[{"Name":"archive","ErasureCode":{"K":2,"M":1,"AllowOverwrites":true}}]}],"RGW":[{"SkipUserCreation":true}]}`)
	opt, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	// Run resolves all service and pool options before checking cancellation.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ceph.Run(ctx, "unused", opt); !errors.Is(err, context.Canceled) {
		t.Fatalf("sample rejected during option resolution: %v", err)
	}
	a, _, err := parse(b)
	if err != nil {
		t.Fatal(err)
	}
	a.OSDs.Layout[0].Host = "b"
	a.CephFS[0].AdditionalDataPools[0].ErasureCode.K = 9
	d, _, err := parse(b)
	clear(b)
	if err != nil || d.OSDs.Layout[0].Host != "a" || d.CephFS[0].AdditionalDataPools[0].ErasureCode.K != 2 || !d.RGW[0].SkipUserCreation || d.Pools == nil || d.RBD == nil {
		t.Fatal(d, err)
	}
}

func TestRejected(t *testing.T) {
	for input, path := range map[string]string{
		`{"Version":2,"Future":true}`:          "$.Version",
		`{"Future":{"Version":1},"Version":2}`: "$.Version",
		`{"Version":1,"V\u0065rsion":2}`:       "duplicate",
		`{"Version":2,"Version":1}`:            "duplicate",
		`{}`:                                   "$.cephtestcontainers", `{"Version":2}`: "Version", `{"Version":1}{}`: "trailing", `{"Version":1}x`: "trailing",
		`{"Version":1,"version":1}`: "unknown", `{"Version":1,"OSDs":{"Layout":[{},{"Host":"private","H\u006fst":"x"}]}}`: "Layout[1].Host",
		`{"Version":1,"OSDs":{"Layout":[{},{"private":true}]}}`:        "Layout[1]",
		`{"Version":1,"Auth":{"MonTicketTTL":"private"}}`:              "MonTicketTTL",
		`{"Version":1,"OSDStorage":{"BlockSize":9223372036854775808}}`: "BlockSize",
		`{"Version":1,"Monitors":"3"}`:                                 "Monitors", `{"Version":1,"Monitors":1e2}`: "Monitors",
		`{"Version":1,"Managers":{"None":false}}`: "Managers",
		`{"Version":1,"OSDs":null}`:               "OSDs", `{"Version":1,"OSDs":{}}`: "OSDs",
		`{"Version":1,"OSDs":{"Count":0}}`: "OSDs", `{"Version":1,"OSDs":{"Layout":[]}}`: "OSDs",
		`{"Version":1,"OSDs":{"Count":1,"Layout":[{}]}}`: "OSDs",
		`{"Version":1,"RGW":[]}`:                         "RGW", `{"Version":1,"CephFS":[]}`: "CephFS",
		`{"Version":1,"Network":{"MessengerPolicy":{"Monitors":[]}}}`: "MessengerPolicy",
	} {
		if _, err := Decode([]byte(input)); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "private") {
			t.Errorf("%s: %v", input, err)
		}
	}
}
