package config_test

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	fsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/testcontainers/testcontainers-go"
)

func TestExecutionOptions(t *testing.T) {
	for _, tc := range []struct {
		settings string
		other    ceph.Option
	}{
		{`"Network":{"HostNetwork":true,"HostAddress":"127.0.0.1"}`, ceph.WithHostNetwork()},
		{`"StartupTimeout":"4m"`, ceph.WithStartupTimeout(4 * time.Minute)},
		{`"ManagerPorts":[8443]`, ceph.WithManagerPorts(8443)},
		{`"Images":{"Set":{"All":"` + image + `"}}`, ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{All: image}))},
		{`"Images":{"CephFS":"` + image + `","RGW":"` + image + `"}`, ceph.WithImageOptions(ceph.ImageOptions{}.WithRGWImage(image))},
		{`"ClockHelperImage":"` + image + `","ClockMonitors":["a"]`, ceph.WithClockConfig(ceph.ClockConfig{}.WithHelperImage(image))},
	} {
		doc := option(t, tc.settings)
		request(t, context.Canceled, doc)
		request(t, ceph.ErrInvalidRequest, tc.other, doc)
		request(t, ceph.ErrInvalidRequest, doc, tc.other)
	}
	request(t, context.Canceled, ceph.WithStartupTimeout(time.Minute), ceph.WithStartupTimeout(time.Second), ceph.WithHostNetwork(), ceph.WithHostNetwork())
	request(t, ceph.ErrInvalidRequest, option(t, `"Images":{"Set":{"All":"example.org/other:1"}}`))
	request(t, ceph.ErrInvalidRequest, option(t, `"Network":{"HostAddress":"127.0.0.1"}`))
	request(t, ceph.ErrInvalidRequest, option(t, `"ManagerPorts":[]`))
	request(t, ceph.ErrInvalidRequest, option(t, `"ConfigFiles":[{"Text":"[global]\nfsid = forbidden\n"}]`))
	request(t, ceph.ErrInvalidRequest, option(t, `"RGW":[{"Realm":"-invalid"}]`))
}

func TestNamedInputs(t *testing.T) {
	for format, input := range clusterInputs(`"ConfigFiles":[{"Ref":"base"},{"Text":"[osd]\nosd_max_pg_per_osd_hard_ratio = 7\n"}],"Customizers":["second","first"]`, `"ConfigFile":[{"Ref":"base"},{"Text":"[osd]\nosd_max_pg_per_osd_hard_ratio = 7\n"}],"Customizers":["second","first"]`) {
		t.Run(format, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ceph.conf")
			var calls string
			record := func(value string) testcontainers.CustomizeRequestOption {
				return func(*testcontainers.GenericContainerRequest) error { calls += value; return nil }
			}
			b := config.Bindings{ConfigFiles: map[string]string{"base": path}, Customizers: map[string]testcontainers.ContainerCustomizer{"first": record("a"), "second": record("b")}}
			doc, err := config.Decode([]byte(input), b)
			if err != nil {
				t.Fatal(err)
			}
			clear(b.ConfigFiles)
			clear(b.Customizers)
			request(t, ceph.ErrInvalidRequest, doc)
			if err := os.WriteFile(path, []byte("[osd]\nosd_max_pg_per_osd_hard_ratio = 6\n"), 0600); err != nil {
				t.Fatal(err)
			}
			request(t, context.Canceled, doc)
			if calls != "" {
				t.Fatal("early callback")
			}
			if err := doc.Customize(&testcontainers.GenericContainerRequest{}); err != nil || calls != "ba" {
				t.Fatal(calls, err)
			}
		})
	}
}

func TestGatewayBinding(t *testing.T) {
	for format, input := range clusterInputs(`"RGW":[{"Realm":"r","Zonegroup":"g","Zone":"z","TLS":"listener","SkipUserCreation":true}]`, `"RGW":{"Gateways":[{"Realm":"r","Zonegroup":"g","Zone":"z","TLS":"listener","SkipUserCreation":true}]}`) {
		t.Run(format, func(t *testing.T) {
			server := httptest.NewTLSServer(nil)
			defer server.Close()
			pair := server.TLS.Certificates[0]
			key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
			if err != nil {
				t.Fatal(err)
			}
			tls := rgw.TLSConfig{CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pair.Certificate[0]}), PrivateKeyPEM: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})}
			doc, err := config.Decode([]byte(input), config.Bindings{TLS: map[string]rgw.TLSConfig{"listener": tls}})
			if err != nil {
				t.Fatal(err)
			}
			clear(tls.CertificatePEM)
			clear(tls.PrivateKeyPEM)
			request(t, context.Canceled, doc)
			request(t, context.Canceled, doc)
		})
	}
}

func TestMissingInputs(t *testing.T) {
	for _, bad := range []string{`"ConfigFiles":[{"Ref":"sensitive"}]`, `"ConfigFiles":[{"Ref":"a","Text":"b"}]`, `"Customizers":["sensitive"]`, `"RGW":[{"TLS":"sensitive"}]`, `"StartupTimeout":"0s"`, `"Network":{"HostNetwork":false}`} {
		if _, err := config.Decode([]byte(`{"Version":1,` + bad + `}`)); !errors.Is(err, ceph.ErrInvalidRequest) || strings.Contains(err.Error(), "sensitive") {
			t.Fatalf("unsafe or missing error: %v", err)
		}
	}
}

func TestNestedDocument(t *testing.T) {
	inner := option(t, `"OSDs":{"None":true},"RBD":[]`)
	request(t, ceph.ErrInvalidRequest, inner)
	host := ceph.WithHostNetwork()
	realm := multisite.WithConfig(multisite.Config{})
	fs := fsmirror.WithConfig(fsmirror.Config{})
	rbd := rbdmirror.WithConfig(rbdmirror.Config{DaemonCount: 2})
	mount := kernelmount.WithConfig(kernelmount.Config{})
	device := krbd.WithConfig(krbd.Config{})
	fault := blockio.WithConfig(blockio.Config{})
	for _, opt := range []testcontainers.ContainerCustomizer{
		inner, host, &host, realm, &realm, fs, &fs, rbd, &rbd,
		mount, &mount, device, &device, fault, &fault,
	} {
		b := config.Bindings{Customizers: map[string]testcontainers.ContainerCustomizer{
			"raw": testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error {
				t.Fatal("Decode invoked a callback")
				return nil
			}),
			"sensitive": opt,
		}}
		got, err := config.Decode([]byte(`{"Version":1,"Customizers":["sensitive"]}`), b)
		if got != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$.Customizers[0]") || strings.Contains(err.Error(), "sensitive") {
			t.Errorf("binding %T: %v", opt, err)
		}
		got, err = config.Decode([]byte(clusterInputs(`"Customizers":["raw","sensitive"]`)["json"]), b)
		if got != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$.Cluster.Customizers[1]") || strings.Contains(err.Error(), "sensitive") {
			t.Errorf("envelope binding %T: %v", opt, err)
		}
		got, err = config.Decode([]byte(`{"Version":1,"Customizers":["raw","sensitive"]}`), b)
		if got != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$.Customizers[1]") || strings.Contains(err.Error(), "sensitive") {
			t.Errorf("binding %T: %v", opt, err)
		}
	}
}

func clusterInputs(fields string, current ...string) map[string]string {
	settings := fields
	if len(current) > 0 {
		settings = current[0]
	}
	return map[string]string{
		"legacy": `{"Version":1,` + fields + `}`,
		"json":   `{"cephtestcontainers":"v1","Cluster":{` + settings + `}}`,
		"yaml":   "cephtestcontainers: v1\nCluster: {" + settings + "}",
	}
}

func TestFormatOwnership(t *testing.T) {
	for format, input := range clusterInputs(`"OSDs":{"Count":2}`, `"OSDCount":2`) {
		t.Run(format, func(t *testing.T) {
			doc, err := config.Decode([]byte(input))
			if err != nil {
				t.Fatal(err)
			}
			other := ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2))
			request(t, context.Canceled, doc)
			request(t, ceph.ErrInvalidRequest, doc, other)
			request(t, ceph.ErrInvalidRequest, other, doc)
		})
	}
}
