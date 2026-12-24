package config

import (
	"fmt"
	"reflect"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	fsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/testcontainers/testcontainers-go"
)

// Bindings supplies inputs by literal reference name. Decode copies TLS material
// and resolves paths and customizer identities immediately. The caller owns
// the referenced files and callback state for the lifetime of every Run.
type Bindings struct {
	ConfigFiles map[string]string
	TLS         map[string]rgw.TLSConfig
	Customizers map[string]testcontainers.ContainerCustomizer
}

func (d document) execution(root string, opts []ceph.Option, b Bindings) (testcontainers.ContainerCustomizer, error) {
	var images ceph.ImageOptions
	if v := d.Images.Set; v != nil {
		images = images.WithImageSet(*v)
	}
	if v := d.Images.CephFS; v != nil {
		images = images.WithCephFSImage(*v)
	}
	if v := d.Images.RGW; v != nil {
		images = images.WithRGWImage(*v)
	}
	opts = append(opts, ceph.WithImageOptions(images))
	if v := d.StartupTimeout; v != nil {
		timeout, err := time.ParseDuration(*v)
		if err != nil || timeout <= 0 {
			return nil, fmt.Errorf("%s.StartupTimeout: expected positive duration", root)
		}
		opts = append(opts, ceph.WithStartupTimeout(timeout))
	}
	if v := d.Network.HostNetwork; v != nil {
		if !*v {
			return nil, fmt.Errorf("%s: expected true", setting(root, "Network.HostNetwork", "HostNetwork"))
		}
		opts = append(opts, ceph.WithHostNetwork())
	}
	if d.ManagerPorts != nil {
		opts = append(opts, ceph.WithManagerPorts(d.ManagerPorts...))
	}
	for i, f := range d.ConfigFiles {
		if (f.Ref == nil) == (f.Text == nil) {
			return nil, fmt.Errorf("%s[%d]: choose Ref or Text", setting(root, "ConfigFiles", "ConfigFile"), i)
		}
		if f.Text != nil {
			opts = append(opts, servicehook.UserConfig(*f.Text))
			continue
		}
		path := b.ConfigFiles[*f.Ref]
		if *f.Ref == "" || path == "" {
			return nil, fmt.Errorf("%s[%d].Ref: missing binding", setting(root, "ConfigFiles", "ConfigFile"), i)
		}
		opts = append(opts, ceph.WithConfigFile(path))
	}
	var raw []testcontainers.ContainerCustomizer
	for i, name := range d.Customizers {
		c := b.Customizers[name]
		if name == "" || c == nil {
			return nil, fmt.Errorf("%s.Customizers[%d]: missing binding", root, i)
		}
		v := reflect.ValueOf(c)
		if (v.Kind() == reflect.Func || v.Kind() == reflect.Pointer) && v.IsNil() {
			return nil, fmt.Errorf("%s.Customizers[%d]: nil binding", root, i)
		}
		// Fixture options need their owning Run to apply settings. Their
		// Customize methods alone cannot configure the first MON.
		switch c.(type) {
		case ceph.Option, *ceph.Option, multisite.Option, *multisite.Option,
			fsmirror.Option, *fsmirror.Option, rbdmirror.Option, *rbdmirror.Option,
			kernelmount.Option, *kernelmount.Option, krbd.Option, *krbd.Option,
			blockio.Option, *blockio.Option:
			return nil, fmt.Errorf("%s.Customizers[%d]: expected a container customizer", root, i)
		}
		raw = append(raw, c)
	}
	return servicehook.Topology(root, opts, raw)
}
