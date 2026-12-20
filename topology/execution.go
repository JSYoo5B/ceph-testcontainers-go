package topology

import (
	"fmt"
	"reflect"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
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

func (d document) execution(opts []ceph.Option, b Bindings) (testcontainers.ContainerCustomizer, error) {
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
			return nil, fmt.Errorf("$.StartupTimeout: expected positive duration")
		}
		opts = append(opts, ceph.WithStartupTimeout(timeout))
	}
	if v := d.Network.HostNetwork; v != nil {
		if !*v {
			return nil, fmt.Errorf("$.Network.HostNetwork: expected true")
		}
		opts = append(opts, ceph.WithHostNetwork())
	}
	if d.ManagerPorts != nil {
		opts = append(opts, ceph.WithManagerPorts(d.ManagerPorts...))
	}
	for i, f := range d.ConfigFiles {
		if (f.Ref == nil) == (f.Text == nil) {
			return nil, fmt.Errorf("$.ConfigFiles[%d]: choose Ref or Text", i)
		}
		if f.Text != nil {
			opts = append(opts, servicehook.UserConfig(*f.Text))
			continue
		}
		path := b.ConfigFiles[*f.Ref]
		if *f.Ref == "" || path == "" {
			return nil, fmt.Errorf("$.ConfigFiles[%d].Ref: missing binding", i)
		}
		opts = append(opts, ceph.WithConfigFile(path))
	}
	var raw []testcontainers.ContainerCustomizer
	for i, name := range d.Customizers {
		c := b.Customizers[name]
		if name == "" || c == nil {
			return nil, fmt.Errorf("$.Customizers[%d]: missing binding", i)
		}
		v := reflect.ValueOf(c)
		if (v.Kind() == reflect.Func || v.Kind() == reflect.Pointer) && v.IsNil() {
			return nil, fmt.Errorf("$.Customizers[%d]: nil binding", i)
		}
		if _, ok := c.(multisite.Option); ok {
			return nil, fmt.Errorf("$.Customizers[%d]: expected a container customizer", i)
		}
		raw = append(raw, c)
	}
	return servicehook.Topology(opts, raw)
}
