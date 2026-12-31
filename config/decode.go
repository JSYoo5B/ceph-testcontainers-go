// Package config decodes JSON and YAML fixture configuration for cluster, RGW multisite and mirror Run calls.
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Pointers distinguish omitted setters from explicitly supplied zero values.
// Plain service and pool values have the same ownership boundary as in Go.
type document struct {
	Version int
	Images  struct {
		Set         *ceph.ImageSet
		CephFS, RGW *string
	}
	StartupTimeout   *string
	ManagerPorts     []int
	ConfigFiles      []struct{ Text, Ref *string }
	Customizers      []string
	ClockHelperImage *string
	Monitors         *int
	Managers         *managers
	OSDs             *osds
	DefaultCRUSHRoot *string
	PoolDefaults     *struct{ Replicas, MinSize int }
	Pools            []ceph.PoolConfig
	OSDStorage       storage
	MonitorStorage   struct {
		Volume          *bool
		FilesystemLimit *int64
	}
	Network network
	Zones   struct {
		HelperImage                       *string
		Names                             []string
		Monitors, Managers, MDS, Gateways []ceph.DaemonZone
		QuorumZone                        *string
	}
	ClockMonitors []string
	Auth          *auth
	RBD           []ceph.PoolConfig
	CephFS        []cephfs.Config
	RGW           []gateway
}

// Settings that only the envelope can express stay out of document. Its
// exported fields are exactly the keys a legacy file may use.
type clusterInput struct {
	document
	stretchMode *string
}

type gateway struct {
	Name, Realm, Zonegroup, Zone, Region string
	TLS                                  *string
	SkipUserCreation                     bool
}
type managers struct {
	Count *int
	None  *bool
}
type osds struct {
	Count  *int
	None   *bool
	Layout []ceph.OSDConfig
}
type storage struct {
	BlockSize, InMemory, FilesystemLimit *int64
	Volume                               *bool
	ObjectStore                          *ceph.OSDObjectStore
	StartupBenchmark                     *ceph.OSDBenchmarkPolicy
}
type network struct {
	HostNetwork                  *bool
	HostAddress                  *string
	AddressFamily, MessengerMode *string
	SeparateClusterNetwork       *bool
	MessengerPolicy              *ceph.MessengerPolicy
}
type auth struct {
	KeyType, ServiceCipher, PreferredCipher ceph.CephxCipher
	AllowedCiphers                          []ceph.CephxCipher
	MonTicketTTL, ServiceTicketTTL          *string
}

// Read tokens before binding so escaped duplicate keys, null and case
// variants cannot disappear. Only schema names ever enter diagnostics.
func parse(data []byte) (clusterInput, string, error) {
	d, root, err := read[clusterInput](data)
	if err != nil {
		return d, "", err
	}
	return d, root, d.validate(root)
}

func read[T any](data []byte) (T, string, error) {
	var d T
	if !utf8.Valid(data) {
		return d, "", fmt.Errorf("$: invalid UTF-8")
	}
	b, err := payload(data, kindOf(d), reflect.TypeFor[T]())
	if err != nil {
		return d, "", err
	}
	// Bind the exact wire type before normalizing either format. This keeps
	// duplicate detection and source offsets independent of the Go options.
	if cluster, ok := any(&d).(*clusterInput); ok && b.path == "$" {
		err = b.decode(&cluster.document)
		return d, b.path, err
	}
	if b.path != "$" {
		switch dst := any(&d).(type) {
		case *clusterInput:
			var settings clusterSettings
			if err = b.decode(&settings); err == nil {
				err = settings.apply(dst)
			}
			return d, b.path, err
		case *realm:
			var settings multisiteSettings
			if err = b.decode(&settings); err == nil {
				b.path, err = settings.apply(dst)
			}
			return d, b.path, err
		}
	}
	return d, b.path, b.decode(&d)
}

func (b body) decode(target any) error {
	dec := sourceDecoder{json.NewDecoder(bytes.NewReader(b.data)), b.base}
	dec.UseNumber()
	if err := check(dec, reflect.TypeOf(target).Elem(), b.path); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("$: trailing data")
	}
	if json.Unmarshal(b.data, target) != nil {
		return fmt.Errorf("$: invalid document")
	}
	return nil
}

func check(dec sourceDecoder, t reflect.Type, path string) error {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	v, err := dec.Token()
	if err != nil || v == nil {
		return fmt.Errorf("%s: expected non-null value%s", path, dec.location())
	}
	switch t.Kind() {
	case reflect.Struct:
		if v != json.Delim('{') {
			return fmt.Errorf("%s: expected object", path)
		}
		seen := map[string]bool{}
		for dec.More() {
			k, err := dec.Token()
			name, ok := k.(string)
			if err != nil || !ok {
				return fmt.Errorf("%s: invalid key", path)
			}
			// Only a legacy root can retain its already checked editor hint.
			if path == "$" && name == "$schema" {
				if _, err := dec.Token(); err != nil {
					return fmt.Errorf("$.$schema: invalid hint")
				}
				continue
			}
			f, ok := t.FieldByName(name)
			if !ok || !f.IsExported() || (path != "$" && name == "Version") {
				return fmt.Errorf("%s: unknown field%s", path, dec.location())
			}
			if seen[name] {
				return fmt.Errorf("%s.%s: duplicate field", path, name)
			}
			seen[name] = true
			if err := check(dec, f.Type, path+"."+name); err != nil {
				return err
			}
		}
	case reflect.Slice:
		if v != json.Delim('[') {
			return fmt.Errorf("%s: expected array", path)
		}
		for i := 0; dec.More(); i++ {
			if err := check(dec, t.Elem(), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	case reflect.String:
		if _, ok := v.(string); !ok {
			return fmt.Errorf("%s: expected string", path)
		}
		return nil
	case reflect.Bool:
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("%s: expected boolean", path)
		}
		return nil
	case reflect.Int, reflect.Int64:
		n, _ := v.(json.Number)
		if _, err := strconv.ParseUint(string(n), 10, t.Bits()-1); err != nil {
			return fmt.Errorf("%s: expected nonnegative integer in range", path)
		}
		return nil
	default:
		return fmt.Errorf("%s: unsupported field type", path)
	}
	if _, err := dec.Token(); err != nil {
		return fmt.Errorf("%s: incomplete value", path)
	}
	return nil
}

func (d document) validate(root string) error {
	if d.Monitors != nil && *d.Monitors == 0 {
		return fmt.Errorf("%s: expected positive count", setting(root, "Monitors", "MonitorCount"))
	}
	if m := d.Managers; m != nil && !choice(m.Count, m.None, nil) {
		if root != "$" {
			return fmt.Errorf("%s: choose a positive ManagerCount or NoInitialManagers true", root)
		}
		return fmt.Errorf("$.Managers: choose positive Count or None true")
	}
	if o := d.OSDs; o != nil && !choice(o.Count, o.None, o.Layout) {
		if root != "$" {
			return fmt.Errorf("%s: choose a positive OSDCount, NoInitialOSDs true or nonempty InitialOSDs", root)
		}
		return fmt.Errorf("$.OSDs: choose positive Count, None true or nonempty Layout")
	}
	if p := d.PoolDefaults; p != nil && (p.MinSize < 1 || p.MinSize > p.Replicas || p.Replicas > 10) {
		return fmt.Errorf("%s.PoolDefaults: require 1 <= MinSize <= Replicas <= 10", root)
	}
	if d.CephFS != nil && len(d.CephFS) == 0 {
		return fmt.Errorf("%s.CephFS: expected nonempty list", root)
	}
	if d.RGW != nil && len(d.RGW) == 0 {
		return fmt.Errorf("%s.RGW: expected nonempty list", root)
	}
	if p := d.Network.MessengerPolicy; p != nil {
		for _, l := range [][]ceph.MessengerConnectionMode{p.Monitors, p.Managers, p.OSDs} {
			if l != nil && len(l) == 0 {
				return fmt.Errorf("%s.MessengerPolicy: empty mode list", setting(root, "Network", "NetworkConfig"))
			}
		}
	}
	if a := d.Auth; a != nil {
		for _, ttl := range []struct {
			name  string
			value *string
		}{{"MonTicketTTL", a.MonTicketTTL}, {"ServiceTicketTTL", a.ServiceTicketTTL}} {
			if ttl.value != nil {
				if v, err := time.ParseDuration(*ttl.value); err != nil || v < 0 {
					return fmt.Errorf("%s.%s: expected nonnegative duration", setting(root, "Auth", "AuthConfig"), ttl.name)
				}
			}
		}
	}
	return nil
}

func choice(count *int, none *bool, layout []ceph.OSDConfig) bool {
	if count != nil {
		return *count > 0 && none == nil && layout == nil
	}
	if none != nil {
		return *none && layout == nil
	}
	return len(layout) > 0
}
