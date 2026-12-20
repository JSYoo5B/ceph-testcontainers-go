// Package config decodes JSON fixture configuration for cluster, RGW multisite and mirror Run calls.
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
		HelperImage        *string
		Names              []string
		Monitors, Managers []ceph.DaemonZone
		QuorumZone         *string
	}
	ClockMonitors []string
	Auth          *auth
	RBD           []ceph.PoolConfig
	CephFS        []cephfs.Config
	RGW           []struct {
		Name, Realm, Zonegroup, Zone, Region string
		TLS                                  *string
		SkipUserCreation                     bool
	}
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
func parse(data []byte) (document, error) {
	d, err := read[document](data)
	if err != nil {
		return d, err
	}
	return d, d.validate()
}

func read[T any](data []byte) (T, error) {
	var d T
	if !utf8.Valid(data) {
		return d, fmt.Errorf("$: invalid UTF-8")
	}
	if err := checkVersion(data); err != nil {
		return d, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := check(dec, reflect.TypeFor[T](), "$"); err != nil {
		return d, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return d, fmt.Errorf("$: trailing data")
	}
	if json.Unmarshal(data, &d) != nil {
		return d, fmt.Errorf("$: invalid document")
	}
	return d, nil
}

// Inspect only the envelope before applying a version-specific schema.
// Keep the raw spelling of the value and compare decoded keys so neither
// case folding nor duplicate replacement can choose the version.
func checkVersion(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return fmt.Errorf("$: expected object")
	}
	var version, value json.RawMessage
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return fmt.Errorf("$: invalid key near byte %d", dec.InputOffset())
		}
		if err := dec.Decode(&value); err != nil {
			return fmt.Errorf("$: invalid value near byte %d", dec.InputOffset())
		}
		if key == "Version" {
			if version != nil {
				return fmt.Errorf("$.Version: duplicate field")
			}
			version, value = value, nil
		}
	}
	if _, err := dec.Token(); err != nil {
		return fmt.Errorf("$: incomplete object")
	}
	if string(version) != "1" {
		return fmt.Errorf("$.Version: require version 1")
	}
	return nil
}

func check(dec *json.Decoder, t reflect.Type, path string) error {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	v, err := dec.Token()
	if err != nil || v == nil {
		return fmt.Errorf("%s: expected non-null value near byte %d", path, dec.InputOffset())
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
			f, ok := t.FieldByName(name)
			if !ok || !f.IsExported() {
				return fmt.Errorf("%s: unknown field near byte %d", path, dec.InputOffset())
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

func (d document) validate() error {
	if d.Monitors != nil && *d.Monitors == 0 {
		return fmt.Errorf("$.Monitors: expected positive count")
	}
	if m := d.Managers; m != nil && !choice(m.Count, m.None, nil) {
		return fmt.Errorf("$.Managers: choose positive Count or None true")
	}
	if o := d.OSDs; o != nil && !choice(o.Count, o.None, o.Layout) {
		return fmt.Errorf("$.OSDs: choose positive Count, None true or nonempty Layout")
	}
	if p := d.PoolDefaults; p != nil && (p.MinSize < 1 || p.MinSize > p.Replicas || p.Replicas > 10) {
		return fmt.Errorf("$.PoolDefaults: require 1 <= MinSize <= Replicas <= 10")
	}
	if d.CephFS != nil && len(d.CephFS) == 0 {
		return fmt.Errorf("$.CephFS: expected nonempty list")
	}
	if d.RGW != nil && len(d.RGW) == 0 {
		return fmt.Errorf("$.RGW: expected nonempty list")
	}
	if p := d.Network.MessengerPolicy; p != nil {
		for _, l := range [][]ceph.MessengerConnectionMode{p.Monitors, p.Managers, p.OSDs} {
			if l != nil && len(l) == 0 {
				return fmt.Errorf("$.Network.MessengerPolicy: empty mode list")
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
					return fmt.Errorf("$.Auth.%s: expected nonnegative duration", ttl.name)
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
