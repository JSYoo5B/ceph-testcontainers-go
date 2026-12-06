package rbdcache

import (
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// ImageProbeScript is the image-only part of Script's inspect operation. It
// writes one boolean per requirement and changes no cache or socket path.
const ImageProbeScript = `    if python3 -c 'import ctypes; ctypes.CDLL(None).renameat2' 2>/dev/null; then echo rename=1
    else echo rename=0; fi
    if command -v flock >/dev/null 2>&1; then echo flock=1; else echo flock=0; fi
    if command -v ceph-immutable-object-cache >/dev/null 2>&1; then echo binary=1; else echo binary=0; fi
    dir=$(ceph-conf --show-config-value plugin_dir 2>/dev/null)
    if test -n "$dir" && test -f "$dir/librbd/libceph_librbd_parent_cache.so"; then echo plugin=1; else echo plugin=0; fi
`

// ImageProbeArgv runs the same image lookup as StartImmutableObjectCache.
func ImageProbeArgv() []string { return []string{"sh", "-c", ImageProbeScript} }

// ImageProbe records the image prerequisites of StartImmutableObjectCache.
type ImageProbe struct{ Rename, Flock, Binary, Plugin bool }

// ParseImageProbe accepts exactly the four booleans of ImageProbeScript.
func ParseImageProbe(raw []byte) (ImageProbe, error) {
	values := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		key, value, ok := strings.Cut(line, "=")
		switch key {
		case "rename", "flock", "binary", "plugin":
		default:
			return ImageProbe{}, errors.New("invalid immutable cache image probe report")
		}
		if !ok || (value != "0" && value != "1") {
			return ImageProbe{}, errors.New("invalid immutable cache image probe boolean")
		}
		if _, duplicate := values[key]; duplicate {
			return ImageProbe{}, errors.New("duplicate immutable cache image probe requirement")
		}
		values[key] = value == "1"
	}
	if len(values) != 4 {
		return ImageProbe{}, errors.New("incomplete immutable cache image probe report")
	}
	return ImageProbe{Rename: values["rename"], Flock: values["flock"], Binary: values["binary"], Plugin: values["plugin"]}, nil
}

// Check applies the operation's image refusal to one requirement.
func (p ImageProbe) Check(requirement string) error {
	var present bool
	var capability, reason string
	switch requirement {
	case "renameat2":
		present, capability, reason = p.Rename, "renameat2", "the immutable cache requires python3 with ctypes and libc renameat2"
	case "flock":
		present, capability, reason = p.Flock, "flock", "the immutable cache requires util-linux flock"
	case "binary":
		present, capability, reason = p.Binary, "ceph-immutable-object-cache", "the client container has no ceph-immutable-object-cache executable"
	case "plugin":
		present, capability, reason = p.Plugin, "librbd parent_cache plugin", "the client container has no librbd parent_cache plugin"
	default:
		return fmt.Errorf("unknown immutable cache image requirement %q", requirement)
	}
	if present {
		return nil
	}
	return &ceph.OperationError{Kind: ceph.ErrImageCapability, Capability: capability, Err: errors.New(reason)}
}

// Refusal returns the first missing image prerequisite, in operation order.
func (p ImageProbe) Refusal() error {
	for _, requirement := range []string{"renameat2", "flock", "binary", "plugin"} {
		if err := p.Check(requirement); err != nil {
			return err
		}
	}
	return nil
}
