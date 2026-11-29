// Package resourcename holds the one checker of the pool, namespace and image
// names that the rbd and rbd/mirror packages pass to the RBD CLI. Each public
// entry point keeps the rule it published; the rules differ only in the Form
// it selects.
package resourcename

import (
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// Form selects how much of the RBD CLI's argument syntax a name may carry.
// Every form refuses an empty name, a leading '-' (option syntax) and NUL, CR
// or LF; each later form also refuses what the earlier one does.
type Form int

const (
	// Spec is an image spec as the rbd CLI parses it, such as
	// pool/namespace/image@snapshot. It is the rule of the backup functions.
	Spec Form = iota
	// Name is a bare image name: no pool, namespace or snapshot separator
	// ('/', '@'), no tab and no leading or trailing white space. It is the
	// rule of the rbd/mirror image operations and of rbd/expect.MirrorImage.
	Name
	// Portable is a name of letters, digits, underscores, dots and dashes,
	// not starting with a dot or dash, of at most 128 bytes. It is the rule
	// of the standalone pool, namespace and image operations of rbd.
	Portable
)

// Valid reports whether name is acceptable in form.
func Valid(name string, form Form) bool {
	if name == "" || name[0] == '-' || strings.ContainsAny(name, "\x00\r\n") {
		return false
	}
	switch form {
	case Spec:
		return true
	case Name:
		return strings.TrimSpace(name) == name && !strings.ContainsAny(name, "/@\t")
	default:
		return len(name) <= 128 && naming.PoolResource.MatchString(name)
	}
}

// Check reports whether name is acceptable as an RBD resource of the given
// kind ("pool", "namespace" or "image") in the Portable form. The error
// carries only the message; the caller wraps it as an invalid request.
func Check(kind, name string) error {
	if !Valid(name, Portable) {
		return fmt.Errorf("RBD %s name must use letters, digits, underscores, dots or dashes and cannot start with a dot or dash", kind)
	}
	return nil
}
