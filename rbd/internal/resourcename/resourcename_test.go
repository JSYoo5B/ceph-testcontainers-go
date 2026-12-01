package resourcename

import (
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

func TestCheckAcceptsAndRefusesTheSameNamesAsBeforeTheMove(t *testing.T) {
	for _, name := range []string{"a", "_", "0", "pool.1", "a-b", "A_b.c-d", strings.Repeat("a", 128)} {
		if err := Check("pool", name); err != nil {
			t.Errorf("%q refused: %v", name, err)
		}
	}
	for _, name := range []string{"", "-lead", ".lead", "with space", "a/b", "tab\t", "café", strings.Repeat("a", 129)} {
		err := Check("image", name)
		want := "RBD image name must use letters, digits, underscores, dots or dashes and cannot start with a dot or dash"
		if err == nil || err.Error() != want {
			t.Errorf("%q: error %v, want %q", name, err, want)
		}
	}
}

// The rules that each entry point published in v1.0.2, as they were written
// there, so that Valid is compared with the source it replaces.
var released = map[Form]func(string) bool{
	// rbd backup functions.
	Spec: func(image string) bool {
		return !(image == "" || strings.HasPrefix(image, "-") || strings.ContainsAny(image, "\x00\r\n"))
	},
	// rbd/mirror EnableImage, ImageStatus and the image watches, and
	// rbd/expect MirrorImage.
	Name: func(name string) bool {
		return !(name == "" || strings.TrimSpace(name) != name || strings.HasPrefix(name, "-") || strings.ContainsAny(name, "/@\x00\t\r\n"))
	},
	// rbd ImageClients, InitPool and the namespace operations.
	Portable: func(name string) bool {
		return !(len(name) > 128 || !naming.PoolResource.MatchString(name))
	},
}

// imageNameCases are the inputs on which the image rules are compared, with
// each form's verdict.
var imageNameCases = []struct {
	name                 string
	spec, bare, portable bool
}{
	{"disk", true, true, true},
	{"disk+1", true, true, false},
	{"my image", true, true, false},
	{"disk.1_a-b", true, true, true},
	{"café", true, true, false},
	{strings.Repeat("a", 128), true, true, true},
	{strings.Repeat("a", 129), true, true, false},
	{".hidden", true, true, false},
	{"pool/disk", true, false, false},
	{"pool/ns/disk@snap", true, false, false},
	{"disk@snap", true, false, false},
	{"tab\tdisk", true, false, false},
	{" disk", true, false, false},
	{"disk ", true, false, false},
	{"disk ", true, false, false},
	{"", false, false, false},
	{"-disk", false, false, false},
	{"--force", false, false, false},
	{"disk\x00", false, false, false},
	{"disk\n", false, false, false},
	{"disk\r", false, false, false},
}

func TestValidKeepsEachFormsReleasedVerdict(t *testing.T) {
	for _, c := range imageNameCases {
		for form, want := range map[Form]bool{Spec: c.spec, Name: c.bare, Portable: c.portable} {
			if got := Valid(c.name, form); got != want {
				t.Errorf("Valid(%q, %d) = %v, want %v", c.name, form, got, want)
			}
			if got := released[form](c.name); got != want {
				t.Errorf("released rule %d on %q = %v, want %v", form, c.name, got, want)
			}
		}
		if got := Check("image", c.name) == nil; got != c.portable {
			t.Errorf("Check(image, %q) admits %v, want %v", c.name, got, c.portable)
		}
	}
}
