// Package dirfrag checks sets of native CephFS directory fragments.
package dirfrag

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// maxBits is the number of hash bits that Ceph uses for fragments.
const maxBits = 24

// Partition returns the inode of a directory whose fragments, each a hex inode
// with an optional binary prefix such as "0x10000000000" or "10000000000.01*",
// cover its whole hash space exactly once. The prefixes may differ in length.
// Another inode, an invalid, repeated or overlapping fragment and an
// incomplete or empty set are errors.
func Partition(fragments []string) (uint64, error) {
	var inode, total uint64
	var prefixes []string
	for i, fragment := range fragments {
		number, bits, split := strings.Cut(fragment, ".")
		got, err := strconv.ParseUint(strings.TrimPrefix(number, "0x"), 16, 64)
		if err != nil || got == 0 {
			return 0, fmt.Errorf("invalid dirfrag %q", fragment)
		}
		if i == 0 {
			inode = got
		}
		if got != inode {
			return 0, fmt.Errorf("dirfrag %q does not match inode %x", fragment, inode)
		}
		if split {
			var ok bool
			bits, ok = strings.CutSuffix(bits, "*")
			if !ok || len(bits) == 0 || len(bits) > maxBits || strings.Trim(bits, "01") != "" {
				return 0, fmt.Errorf("invalid fragment %q", fragment)
			}
		}
		prefixes = append(prefixes, bits)
		total += 1 << (maxBits - len(bits))
	}
	slices.Sort(prefixes)
	for i := 1; i < len(prefixes); i++ {
		if strings.HasPrefix(prefixes[i], prefixes[i-1]) {
			return 0, errors.New("overlapping subtree fragments")
		}
	}
	if total != 1<<maxBits {
		return 0, errors.New("incomplete subtree fragment partition")
	}
	return inode, nil
}
