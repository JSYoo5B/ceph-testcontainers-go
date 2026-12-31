// Package lockcookie recognizes the cookie encoding used by librbd's managed lock.
package lockcookie

import (
	"strconv"
	"strings"
)

// Valid reports whether id encodes a watch handle. An advisory ID can use the same encoding.
func Valid(id string) bool {
	_, ok := Parse(id)
	return ok
}

// Parse returns the watch cookie that id encodes, and false for any other
// spelling, zero included. It does not tell a managed lock from an advisory
// one: check the lock's managed classification first.
func Parse(id string) (uint64, bool) {
	suffix, ok := strings.CutPrefix(id, "auto ")
	cookie, err := strconv.ParseUint(suffix, 10, 64)
	if !ok || err != nil || cookie == 0 || strconv.FormatUint(cookie, 10) != suffix {
		return 0, false
	}
	return cookie, true
}
