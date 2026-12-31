// Package healthexpiry recognizes the expiry that Ceph reports for a stored
// health mute.
package healthexpiry

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

var absolute = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}[+-][0-9]{4}$`)
var early = regexp.MustCompile(`^(0|[1-9][0-9]{0,8})\.[0-9]{6}$`)

// Valid reports whether value is a native timestamp: an absolute time with a
// numeric offset, or seconds for an epoch below 315360000. An empty value,
// which stands for no expiry, is not one.
func Valid(value string) bool {
	if early.MatchString(value) {
		seconds, err := strconv.ParseUint(strings.SplitN(value, ".", 2)[0], 10, 32)
		return err == nil && seconds < 315360000
	}
	if !absolute.MatchString(value) {
		return false
	}
	// Go permits a numeric offset of exactly 24 hours; native %z does not
	// emit an hour/minute outside the ordinary clock range.
	hours, _ := strconv.Atoi(value[len(value)-4 : len(value)-2])
	minutes, _ := strconv.Atoi(value[len(value)-2:])
	if hours > 23 || minutes > 59 {
		return false
	}
	_, err := time.Parse("2006-01-02T15:04:05.000000-0700", value)
	return err == nil
}
