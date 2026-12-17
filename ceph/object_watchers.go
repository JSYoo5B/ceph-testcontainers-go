package ceph

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ObjectWatcher is one client watching a RADOS object. Address is the
// client's IP:port/nonce, the same form BlocklistEntries reports. A client
// that stops answering keeps its watch until the OSD's
// osd_client_watch_timeout expires, 30 seconds by default; until then a
// notify to the object waits for that client and times out.
type ObjectWatcher struct {
	Address  string
	ClientID uint64
	Cookie   uint64
}

type radosOutput uint8

const (
	radosJSON radosOutput = iota
	radosLines
)

// validateRADOSArgument preserves the released name limits for each output
// format. Only the line-oriented watcher command needs the extra restrictions.
func validateRADOSArgument(kind, value string, optional bool, output radosOutput) error {
	if value == "" {
		if optional {
			return nil
		}
		return invalid(fmt.Errorf("RADOS %s name is empty", kind))
	}
	if !utf8.ValidString(value) || strings.HasPrefix(value, "-") || strings.ContainsRune(value, 0) {
		return invalid(fmt.Errorf("RADOS %s name must be valid UTF-8 without NUL or a leading dash", kind))
	}
	if output == radosLines && (len(value) > 1024 || strings.IndexFunc(value, unicode.IsControl) >= 0) {
		return invalid(fmt.Errorf("RADOS %s name must be valid UTF-8 up to 1024 bytes without a leading dash or control characters", kind))
	}
	return nil
}

// parseObjectWatchers reads lines of the form
// "watcher=172.19.0.6:0/3461995546 client.4193 cookie=187650986454688".
func parseObjectWatchers(output string) ([]ObjectWatcher, error) {
	watchers := []ObjectWatcher{}
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 || !strings.HasPrefix(fields[0], "watcher=") || !strings.HasPrefix(fields[1], "client.") || !strings.HasPrefix(fields[2], "cookie=") {
			return nil, errors.New("decode RADOS object watchers: unexpected line")
		}
		address := strings.TrimPrefix(fields[0], "watcher=")
		id, idErr := strconv.ParseUint(strings.TrimPrefix(fields[1], "client."), 10, 64)
		cookie, cookieErr := strconv.ParseUint(strings.TrimPrefix(fields[2], "cookie="), 10, 64)
		if address == "" || idErr != nil || cookieErr != nil || id == 0 {
			return nil, errors.New("decode RADOS object watchers: invalid watcher identity")
		}
		watchers = append(watchers, ObjectWatcher{Address: address, ClientID: id, Cookie: cookie})
	}
	return watchers, nil
}
