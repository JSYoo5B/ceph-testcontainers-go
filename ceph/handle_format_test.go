package ceph

import (
	"fmt"
	"testing"
)

func TestSensitiveHandleFormat(t *testing.T) {
	store := osdStoreIdentity{keyring: "synthetic-osd-keyring"}
	for _, tc := range []struct {
		handle any
		label  string
	}{
		{DetachedOSD{store: store}, "DetachedOSD"},
		{&DetachedOSD{store: store}, "DetachedOSD"},
		{DetachedMonitors{prepared: map[*DetachedOSD]osdStoreIdentity{&DetachedOSD{}: store}}, "DetachedMonitors"},
		{&DetachedMonitors{prepared: map[*DetachedOSD]osdStoreIdentity{&DetachedOSD{}: store}}, "DetachedMonitors"},
	} {
		for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%c", "%t", "%20.3s", "%Z"} {
			if fmt.Sprintf(format, tc.handle) != tc.label {
				t.Errorf("%T with %s did not print the fixed label", tc.handle, format)
			}
		}
	}
}
