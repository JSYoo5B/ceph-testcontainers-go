package finalize

import (
	"fmt"
	"testing"
)

func TestSensitiveHandleFormat(t *testing.T) {
	secrets := []string{"synthetic-admin", "synthetic-client", "synthetic-rgw", "synthetic-password"}
	for _, tc := range []struct {
		handle any
		label  string
	}{
		{Finalization{knownSecrets: secrets}, "Finalization"},
		{&Finalization{knownSecrets: secrets}, "Finalization"},
		{Verification{knownSecrets: secrets}, "Verification"},
		{&Verification{knownSecrets: secrets}, "Verification"},
	} {
		for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%c", "%t", "%20.3s", "%Z"} {
			if fmt.Sprintf(format, tc.handle) != tc.label {
				t.Errorf("%T with %s did not print the fixed label", tc.handle, format)
			}
		}
	}
}
