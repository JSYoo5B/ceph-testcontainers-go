package integration_test

import "testing"

func TestMirrorInitialCephFSClients(t *testing.T) {
	before := map[string]bool{"control": true}
	for _, tc := range []struct {
		name, client string
		created      []string
		want         bool
	}{
		{"native ls", "", nil, true},
		{"unexpected client with native ls", "", []string{"source"}, false},
		{"aggregate toolkit", "control", nil, true},
		{"extra with aggregate toolkit", "control", []string{"other"}, false},
		{"split toolkit", "source", []string{"source"}, true},
		{"missing toolkit", "source", nil, false},
		{"substituted toolkit", "source", []string{"other"}, false},
		{"extra alongside toolkit", "source", []string{"source", "other"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mirrorInitialCephFSClientsMatch(before, tc.client, tc.created); got != tc.want {
				t.Fatalf("client=%q new=%v: match=%t, want %t", tc.client, tc.created, got, tc.want)
			}
		})
	}
}
