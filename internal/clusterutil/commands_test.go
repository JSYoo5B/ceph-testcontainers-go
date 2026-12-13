package clusterutil

import "testing"

func TestCommandsListTheWholeLiteralPrefix(t *testing.T) {
	commands, err := ParseCommands([]byte(`{
		"cmd000":{"sig":["fs","snapshot","mirror","ls",{"name":"fs_name","type":"CephString"}],"help":""},
		"cmd001":{"sig":["fs","subvolume","snapshot","info",{"name":"vol_name"},{"name":"sub_name"}],"help":""},
		"cmd002":{"sig":["mgr","module","ls"],"help":""},
		"cmd003":{"sig":["fs","snapshot","mirror","dirmap",{"name":"fs_name"},{"name":"path"}],"help":""}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, words := range [][]string{
		{"fs", "snapshot", "mirror", "ls"},
		{"fs", "subvolume", "snapshot", "info"},
		{"mgr", "module", "ls"},
	} {
		if !commands.Listed(words...) {
			t.Fatalf("%q is not listed", words)
		}
	}
	for _, words := range [][]string{
		{"fs", "subvolume", "snapshot", "getpath"},
		{"fs", "snapshot", "mirror"},
		{"fs", "snapshot", "mirror", "ls", "extra"},
		{"mgr", "module"},
		{},
	} {
		if commands.Listed(words...) {
			t.Fatalf("%q matched", words)
		}
	}
	for _, bad := range []string{`{}`, `[]`, `x`, `null`} {
		if _, err := ParseCommands([]byte(bad)); err == nil {
			t.Fatalf("%s was accepted", bad)
		}
	}
}
