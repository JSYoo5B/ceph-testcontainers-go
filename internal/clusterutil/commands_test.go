package clusterutil

import "testing"

func TestCommandListedMatchesTheWholeLiteralPrefix(t *testing.T) {
	commands := []byte(`{
		"cmd000":{"sig":["fs","snapshot","mirror","ls",{"name":"fs_name","type":"CephString"}],"help":""},
		"cmd001":{"sig":["fs","subvolume","snapshot","info",{"name":"vol_name"},{"name":"sub_name"}],"help":""},
		"cmd002":{"sig":["mgr","module","ls"],"help":""},
		"cmd003":{"sig":["fs","snapshot","mirror","dirmap",{"name":"fs_name"},{"name":"path"}],"help":""}
	}`)
	for _, words := range [][]string{
		{"fs", "snapshot", "mirror", "ls"},
		{"fs", "subvolume", "snapshot", "info"},
		{"mgr", "module", "ls"},
	} {
		if listed, err := CommandListed(commands, words...); err != nil || !listed {
			t.Fatalf("%q: listed = %t, %v", words, listed, err)
		}
	}
	for _, words := range [][]string{
		{"fs", "subvolume", "snapshot", "getpath"},
		{"fs", "snapshot", "mirror"},
		{"fs", "snapshot", "mirror", "ls", "extra"},
		{"mgr", "module"},
	} {
		if listed, err := CommandListed(commands, words...); err != nil || listed {
			t.Fatalf("%q matched: %t, %v", words, listed, err)
		}
	}
	for _, bad := range []string{`{}`, `[]`, `x`, `null`} {
		if _, err := CommandListed([]byte(bad), "mgr"); err == nil {
			t.Fatalf("%s was accepted", bad)
		}
	}
	if _, err := CommandListed(commands); err == nil {
		t.Fatal("an empty command was accepted")
	}
}
