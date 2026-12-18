package cephconf

import (
	"strings"
	"testing"
)

const testFSID = "6f1b2c50-8b39-4c39-a0b1-6d4f55e1a3c2"

func TestCommentRulesDifferOnlyOnQuotes(t *testing.T) {
	for _, tc := range []struct {
		line           string
		native, quoted int
		quotedErr      bool
	}{
		{line: "key = value", native: -1, quoted: -1},
		{line: "key = value # note", native: 12, quoted: 12},
		{line: `key = "a#b"`, native: 8, quoted: -1},
		{line: `key = a\#b ; note`, native: 11, quoted: 11},
		{line: `key = "open`, native: -1, quotedErr: true},
	} {
		native, err := NativeComment(tc.line)
		if err != nil || native != tc.native {
			t.Fatalf("NativeComment(%q) = %d, %v; want %d", tc.line, native, err, tc.native)
		}
		quoted, err := QuotedComment(tc.line)
		if tc.quotedErr {
			if err == nil {
				t.Fatalf("QuotedComment(%q) accepted unbalanced quoting", tc.line)
			}
			continue
		}
		if err != nil || quoted != tc.quoted {
			t.Fatalf("QuotedComment(%q) = %d, %v; want %d", tc.line, quoted, err, tc.quoted)
		}
	}
	if _, err := NativeComment(`key = value\`); err == nil {
		t.Fatal("NativeComment accepted a continuation")
	}
}

func TestNormalizeKeyFoldsSpacesDashesAndUnderscores(t *testing.T) {
	for _, key := range []string{"osd pool default crush rule", "osd_pool_default_crush_rule", "osd-pool-default crush_rule", "  osd  pool default-crush rule "} {
		if got := NormalizeKey(key); got != "osd_pool_default_crush_rule" {
			t.Fatalf("NormalizeKey(%q) = %q", key, got)
		}
	}
}

func TestReadReportsGlobalMonitorHostAndFSID(t *testing.T) {
	config := "[global]\nfsid = " + testFSID + "\nmon-host = [v2:192.0.2.1:3300] ; note\n[osd]\nmon_host = ignored\n"
	scan, err := Read([]byte(config))
	if err != nil || scan.MonitorHost != "[v2:192.0.2.1:3300]" || scan.FSID != testFSID || scan.FSIDErr != nil {
		t.Fatalf("Read = %+v, %v", scan, err)
	}
	for name, config := range map[string]string{
		"no global":        "[osd]\nmon_host = a\n",
		"no mon_host":      "[global]\nfsid = " + testFSID + "\n",
		"two mon_host":     "[global]\nmon_host = a\nmon host = b\n",
		"two global":       "[global]\nmon_host = a\n[global]\n",
		"outside section":  "mon_host = a\n[global]\n",
		"include":          "[global]\nmon_host = a\ninclude = /x\n",
		"continuation":     "[global]\nmon_host = a\nkey = b\\\n",
		"open quote":       "[global]\nmon_host = a\nkey = \"b\n",
		"malformed header": "[global\nmon_host = a\n",
		"NUL":              "[global]\nmon_host = a\x00\n",
		"oversized":        "[global]\nmon_host = a\n" + strings.Repeat("#", MaxBytes),
	} {
		if _, err := Read([]byte(config)); err == nil {
			t.Fatalf("%s: Read accepted %q", name, config)
		}
	}
}

func TestClusterFSIDNeedsOneCanonicalGlobalUUID(t *testing.T) {
	base := "[global]\nmon_host = a\n"
	if fsid, err := ClusterFSID([]byte(base + "fsid = '" + testFSID + "'\n")); err != nil || fsid != testFSID {
		t.Fatalf("quoted FSID = %q, %v", fsid, err)
	}
	if fsid, err := ClusterFSID([]byte(base + "fsid = " + testFSID + " ; note\n")); err != nil || fsid != testFSID {
		t.Fatalf("FSID with a comment = %q, %v", fsid, err)
	}
	for name, config := range map[string]string{
		"missing":    base,
		"upper case": base + "fsid = " + strings.ToUpper(testFSID) + "\n",
		"braces":     base + "fsid = {" + testFSID + "}\n",
		"urn":        base + "fsid = urn:uuid:" + testFSID + "\n",
		"nil":        base + "fsid = 00000000-0000-0000-0000-000000000000\n",
		"twice":      base + "fsid = " + testFSID + "\nfsid = " + testFSID + "\n",
		"not global": base + "[osd]\nfsid = " + testFSID + "\n",
	} {
		if _, err := ClusterFSID([]byte(config)); err == nil {
			t.Fatalf("%s: ClusterFSID accepted %q", name, config)
		}
	}
}

func TestReplaceGlobalMonitorHostKeepsTheLineShape(t *testing.T) {
	config := "[global]\n  mon host =  old  # note\r\n[client]\nmon_host = private\n"
	updated, err := ReplaceGlobalMonitorHost([]byte(config), "[v2:192.0.2.1:3300]")
	if err != nil || string(updated) != "[global]\n  mon host =  [v2:192.0.2.1:3300]  # note\r\n[client]\nmon_host = private\n" {
		t.Fatalf("ReplaceGlobalMonitorHost = %q, %v", updated, err)
	}
	for _, addresses := range []string{"", " ", "a\nb", "a#b", "a;b"} {
		if _, err := ReplaceGlobalMonitorHost([]byte(config), addresses); err == nil {
			t.Fatalf("addresses %q were accepted", addresses)
		}
	}
}

func TestSetAndDeleteGlobalUseNormalisedKeys(t *testing.T) {
	config := "[global]\nfsid = x\nosd_pool_default_crush_rule = 0\nosd-pool-default crush rule = 9\n[osd]\nosd pool default crush rule = kept\n"
	updated, err := SetGlobal([]byte(config), "osd pool default crush rule", "4")
	if err != nil || string(updated) != "[global]\nosd pool default crush rule = 4\nfsid = x\n[osd]\nosd pool default crush rule = kept\n" {
		t.Fatalf("SetGlobal = %q, %v", updated, err)
	}
	if updated, err := SetGlobal([]byte("[global]"), "a", "b"); err != nil || string(updated) != "[global]\na = b\n" {
		t.Fatalf("SetGlobal on a header without newline = %q, %v", updated, err)
	}
	deleted, err := DeleteGlobal([]byte("[global]\nmon initial members = a\nmon_initial-members=a\nkey = v\n"), "mon initial members")
	if err != nil || string(deleted) != "[global]\nkey = v\n" {
		t.Fatalf("DeleteGlobal = %q, %v", deleted, err)
	}
	for _, config := range []string{"[osd]\n", "[global]\n[global]\n"} {
		if _, err := SetGlobal([]byte(config), "a", "b"); err == nil {
			t.Fatalf("SetGlobal accepted %q", config)
		}
	}
}

func TestSectionEdits(t *testing.T) {
	if got := string(WithSectionValues([]byte("[global]\na = b\n[client]\nc = d"), "client", []string{"e = f"})); got != "[global]\na = b\n[client]\ne = f\nc = d" {
		t.Fatalf("WithSectionValues into an existing section = %q", got)
	}
	if got := string(WithSectionValues([]byte("[global]\na = b"), "client", []string{"e = f", "g = h"})); got != "[global]\na = b\n[client]\ne = f\ng = h\n" {
		t.Fatalf("WithSectionValues with a new section = %q", got)
	}
	if got := string(AppendSection([]byte("[global]\n"), "client.x", "keyring = /k")); got != "[global]\n\n[client.x]\nkeyring = /k\n" {
		t.Fatalf("AppendSection = %q", got)
	}
}

func TestWithSectionValuesSpacedHeader(t *testing.T) {
	got := WithSectionValues([]byte("[ client ]\nold = 1\n"), "client", []string{"new = 2"})
	if string(got) != "[ client ]\nnew = 2\nold = 1\n" {
		t.Fatalf("got %q", got)
	}
}
