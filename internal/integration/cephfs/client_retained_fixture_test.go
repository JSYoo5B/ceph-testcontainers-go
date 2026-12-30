package cephfs_test

import (
	"strings"
	"testing"
)

func TestParseMDSMigration(t *testing.T) {
	const sample = `{"mds":{"exported":1,"exported_inodes":2,"imported":3,"imported_inodes":4}}`
	want := mdsMigration{Exported: 1, ExportedInodes: 2, Imported: 3, ImportedInodes: 4}
	if got, err := parseMDSMigration([]byte(sample)); err != nil || got != want {
		t.Fatalf("counters = %+v, %v, want %+v", got, err, want)
	}
	const zero = `{"mds":{"exported":0,"exported_inodes":0,"imported":0,"imported_inodes":0}}`
	if got, err := parseMDSMigration([]byte(zero)); err != nil || got != (mdsMigration{}) {
		t.Fatalf("explicit zero counters = %+v, %v", got, err)
	}
	for _, key := range []string{"exported", "exported_inodes", "imported", "imported_inodes"} {
		for _, value := range []string{"null", "-1", `"0"`} {
			body := strings.Replace(zero, `"`+key+`":0`, `"`+key+`":`+value, 1)
			if _, err := parseMDSMigration([]byte(body)); err == nil {
				t.Errorf("accepted %s", body)
			}
		}
	}
	for _, body := range []string{`{}`, `{"mds":null}`, `{"mds":{"exported":1,"exported_inodes":1,"imported":0}}`} {
		if _, err := parseMDSMigration([]byte(body)); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}

func TestCheckMDSMigration(t *testing.T) {
	// The first two destinations match the rank 1 perf dumps after moving
	// a subtree with one file on Reef 18.2.0 and 18.2.1, respectively.
	var zero mdsMigration
	export := mdsMigration{Exported: 1, ExportedInodes: 1}
	noInodes := mdsMigration{Imported: 1}
	full := mdsMigration{Imported: 1, ImportedInodes: 1}
	for name, test := range map[string]struct {
		srcBefore, srcAfter, dstBefore, dstAfter mdsMigration
		wantOK                                   bool
	}{
		"reported zero":          {zero, export, zero, noInodes, true},
		"counted inode":          {zero, export, zero, full, true},
		"nonzero baselines":      {export, mdsMigration{Exported: 2, ExportedInodes: 3}, full, mdsMigration{Imported: 2, ImportedInodes: 3}, true},
		"no export":              {zero, mdsMigration{ExportedInodes: 1}, zero, noInodes, false},
		"no exported inode":      {zero, mdsMigration{Exported: 1}, zero, noInodes, false},
		"no import":              {zero, export, zero, zero, false},
		"reversed ranks":         {zero, full, zero, export, false},
		"unequal subtree deltas": {zero, export, zero, mdsMigration{Imported: 2, ImportedInodes: 1}, false},
		"unequal inode deltas":   {zero, export, zero, mdsMigration{Imported: 1, ImportedInodes: 2}, false},
		"stalled inode count":    {zero, export, full, mdsMigration{Imported: 2, ImportedInodes: 1}, false},
		"reset inode count":      {zero, export, full, mdsMigration{Imported: 2}, false},
	} {
		err := checkMDSMigration(test.srcBefore, test.srcAfter, test.dstBefore, test.dstAfter)
		if (err == nil) != test.wantOK {
			t.Errorf("%s: got %v, want success=%t", name, err, test.wantOK)
		}
	}
}
