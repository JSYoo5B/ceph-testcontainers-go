package ceph

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

func TestCapturedReports(t *testing.T) {
	for _, release := range []string{"19.2.7", "20.2.5", "21.2.0"} {
		t.Run(release, func(t *testing.T) {
			read := func(name string) []byte {
				t.Helper()
				b, err := os.ReadFile("testdata/observations/" + release + "/" + name + ".json")
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			pools := read("pool-detail")
			id, err := poolUsageID(pools, "sample")
			if err != nil || id != 2 {
				t.Fatalf("pool %d: %v", id, err)
			}
			if _, err := decodePoolUsage(read("df-detail"), "cluster", "sample", id); err != nil {
				t.Error(err)
			}
			if _, err := decodeHealthDetails(read("health-detail"), "cluster"); err != nil {
				t.Error(err)
			}
			stamps := map[PGID]string{}
			if ready, pgs, err := readPGReports(read("pg-ls-by-pool"), id, stamps); err != nil || !ready || len(pgs) == 0 || stamps[pgs[0].PGID] == "" {
				t.Fatalf("pg reports: %v", err)
			}
			if _, state, err := decodeServingPrimary(read("pg-query"), "2.2"); err != nil || state != "active+clean" {
				t.Errorf("query %s: %v", state, err)
			}
			if rows, err := decodeCounterPair(read("counter-schema"), read("counter-dump"), "osd", labeledCounters); err != nil || len(rows) == 0 {
				t.Errorf("counter: %v", err)
			}
			for _, bad := range []string{`"pool_id": null`, `"POOL_ID": 2`, `"pool_id": 2,"pool_id": 2`, `"ignored": 2`} {
				b := bytes.Replace(pools, []byte(`"pool_id": 2`), []byte(bad), 1)
				_, e1 := decodePoolStates(b)
				_, e2 := poolUsageID(b, "sample")
				if e1 == nil || e2 == nil {
					t.Errorf("accepted %s", bad)
				}
			}
			if release == "20.2.5" {
				b := read("osd-dump")
				m, err := decodeOSDMap(b)
				if err != nil || m.FSID == nil {
					t.Fatalf("map: %v", err)
				}
				if _, err := decodeOSDPolicyDump(b); err != nil {
					t.Error(err)
				}
				if _, err := decodeFullRatios(b, *m.FSID); err != nil {
					t.Error(err)
				}
				if _, _, err := decodePGPrimaryMap(b); err != nil {
					t.Error(err)
				}
				for _, p := range *m.Pools {
					if _, _, err := decodePoolPGOSDMap(b, *m.FSID, *p.Name); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
}

func TestHierarchyBracketsAndBranches(t *testing.T) {
	b := []byte(`{"epoch":3,"fsid":"cluster","flags":"","pools":[{"pool":2,"pool_name":"sample","crush_rule":1}],"osds":[{"osd":0,"uuid":"first","weight":1,"up":1,"in":1},{"osd":1,"uuid":"second","weight":1,"up":1,"in":1},{"osd":2,"uuid":"third","weight":1,"up":1,"in":1}]}`)
	tree, err := os.ReadFile("testdata/observations/20.2.5/crush-dump.json")
	if err != nil {
		t.Fatal(err)
	}
	read := func(after, data []byte) (CRUSHHierarchy, error) {
		return joinHierarchy(b, data, after, []crushRule{{id: 1, name: "custom"}}, "cluster", &Container{})
	}
	h, err := read(b, tree)
	if err != nil || len(h.Devices) != 3 || h.Pools[0].Placement != nil {
		t.Fatalf("hierarchy %+v: %v", h, err)
	}
	for _, change := range []string{"cluster", "first", `"epoch":3`} {
		if _, err := read(bytes.Replace(b, []byte(change), []byte(change+"1"), 1), tree); err == nil {
			t.Error(change)
		}
	}
	if _, err := read(b, bytes.Replace(tree, []byte(`"id": -2,`), []byte(`"id": -99,`), 1)); err == nil {
		t.Error("accepted missing root")
	}
}

func TestSharedReportRefusals(t *testing.T) {
	read := func(name string) []byte {
		t.Helper()
		b, err := os.ReadFile("testdata/observations/20.2.5/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b := read("osd-dump")
	m, err := decodeOSDMap(b)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`"absent":1`, `"epoch":null`, `"EPOCH":1`, `"epoch":1,"epoch":2`, `"epoch":4294967296`, `"epoch":-1`} {
		i := bytes.Index(b, []byte(`"epoch"`))
		end := i + bytes.IndexByte(b[i:], ',')
		data := bytes.Replace(b, b[i:end], []byte(bad), 1)
		_, policy := decodeOSDPolicyDump(data)
		_, ratio := decodeFullRatios(data, *m.FSID)
		_, _, primary := decodePGPrimaryMap(data)
		if policy == nil || ratio == nil || primary == nil || parseOSDAddresses(data, &DaemonAddresses{}) == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	for _, bad := range []string{`"pg_ready": null`, `"PG_READY": true`, `"pg_ready": true,"pg_ready": false`, `"ignored": true`} {
		data := bytes.Replace(read("pg-ls-by-pool"), []byte(`"pg_ready": true`), []byte(bad), 1)
		_, _, pg := decodePoolPGReports(data, 2)
		_, _, scrub := readPGReports(data, 2, map[PGID]string{})
		if pg == nil || scrub == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestSharedPoolPolicyFields(t *testing.T) {
	listing := strings.Replace(poolPGFixturePool, `"pool":`, `"pool_id":`, 1)
	for _, field := range []string{"crush_rule", "pg_autoscale_mode", "erasure_code_profile", "flags_names", "quota_max_bytes", "quota_max_objects", "type", "size", "min_size", "pg_num", "pg_num_target"} {
		omit := func(s string) string { return strings.Replace(s, `"`+field+`"`, `"ignored"`, 1) }
		_, ls := decodePoolStates([]byte("[" + omit(listing) + "]"))
		_, _, pg := decodePoolPGOSDMap([]byte(poolPGFixtureMap(omit(poolPGFixturePool), 1)), poolPGFixtureFSID, "fixture")
		// PoolState explicitly documents zero for omitted progress fields.
		optional := field == "pg_num_target"
		if (ls == nil) != optional || (pg == nil) != optional {
			t.Errorf("%s: listing %v, dump %v", field, ls, pg)
		}
	}
}

func TestOSDIdentityAndLargeInventories(t *testing.T) {
	read := func(name string) []byte {
		t.Helper()
		b, err := os.ReadFile("testdata/observations/20.2.5/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	dump := read("osd-dump")
	m, err := decodeOSDMap(dump)
	if err != nil {
		t.Fatal(err)
	}
	reg := &osdRegistration{nativeUUID: *m.OSDs[0].UUID}
	id := *m.OSDs[0].ID
	if _, _, err := decodeIndividualNoOut(dump, *m.FSID, id, reg); err != nil {
		t.Fatal(err)
	}
	bad := bytes.Replace(dump, []byte(`"uuid"`), []byte(`"absent"`), 1)
	_, policy := decodeOSDPolicyDump(bad)
	_, _, primary := decodePGPrimaryMap(bad)
	_, _, flag := decodeIndividualNoOut(bad, *m.FSID, id, reg)
	if policy == nil || primary == nil || flag == nil {
		t.Fatalf("missing UUID accepted: %v %v %v", policy, primary, flag)
	}
	large := func(b []byte) []byte { return append(bytes.Repeat([]byte(" "), 4<<20), b...) }
	if _, err := decodeOSDPolicyDump(large(dump)); err != nil {
		t.Fatal(err)
	}
	if _, err := decodePoolStates(large(read("pool-detail"))); err != nil {
		t.Fatal(err)
	}
	reports := large(read("pg-ls-by-pool"))
	if _, _, err := readPGReports(reports, 2, map[PGID]string{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := decodePoolPGReports(reports, 2); err == nil {
		t.Fatal("lost Pool.PGs size limit")
	}
}
