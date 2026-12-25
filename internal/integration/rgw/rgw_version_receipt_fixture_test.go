//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package rgw_test

import (
	"slices"
	"strings"
	"testing"
)

func TestRGWVersionManifest(t *testing.T) {
	const head = `{"index":-1,"offset":0,"size":0,"raw_obj":{"pool":"p","oid":"head","loc":""}}`
	const stripe = `{"index":0,"offset":0,"size":12,"raw_obj":{"pool":"p","oid":"stripe","loc":""}}`
	const full = `{"size":12,"objects":[` + head + "," + stripe + "]}"
	objects, err := parseVersionManifest([]byte(full), "p", 12)
	if err != nil || len(objects) != 2 || objects[1].OID != "stripe" || objects[1].Size != 12 {
		t.Fatalf("multipart manifest: %v %v", objects, err)
	}
	for _, bad := range []string{
		full[:len(full)-1],
		strings.Replace(full, `"offset":0,`, "", 1),
		strings.Replace(full, `"loc":""`, `"loc":"x"`, 1),
		strings.Replace(full, "head", "stripe", 1),
		strings.Replace(full, `"pool":"p"`, `"pool":"q"`, 1),
		strings.Replace(full, stripe, strings.Replace(stripe, `"offset":0`, `"offset":1`, 1), 1),
		strings.Replace(full, stripe, strings.Replace(stripe, "12", "11", 1), 1),
	} {
		if _, err := parseVersionManifest([]byte(bad), "p", 12); err == nil {
			t.Errorf("accepted malformed manifest: %s", bad)
		}
	}
}

func TestRGWVersionIndex(t *testing.T) {
	shards := map[string][]string{".dir.b.0": {"alpha", "\x801000_alpha\x00iold", "\x801000_alpha\x00inew", "\x801000_beta\x00iother"}}
	for _, tc := range []struct {
		key, version string
		want         bool
	}{{"alpha", "old", true}, {"alpha", "new", true}, {"alpha", "ol", false}, {"beta", "old", false}, {"alpha", "other", false}} {
		r := versionReceipt{Key: tc.key, Version: tc.version}
		if _, err := rgwIndexShardOf(shards, "b", r.indexKey()); (err == nil) != tc.want {
			t.Errorf("%s/%s: %v", tc.key, tc.version, err)
		}
	}
}

func TestRGWVersionDrain(t *testing.T) {
	for _, bad := range []string{"null", "[{}]", rgwGCListSample[:len(rgwGCListSample)-1], strings.Replace(rgwGCListSample, `"key":""`, `"key":"other"`, 1), strings.Replace(rgwGCListSample, `"key":"",`, "", 1)} {
		if _, err := parseDeferred([]byte(bad)); err == nil {
			t.Errorf("accepted incomplete GC listing %s", bad)
		}
	}
	queued, err := parseDeferred([]byte(rgwGCListSample))
	if err != nil {
		t.Fatal(err)
	}
	stripe := rawIdentity{"default.rgw.buckets.data", rgwTailSample, ""}
	if !queued[stripe] || queued[rawIdentity{"other", rgwTailSample, ""}] || queued[rawIdentity{stripe.Pool, rgwTailSample, "other"}] {
		t.Fatal("GC identity mismatch")
	}
	sourceHead := rawIdentity{"p", "source", ""}
	copyHead := rawIdentity{"p", "copy", ""}
	other := rawIdentity{"p", "other", ""}
	source := versionReceipt{Objects: []rawExtent{{rawIdentity: sourceHead}, {rawIdentity: stripe}}}
	survivor := versionReceipt{Objects: []rawExtent{{rawIdentity: copyHead}, {rawIdentity: stripe}}}
	unrelated := versionReceipt{Objects: []rawExtent{{rawIdentity: other}}}
	present := rawSet{copyHead: true, stripe: true}
	empty, err := parseDeferred([]byte("[]"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sample versionSample
		want   bool
	}{
		{versionSample{nil, present}, false},
		{versionSample{queued, present}, false},
		{versionSample{empty, rawSet{copyHead: true, stripe: true, other: true}}, false},
		{versionSample{empty, rawSet{copyHead: true}}, false},
		{versionSample{empty, present}, true},
	} {
		if tc.sample.drained(source, survivor, unrelated) != tc.want {
			t.Errorf("wrong drain result for %v", tc.sample)
		}
	}
}

func TestRGWLegacyVersionManifest(t *testing.T) {
	const simple = `{"size":6,"manifest":{"obj_size":6,"head_size":4,"prefix":"pre","explicit_objs":false,"rules":[{"val":{"override_prefix":""}}]}}`
	const head = "m__:old_alpha|b|alpha[old]\n"
	const tail = "m__shadow:old_pre1|b|alpha[old]\n"
	const current = "m__:new_alpha|b|alpha[new]\nm__shadow:new_new1|b|alpha[new]\nm_alpha|b|alpha\n"
	sizes := map[string]int64{"m__:old_alpha": 4, "m__shadow:old_pre1": 2, "m__:old_tiny": 6, "pre.2": 3, "pre.2_1": 1, "pre.10": 2}
	parse := func(key, info, list string) ([]rawExtent, error) {
		r := versionReceipt{Bucket: rgwBucketStats{Bucket: "b", Marker: "m"}, Key: key, Version: "old"}
		return parseLegacyVersion([]byte(info), []byte(list), r, "p", 6, func(oid string) (int64, error) { return sizes[oid], nil })
	}
	got, err := parse("alpha", simple, current+tail+head)
	want := []rawExtent{{rawIdentity{"p", "m__:old_alpha", ""}, 0, 4}, {rawIdentity{"p", "m__shadow:old_pre1", ""}, 4, 2}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("frozen version: %v %v", got, err)
	}
	quincy, err := parse("alpha", strings.Replace(simple, "false", `"false"`, 1), head+tail)
	if err != nil || !slices.Equal(quincy, want) {
		t.Fatalf("Quincy version: %v %v", quincy, err)
	}
	tiny, err := parse("tiny", strings.Replace(simple, "4", "6", 1), "m__:old_tiny|b|tiny[old]")
	if err != nil || len(tiny) != 1 || tiny[0].Size != 6 {
		t.Fatalf("tiny: %v %v", tiny, err)
	}
	for _, key := range []string{"source", "copy"} {
		oid := "m__:old_" + key
		row := "|b|" + key + "[old]\n"
		objects, err := parse(key, strings.Replace(simple, "4", "0", 1), "pre.10"+row+oid+row+"pre.2_1"+row+"pre.2"+row)
		want := []rawExtent{{rawIdentity{"p", oid, ""}, 0, 0}, {rawIdentity{"p", "pre.2", ""}, 0, 3}, {rawIdentity{"p", "pre.2_1", ""}, 3, 1}, {rawIdentity{"p", "pre.10", ""}, 4, 2}}
		if err != nil || !slices.Equal(objects, want) {
			t.Fatalf("%s: %v %v", key, objects, err)
		}
	}
	for name, list := range map[string]string{"current": current, "bare": "m_alpha|b|alpha", "duplicate": head + tail + tail, "suffix": head + strings.Replace(tail, "pre1", "preX", 1), "prefix": head + strings.Replace(tail, "pre1", "other1", 1), "coverage": head, "bucket": strings.ReplaceAll(head+tail, "|b|", "|other|"), "empty tail": head + tail + strings.Replace(tail, "pre1", "pre2", 1)} {
		if _, err := parse("alpha", simple, list); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	for _, bad := range []string{
		strings.Replace(simple, "false", `"true"`, 1),
		strings.Replace(simple, `"explicit_objs":false,`, "", 1),
		strings.Replace(simple, `"override_prefix":""`, `"override_prefix":"other"`, 1), strings.Replace(simple, "false", "true", 1), strings.Replace(simple, "4", "3", 1), strings.Replace(simple, "6", "5", 1)} {
		if _, err := parse("alpha", bad, head+tail); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
