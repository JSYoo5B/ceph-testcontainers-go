//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package rgw_test

import (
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
