package rgw

import (
	"strings"
	"testing"
)

func TestReshardCorrelation(t *testing.T) {
	n := uint64(2)
	sample := BucketStats{Identity: BucketIdentity{Name: "bucket", Tenant: "team", ID: "one"}, NumShards: &n}
	const entry = `{"tenant":"team","bucket_name":"bucket","bucket_id":"one"}`
	const queue = "[" + entry + "]"
	const rows = `[{"reshard_status":"not-resharding"},{"reshard_status":"in-progress"}]`
	other := strings.Replace(entry, "team", "other", 1)
	full := "[" + strings.Repeat(other+",", reshardListLimit-1)
	for _, tc := range []struct {
		queue            string
		queued, complete bool
	}{
		{queue, true, true},
		{"[" + other + "]", false, true},
		{strings.Replace(queue, "one", "two", 1), false, true},
		{strings.Replace(queue, `"bucket"`, `"bucket2"`, 1), false, true},
		{full + entry + "]", true, false},
		{full + other + "]", false, false},
	} {
		s, err := joinReshard(sample, sample, []byte(tc.queue), []byte(rows))
		if err != nil || !s.Stable || s.QueueComplete != tc.complete || s.Queued != tc.queued || len(s.ShardStates) != 2 || s.ShardStates[1] != "in-progress" {
			t.Fatal("incorrect queue or status", err)
		}
	}
	changed := sample
	changed.Identity.ID = "two"
	layout := sample
	m := uint64(3)
	layout.NumShards = &m
	for _, after := range []BucketStats{changed, layout, {Identity: sample.Identity}} {
		s, err := joinReshard(sample, after, []byte(queue), []byte(rows))
		if err != nil || s.InstanceChanged != (after.Identity != sample.Identity) || s.Stable || len(s.ShardStates) != 0 {
			t.Fatal("mixed samples", err)
		}
	}
	s, err := joinReshard(sample, sample, []byte(queue), []byte("[]"))
	if err != nil || s.Stable || s.InstanceChanged || !s.Queued {
		t.Fatal("partial status", err)
	}
	for _, bad := range []string{"null", "[{}]", "[", "[null]", `[{"bucket_id":"one","bucket_name":"bucket"}]`} {
		if _, err := joinReshard(sample, sample, []byte(bad), []byte(rows)); err == nil {
			t.Fatal("accepted malformed queue")
		}
		if _, err := joinReshard(sample, sample, []byte(queue), []byte(bad)); err == nil {
			t.Fatal("accepted malformed status")
		}
	}
}
