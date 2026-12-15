package cephfs

import "testing"

func TestCounterRankIdentity(t *testing.T) {
	d := MDSDaemonStatus{Name: "a", Rank: 0, GID: 4, State: "up:active", Owned: true}
	before := &FilesystemStatus{FilesystemID: 1, FilesystemName: "fs", Active: []MDSDaemonStatus{d}}
	if !sameCounterRank(before, d, before) {
		t.Fatal("stable assignment refused")
	}
	for _, change := range []func(*FilesystemStatus){
		func(s *FilesystemStatus) { s.FilesystemID++ },
		func(s *FilesystemStatus) { s.FilesystemName = "other" },
		func(s *FilesystemStatus) { s.Active[0].GID++ },
		func(s *FilesystemStatus) { s.Active[0].Rank++ },
		func(s *FilesystemStatus) { s.Active[0].Owned = false },
		func(s *FilesystemStatus) { s.Active[0].State = "up:replay" },
	} {
		after := *before
		after.Active = []MDSDaemonStatus{d}
		change(&after)
		if sameCounterRank(before, d, &after) {
			t.Fatal(after)
		}
	}
}
