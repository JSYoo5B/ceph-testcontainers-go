package cephfs

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
)

const (
	pendingGet         = "fs get fixture --format json"
	pendingInfo        = "fs volume info fixture --format json"
	pendingOriginal    = `{"id":41,"mdsmap":{"fs_name":"fixture"}}`
	pendingReplacement = `{"id":42,"mdsmap":{"fs_name":"fixture"}}`
)

func TestPendingSubvolumeDeletions(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		want        uint64
		valid       bool
	}{
		{"zero", `{"pending_subvolume_deletions":0}`, 0, true},
		{"backlog", `{"pending_subvolume_deletions":3}`, 3, true},
		{"missing", `{}`, 0, false},
		{"null", `{"pending_subvolume_deletions":null}`, 0, false},
		{"negative", `{"pending_subvolume_deletions":-1}`, 0, false},
		{"fraction", `{"pending_subvolume_deletions":0.5}`, 0, false},
		{"string", `{"pending_subvolume_deletions":"0"}`, 0, false},
		{"overflow", `{"pending_subvolume_deletions":18446744073709551616}`, 0, false},
		{"disabled", "", 0, false},
		{"replaced", `{"pending_subvolume_deletions":1}`, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, ctr := filesystemFixture()
			ctr.Output[pendingGet] = pendingOriginal
			ctr.Output[pendingInfo] = tc.reply
			wantCalls := []string{pendingGet, pendingInfo}
			switch tc.name {
			case "disabled":
				ctr.Fail = pendingInfo
				ctr.FailReason = "volumes module disabled"
			case "replaced":
				ctr.Output[pendingGet] = pendingReplacement
				wantCalls = wantCalls[:1]
			}
			if tc.valid {
				wantCalls = append(wantCalls, pendingGet)
			}
			got, err := fs.PendingSubvolumeDeletions(t.Context())
			if (err == nil) != tc.valid || got != tc.want {
				t.Fatalf("count=%d err=%v", got, err)
			}
			if len(ctr.Calls) != len(wantCalls) {
				t.Fatalf("unexpected volume commands: %v", ctr.Calls)
			}
			for i, call := range ctr.Calls {
				if strings.Join(call, " ") != wantCalls[i] {
					t.Fatalf("unexpected volume commands: %v", ctr.Calls)
				}
			}
		})
	}
}

func TestPendingSubvolumeDeletionsRejectsReplacementDuringRead(t *testing.T) {
	fs, ctr := filesystemFixture()
	ctr.Output[pendingGet] = pendingOriginal
	ctr.Output[pendingInfo] = `{"pending_subvolume_deletions":7}`
	fs.base().Cluster().Container = &cephFSDependencyControl{Container: ctr, afterRead: func(args []string) {
		if strings.Join(clustertest.ModuleArgs(args), " ") == pendingInfo {
			ctr.Output[pendingGet] = pendingReplacement
		}
	}}
	if got, err := fs.PendingSubvolumeDeletions(t.Context()); err == nil || got != 0 || len(ctr.Calls) != 3 {
		t.Fatalf("count=%d err=%v commands=%v", got, err, ctr.Calls)
	}
}

func TestPendingSubvolumeDeletionsOnAnMGRWithoutVolumeInfo(t *testing.T) {
	for name, tc := range map[string]struct {
		commands    string
		unsupported bool
	}{
		"missing":    {`{"cmd000":{"sig":["fs","volume","ls"],"help":""}}`, true},
		"listed":     {`{"cmd000":{"sig":["fs","volume","info",{"name":"vol_name","type":"CephString"}],"help":""}}`, false},
		"unreadable": {``, false},
	} {
		t.Run(name, func(t *testing.T) {
			fs, ctr := filesystemFixture()
			ctr.Output[pendingGet] = pendingOriginal
			ctr.Fail, ctr.FailReason, ctr.FailCode = pendingInfo, "no valid command found\nError EINVAL: invalid command\n", 22
			ctr.Output[mgrcommand.DescriptionsCommand] = tc.commands
			ctr.Output["tell mgr version"] = `{"version":"17.2.3","release":"quincy","release_type":"stable"}`
			got, err := fs.PendingSubvolumeDeletions(t.Context())
			if got != 0 || err == nil || errors.Is(err, ceph.ErrUnsupported) != tc.unsupported {
				t.Fatalf("count=%d err=%v, want unsupported=%t", got, err, tc.unsupported)
			}
			var refusal *ceph.OperationError
			if tc.unsupported && (!errors.As(err, &refusal) || refusal.Version != "17.2.3") {
				t.Fatalf("the refusal does not name the MGR's release: %v", err)
			}
		})
	}
}
