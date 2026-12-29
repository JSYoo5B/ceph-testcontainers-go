package cephfs_test

import (
	"fmt"
	"testing"

	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

func TestCephFSMirrorPathReplaySnapshotIdentity(t *testing.T) {
	const last = `"state":"syncing","last_synced_snap":{"id":1,"name":"backup-1","sync_bytes":51},"snaps_synced":1`
	for _, field := range []string{"current_syncing_snap", "current_sycning_snap"} {
		t.Run(field, func(t *testing.T) {
			for _, identity := range []string{`null`, `{}`, `{"id":2}`, `{"name":"backup-2"}`, `{"id":0,"name":"backup-2"}`, `{"id":2,"name":""}`, `{"id":"2","name":"backup-2"}`} {
				if _, err := parseCephFSMirrorPeerReplay([]byte(fmt.Sprintf(`{"/federation":{%s,%q:%s}}`, last, field, identity)), "peer"); err == nil {
					t.Fatalf("accepted malformed current identity %s", identity)
				}
			}
			replay, err := parseCephFSMirrorPeerReplay([]byte(fmt.Sprintf(`{"/federation":{%s,%q:{"id":2,"name":"backup-2"}}}`, last, field)), "peer")
			if err != nil || replay.Current != (cephfsmirror.Snapshot{ID: 2, Name: "backup-2"}) || replay.CurrentField != field || replay.Last != (cephfsmirror.Snapshot{ID: 1, Name: "backup-1"}) {
				t.Fatalf("native spelling lost identity: %+v %v", replay, err)
			}
		})
	}
	if _, err := parseCephFSMirrorPeerReplay([]byte(fmt.Sprintf(`{"/federation":{%s,"current_syncing_snap":{"id":2,"name":"backup-2"},"current_sycning_snap":{"id":3,"name":"different"}}}`, last)), "peer"); err == nil {
		t.Fatal("accepted conflicting native spellings")
	}
	replay, err := parseCephFSMirrorPeerReplay([]byte(fmt.Sprintf(`{"/federation":{%s}}`, last)), "peer")
	if err != nil || replay.CurrentField != "" || replay.Current != (cephfsmirror.Snapshot{}) {
		t.Fatalf("missing identity was fabricated: %+v %v", replay, err)
	}
}

func TestCephFSMirrorPathCutBytes(t *testing.T) {
	const prefix = `{"/federation":{"state":"idle","snaps_synced":2,"last_synced_snap":{"id":3,"name":"backup-2"`
	parse := func(field string) cephFSMirrorReplay {
		t.Helper()
		replay, err := parseCephFSMirrorPeerReplay([]byte(prefix+field+`}}}`), "peer")
		if err != nil {
			t.Fatal(err)
		}
		return replay
	}
	absent := parse("")
	reported := parse(`,"sync_bytes":51200`)
	if got, err := absent.pathCutBytes(absent, false); err != nil || got != "unreported" {
		t.Fatalf("older peer without per-snapshot bytes: %q, %v", got, err)
	}
	if _, err := absent.pathCutBytes(absent, true); err == nil {
		t.Error("accepted missing bytes on a daemon that reports them")
	}
	if _, err := absent.pathCutBytes(reported, false); err == nil {
		t.Error("accepted disappearing bytes")
	}
	if _, err := parseCephFSMirrorPeerReplay([]byte(prefix+`},"sync_bytes":51200}}`), "peer"); err == nil {
		t.Error("accepted bytes in the wrong object")
	}
	for _, required := range []bool{false, true} {
		for _, raw := range []string{`51200`, `"50 KiB"`} {
			if got, err := parse(`,"sync_bytes":`+raw).pathCutBytes(reported, required); err != nil || got != raw {
				t.Errorf("rejected %s: %q, %v", raw, got, err)
			}
		}
		for _, raw := range []string{`null`, `0`, `-1`, `51199`, `"51 KiB"`, `"51200"`, `{}`, `true`} {
			if _, err := parse(`,"sync_bytes":`+raw).pathCutBytes(absent, required); err == nil {
				t.Errorf("accepted sync_bytes %s (required=%v)", raw, required)
			}
		}
	}
}
