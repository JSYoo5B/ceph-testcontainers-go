//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package cephfs_test

import (
	"fmt"
	"strings"
	"testing"
)

// flockOps parses a dump_ops_in_flight holding one setfilelock of client 4321
// with tid 7 and the given rule, type, wait flag, inode and flag point.
func flockOps(t *testing.T, rule, kind, wait int, inode uint64, flag string) []mdsRequestOp {
	t.Helper()
	raw := fmt.Sprintf(`{"ops":[{"description":"client_request(client.4321:7 setfilelock rule %d, type %d, owner 1, pid 9, start 0, length 0, wait %d #0x%x 2026-11-01T00:00:00.000000+0000 caller_uid=0, caller_gid=0{})","duration":0.01,
"type_data":{"flag_point":%q,"reqid":{"entity":{"type":"client","num":4321},"tid":7},"events":[{"event":"initiated"},{"event":%q}]}}]}`, rule, kind, wait, inode, flag, flag)
	ops, err := parseMDSRequestOps([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return ops
}

func TestFlockRequestIdentity(t *testing.T) {
	w := flockWait{client: 4321, rule: 2, inode: 0x10000000001}
	for name, change := range map[string]func(*mdsRequestOp){
		"other tid":      func(op *mdsRequestOp) { op.TypeData.ReqID.TID++ },
		"missing tid":    func(op *mdsRequestOp) { op.TypeData.ReqID.TID = 0 },
		"other client":   func(op *mdsRequestOp) { op.TypeData.ReqID.Entity.Num++ },
		"missing client": func(op *mdsRequestOp) { op.TypeData.ReqID.Entity.Num = 0 },
		"missing type":   func(op *mdsRequestOp) { op.TypeData.ReqID.Entity.Type = "" },
		"missing reqid":  func(op *mdsRequestOp) { *op = mdsRequestOp{Description: op.Description} },
		"no description": func(op *mdsRequestOp) { op.Description = "" },
		"no text tid":    func(op *mdsRequestOp) { op.Description = strings.Replace(op.Description, ":7 ", ": ", 1) },
		"both tids zero": func(op *mdsRequestOp) {
			op.TypeData.ReqID.TID = 0
			op.Description = strings.Replace(op.Description, ":7 ", ":0 ", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			ops := flockOps(t, 2, 2, 1, w.inode, flockWaitingStage)
			change(&ops[0])
			if err := validateFlockOps(ops); err == nil {
				t.Error("invalid sample admitted to disappearance poll")
			}
			if seen, found, waiting := w.find(ops); found || waiting {
				t.Errorf("invalid request satisfied wait: %+v", seen)
			}
		})
	}
	if _, err := parseMDSRequestOps([]byte(`{"ops":[null]}`)); err == nil {
		t.Error("null row accepted as evidence of absence")
	}
	for _, sample := range []string{`{"ops":[]}`, `{"ops":[{"description":"peer_request(mds.1:9)"}]}`} {
		ops, err := parseMDSRequestOps([]byte(sample))
		if err != nil {
			t.Fatal(err)
		}
		if err := validateFlockOps(ops); err != nil {
			t.Fatal(err)
		}
		if _, present := findMDSRequest(ops, w.client, "setfilelock", 0); present {
			t.Errorf("unrelated sample held a lock: %s", sample)
		}
	}
	ops := flockOps(t, 2, 2, 1, w.inode, flockWaitingStage)
	if err := validateFlockOps(ops); err != nil {
		t.Fatal(err)
	}
	if _, present := findMDSRequest(ops, w.client, "setfilelock", 0); !present {
		t.Error("valid waiter treated as gone")
	}
	ops[0].Description = strings.Replace(ops[0].Description, " setfilelock ", " lookup setfilelock ", 1)
	if _, found, waiting := w.find(ops); found || waiting {
		t.Error("operation name inside the arguments matched a waiter")
	}
}

func TestFlockWaitRequiresTheWaitingStage(t *testing.T) {
	w := flockWait{client: 4321, rule: 2, inode: 0x10000000001}
	// The sampled stage of the failure in issue 378 is not waiting yet; the
	// next sample is.
	sequence := [][]mdsRequestOp{
		nil,
		flockOps(t, 2, 2, 1, w.inode, "acquired locks"),
		flockOps(t, 2, 2, 1, w.inode, flockWaitingStage),
	}
	var ready int
	for i, ops := range sequence {
		if _, _, waiting := w.find(ops); waiting {
			ready = i
			break
		}
	}
	if ready != 2 {
		t.Fatalf("the poll became ready at sample %d, want 2 (the waiting stage)", ready)
	}
	seen, found, waiting := w.find(sequence[1])
	if !found || waiting || seen.flagPoint != "acquired locks" || seen.tid != 7 {
		t.Fatalf("the earlier stage: %+v found=%t waiting=%t", seen, found, waiting)
	}
}

func TestFlockWaitNeverAdmitsAnotherRequest(t *testing.T) {
	w := flockWait{client: 4321, rule: 2, inode: 0x10000000001}
	for name, ops := range map[string][]mdsRequestOp{
		"fcntl rule":   flockOps(t, 1, 2, 1, w.inode, flockWaitingStage),
		"shared lock":  flockOps(t, 2, 1, 1, w.inode, flockWaitingStage),
		"non-blocking": flockOps(t, 2, 2, 0, w.inode, flockWaitingStage),
		"other inode":  flockOps(t, 2, 2, 1, w.inode+1, flockWaitingStage),
	} {
		seen, found, waiting := w.find(ops)
		if found || waiting {
			t.Errorf("%s satisfied the wait: %+v", name, seen)
		}
		if seen.tid != 7 {
			t.Errorf("%s: the mismatching request is not kept for the timeout report: %+v", name, seen)
		}
	}
	other := flockWait{client: 1234, rule: 2, inode: w.inode}
	if _, found, waiting := other.find(flockOps(t, 2, 2, 1, w.inode, flockWaitingStage)); found || waiting {
		t.Error("another client's request satisfied the wait")
	}
	// A request that stays at an earlier stage never becomes ready.
	for range 3 {
		if _, _, waiting := w.find(flockOps(t, 2, 2, 1, w.inode, "acquired locks")); waiting {
			t.Fatal("a request that never reached the waiting stage was ready")
		}
	}
}
