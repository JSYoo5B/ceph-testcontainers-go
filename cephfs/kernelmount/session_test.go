package kernelmount

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// ownerHelper answers each owner.py action with its canned reply and counts
// the actions.
type ownerHelper struct {
	testcontainers.Container
	replies map[string]string
	calls   map[string]int
}

func (h *ownerHelper) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if cmd := args[min(6, len(args)):]; clustertest.Supervised(args) && len(cmd) > 4 && h.replies[cmd[4]] != "" {
		h.calls[cmd[4]]++
		return 0, bytes.NewReader(clustertest.QuorumEnvelope([]byte(h.replies[cmd[4]]), nil, 0, false, false)), nil
	}
	return 1, nil, errors.New("unexpected helper command")
}

func (h *ownerHelper) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	h.calls["terminate"]++
	return nil
}

// Container is comparable in v1.4.0: a field that is not would break a
// consumer's map key without an entry in the API catalogue.
var _ map[Container]struct{}

// TestSessionsOfOneClientAreOneClient counts the sessions that one kernel
// client has with two MDS ranks once, and returns the one of the lowest rank.
func TestSessionsOfOneClientAreOneClient(t *testing.T) {
	sessions := []session.Session{
		{Rank: 1, ID: 4301, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"},
		{Rank: 0, ID: 4205, State: "open", Address: "172.19.0.1:0/3", Hostname: "other"},
		{Rank: 0, ID: 4301, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"},
	}
	if got := clients(sessions, "mount"); len(got) != 1 || got[0] != sessions[2] {
		t.Fatalf("clients %+v, want the session of rank 0", got)
	}
	if got, err := currentSession(sessions, "mount"); err != nil || got != sessions[2] {
		t.Fatalf("current session %+v, %v; want the one of rank 0", got, err)
	}
	sessions[2].State = "stale"
	if got, err := currentSession(sessions, "mount"); err != nil || got != sessions[0] {
		t.Fatalf("current session %+v, %v; want the open one of rank 1", got, err)
	}
}

// TestSessionsOfTwoClientsStayTwo keeps two kernel clients that report the
// mount's host name apart, whether their IDs or only their addresses differ.
func TestSessionsOfTwoClientsStayTwo(t *testing.T) {
	own := session.Session{Rank: 0, ID: 4301, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"}
	for name, other := range map[string]session.Session{
		"another ID":      {Rank: 1, ID: 4302, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"},
		"another address": {Rank: 1, ID: 4301, State: "open", Address: "172.19.0.1:0/8", Hostname: "mount"},
	} {
		t.Run(name, func(t *testing.T) {
			sessions := []session.Session{own, other}
			if got := clients(sessions, "mount"); len(got) != 2 {
				t.Errorf("clients %+v, want both", got)
			}
			if got, err := currentSession(sessions, "mount"); err == nil {
				t.Errorf("current session %+v, want a refusal", got)
			}
		})
	}
}

// TestTerminateRetriesAfterInaccessibleRecord keeps the helper while the
// owner record cannot be read, and unmounts once it can.
func TestTerminateRetriesAfterInaccessibleRecord(t *testing.T) {
	h := &ownerHelper{calls: map[string]int{}, replies: map[string]string{
		"umount": `{"status":"ok","outcome":"inaccessible","detail":"the owner record cannot be read"}`,
	}}
	c := &Container{Container: h, RecordID: "record", confirmed: true}
	var unresolved *kernelclient.UnresolvedError
	if err := c.Terminate(t.Context()); !errors.As(err, &unresolved) || len(unresolved.Resources) != 1 || unresolved.Resources[0].Outcome != kernelclient.OutcomeInaccessible || h.calls["terminate"] != 0 {
		t.Fatalf("unreadable record: %v, %v", err, h.calls)
	}
	h.replies["umount"] = `{"status":"ok","outcome":"released"}`
	if err := c.Terminate(t.Context()); err != nil || h.calls["umount"] != 2 || h.calls["terminate"] != 1 {
		t.Fatalf("readable record: %v, %v", err, h.calls)
	}
}
