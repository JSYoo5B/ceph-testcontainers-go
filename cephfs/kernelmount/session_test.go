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

// mountWithSessions is a confirmed mount with the host name "mount" on a
// filesystem whose MDS ranks report sessions.
func mountWithSessions(sessions ...session.Session) (*Container, *ownerHelper) {
	h := &ownerHelper{calls: map[string]int{}, replies: map[string]string{
		"observe":  `{"status":"ok","state":"present","current":{"point":"/run/ctg-kernel-clients/mounts/record"},"holders":[]}`,
		"annotate": `{"status":"ok"}`,
	}}
	c := &Container{Container: h, RecordID: "record", confirmed: true, sessions: func(context.Context) ([]session.Session, error) { return sessions, nil }}
	c.Mount.Hostname = "mount"
	return c, h
}

// TestSessionsOfOneClientAreOneClient counts the sessions that one kernel
// client has with two MDS ranks once, and returns the one of the lowest rank.
func TestSessionsOfOneClientAreOneClient(t *testing.T) {
	c, h := mountWithSessions(
		session.Session{Rank: 1, ID: 4301, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"},
		session.Session{Rank: 0, ID: 4205, State: "open", Address: "172.19.0.1:0/3", Hostname: "other"},
		session.Session{Rank: 0, ID: 4301, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"},
	)
	if err := c.locateSession(t.Context()); err != nil || c.Mount.SessionID != 4301 || c.Mount.SessionAddress != "172.19.0.1:0/7" || h.calls["annotate"] != 1 {
		t.Fatalf("located session %d at %s with %v, %v", c.Mount.SessionID, c.Mount.SessionAddress, h.calls, err)
	}
	if got, err := c.CurrentSession(t.Context()); err != nil || got.Rank != 0 || got.ID != 4301 {
		t.Fatalf("current session %+v, %v", got, err)
	}
}

// TestSessionsOfTwoClientsAreRefused refuses two kernel clients that report
// the mount's host name, whether their IDs or only their addresses differ.
func TestSessionsOfTwoClientsAreRefused(t *testing.T) {
	own := session.Session{Rank: 0, ID: 4301, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"}
	for name, other := range map[string]session.Session{
		"another ID":      {Rank: 1, ID: 4302, State: "open", Address: "172.19.0.1:0/7", Hostname: "mount"},
		"another address": {Rank: 1, ID: 4301, State: "open", Address: "172.19.0.1:0/8", Hostname: "mount"},
	} {
		t.Run(name, func(t *testing.T) {
			c, h := mountWithSessions(own, other)
			if err := c.locateSession(t.Context()); err == nil || c.Mount.SessionID != 0 || h.calls["annotate"] != 0 {
				t.Errorf("located session %d with %v, %v", c.Mount.SessionID, h.calls, err)
			}
			if got, err := c.CurrentSession(t.Context()); err == nil {
				t.Errorf("current session %+v", got)
			}
		})
	}
}

// TestTerminateRetriesAfterInaccessibleRecord keeps the helper while the
// owner record cannot be read, and unmounts once it can.
func TestTerminateRetriesAfterInaccessibleRecord(t *testing.T) {
	c, h := mountWithSessions()
	h.replies["umount"] = `{"status":"ok","outcome":"inaccessible","detail":"the owner record cannot be read"}`
	var unresolved *kernelclient.UnresolvedError
	if err := c.Terminate(t.Context()); !errors.As(err, &unresolved) || len(unresolved.Resources) != 1 || unresolved.Resources[0].Outcome != kernelclient.OutcomeInaccessible || h.calls["terminate"] != 0 {
		t.Fatalf("unreadable record: %v, %v", err, h.calls)
	}
	h.replies["umount"] = `{"status":"ok","outcome":"released"}`
	if err := c.Terminate(t.Context()); err != nil || h.calls["umount"] != 2 || h.calls["terminate"] != 1 {
		t.Fatalf("readable record: %v, %v", err, h.calls)
	}
}
