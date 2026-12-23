package kernelclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestClusterFSID(t *testing.T) {
	const id = "33ddbff6-1234-4567-89ab-0123456789ab"
	for _, op := range []string{"map kernel RBD image", "mount CephFS through the kernel"} {
		for name, tc := range map[string]struct {
			output, want string
			failure      error
		}{
			"valid":     {`{"fsid":"` + id + `"}`, id, nil},
			"malformed": {"{", "", nil},
			"missing":   {"{}", "", nil},
			"null":      {`{"fsid":null}`, "", nil},
			"alias":     {`{"FSID":"` + id + `"}`, "", nil},
			"duplicate": {`{"fsid":"` + id + `","fsid":"` + id + `"}`, "", nil},
			"invalid":   {`{"fsid":"bad"}`, "", nil},
			"nil UUID":  {`{"fsid":"00000000-0000-0000-0000-000000000000"}`, "", nil},
			"cancelled": {"", "", context.Canceled},
			"failed":    {"", "", ceph.ErrNativeFailure},
		} {
			t.Run(op+"/"+name, func(t *testing.T) {
				got, err := ClusterFSID(t.Context(), op, func(ctx context.Context, args ...string) ([]byte, error) {
					if ctx != t.Context() || !slices.Equal(args, []string{"fsid", "--format", "json"}) {
						t.Fatalf("unexpected FSID command %v or context", args)
					}
					return []byte(tc.output), tc.failure
				})
				if got != tc.want || (err == nil) != (tc.want != "") {
					t.Fatalf("FSID %q, error %v", got, err)
				}
				if err != nil && (!strings.HasPrefix(err.Error(), op+": ") || tc.failure != nil && !errors.Is(err, tc.failure)) {
					t.Errorf("lost operation or cause: %v", err)
				}
			})
		}
	}
}

// admissionHelper records the supervised command and supplies one child result.
type admissionHelper struct {
	testcontainers.Container
	commands [][]string
	code     int
	reply    []byte
}

func (h *admissionHelper) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	h.commands = append(h.commands, args)
	return h.code, bytes.NewReader(h.reply), nil
}

func TestAdmit(t *testing.T) {
	for client, fixture := range map[Client]struct{ op, action, label string }{
		RBD:    {"map kernel RBD image", "mapped", "kernel RBD probe"},
		CephFS: {"mount CephFS through the kernel", "mounted", "kernel CephFS probe"},
	} {
		report := func(state State, cause Cause) string {
			p := Probe{Client: client}
			for _, k := range Gates(client) {
				g := Gate{Key: k, State: Observed}
				if k == GatePrivileges {
					g.State, g.Cause = state, cause
				}
				p.Gates = append(p.Gates, g)
			}
			data, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			return string(data)
		}
		valid := report(Observed, "")
		refusal := "; nothing was " + fixture.action + " and no module was requested"
		for name, tc := range map[string]struct {
			output            string
			supervisor, child int
			want              string
			kind              error
		}{
			"ready":                         {valid, 0, 0, "", nil},
			"nonzero with valid output":     {valid, 0, 7, "probe: python3 exited 7", ceph.ErrNativeFailure},
			"nonzero with malformed output": {"{", 0, 7, "probe: python3 exited 7", ceph.ErrNativeFailure},
			"malformed":                     {"{", 0, 0, "invalid kernel client probe output", nil},
			"unavailable":                   {report(Unavailable, CauseNoSysAdmin), 0, 0, string(client.Public(GatePrivileges)) + " is unavailable (no-sys-admin)" + refusal, ceph.ErrEnvironmentUnavailable},
			"unknown":                       {report(Unknown, CauseUnreadable), 0, 0, string(client.Public(GatePrivileges)) + " is unknown (unreadable)" + refusal, ceph.ErrNativeFailure},
			"missing python":                {"", 127, 0, fixture.label, ceph.ErrImageCapability},
		} {
			t.Run(string(client)+"/"+name, func(t *testing.T) {
				h := &admissionHelper{code: tc.supervisor, reply: clustertest.QuorumEnvelope([]byte(tc.output), nil, tc.child, false, false)}
				err := client.Admit(t.Context(), fixture.op, h)
				if (err == nil) != (tc.want == "") || err != nil && (!strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), fixture.op)) {
					t.Fatalf("Admit returned %v, want %q", err, tc.want)
				}
				if tc.child != 0 {
					if exit, ok := errors.AsType[*ceph.NativeFailure](err); !ok || exit.ExitCode != tc.child || exit.Program != "python3" {
						t.Fatalf("missing native exit: %v", err)
					}
				}
				if tc.kind != nil && !errors.Is(err, tc.kind) {
					t.Errorf("missing %v: %v", tc.kind, err)
				}
				if name == "unknown" || name == "unavailable" {
					op, ok := errors.AsType[*ceph.OperationError](err)
					gate, found := errors.AsType[*kernelclient.GateError](err)
					expectedCause := CauseNoSysAdmin
					if name == "unknown" {
						expectedCause = CauseUnreadable
					}
					wantKey := map[Client]kernelclient.GateKey{RBD: kernelclient.GateRBDPrivileges, CephFS: kernelclient.GateCephFSPrivileges}[client]
					if !ok || !found || gate.Key != wantKey || op.Capability != string(wantKey) || string(gate.State) != name || gate.Cause != string(expectedCause) {
						t.Fatalf("missing gate: %v", err)
					}
				}
				if len(h.commands) != 1 {
					t.Fatalf("got %d commands, want only the probe", len(h.commands))
				}
				args := h.commands[0]
				if len(args) < 6 || !clustertest.Supervised(args) || !slices.Equal(args[6:], ProbeCommand(client)) {
					t.Fatal("unexpected supervised probe")
				}
				seconds, err := strconv.ParseFloat(args[5], 64)
				if err != nil || seconds <= 29 || seconds > 30 || args[3] != "65536" || args[4] != "8192" {
					t.Errorf("probe limits %v", args[3:6])
				}
			})
		}
		t.Run(string(client)+"/cancelled", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			h := new(admissionHelper)
			if err := client.Admit(ctx, fixture.op, h); !errors.Is(err, context.Canceled) || len(h.commands) != 0 {
				t.Fatalf("cancelled probe: %v, commands %d", err, len(h.commands))
			}
		})
	}
}
