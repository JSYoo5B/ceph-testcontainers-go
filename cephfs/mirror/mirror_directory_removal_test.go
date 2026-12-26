package mirror

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/moby/moby/api/pkg/stdcopy"

	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Native CLI/schema orchestration uses the production receipt and old peer
// fake. Only private original-template attestation uses the existing callback
// seam; public Begin separately rejects missing original templates. No native
// FSID is adopted in production and no runtime test helper is exported.
type directoryRemovalControlFake struct {
	legacy   bool
	keyError error
	*peerRemovalControlFake
	directories                     []string
	policyOverride, mappingOverride string
	removeError, addError           error
	addExitCode                     int
	applyRemoval, applyAdd          bool
	removals, adds                  int
	hook                            func(*directoryRemovalControlFake, []string)

	// states is the native dirmap reply of other tracked paths; with it set,
	// an untracked path answers ENOENT.
	states map[string]string
}

func (f *directoryRemovalControlFake) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, f.Exec)
	}
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	a := args
	if len(a) >= 3 && a[0] == "ceph" && a[1] == "--connect-timeout" {
		a = a[3:]
	}
	if f.hook != nil {
		f.hook(f, a)
	}
	var out string
	switch {
	case len(a) == 5 && a[0] == "rados" && a[3] == "listomapkeys":
		if f.keyError != nil {
			return 0, nil, f.keyError
		}
		for _, dir := range f.directories {
			out += "dir_map_" + dir + "\n"
		}
	case slices.Equal(a, []string{"fs", "snapshot", "mirror", "ls", "source"}):
		out = f.policyOverride
		if out == "" {
			out = "["
			for i, path := range f.directories {
				if i > 0 {
					out += ","
				}
				out += `"` + path + `"`
			}
			out += "]"
		}
	case len(a) == 6 && slices.Equal(a[:5], []string{"fs", "snapshot", "mirror", "dirmap", "source"}) && (a[5] != "/owned" || f.legacy) && f.states != nil && !slices.Contains(f.directories, a[5]):
		f.calls = append(f.calls, slices.Clone(args))
		return 2, directoryRemovalStderr("Error ENOENT: " + a[5] + " is not tracked\n"), nil
	case len(a) == 6 && slices.Equal(a[:5], []string{"fs", "snapshot", "mirror", "dirmap", "source"}) && (a[5] == "/owned" || slices.Contains(f.directories, a[5])):
		if a[5] == "/owned" {
			out = f.mappingOverride
		}
		if state, ok := f.states[a[5]]; ok && out == "" {
			out = state
		}
		if out == "" {
			out = `{"state":"mapped","instance_id":"4262","last_shuffled":0}`
		}
	case slices.Equal(a, []string{"service", "dump", "--format", "json"}):
		out = `{"services":{"cephfs-mirror":{"daemons":{"100":{"metadata":{"id":""}},"101":{"metadata":{"id":""}}}}}}`
	case slices.Equal(a, []string{"fs", "snapshot", "mirror", "daemon", "status"}):
		out = `[{"daemon_id":100,"filesystems":[{"name":"source","peers":[{"uuid":"` + cephFSObserverDraftPeer + `"}]}]},{"daemon_id":101,"filesystems":[{"name":"source","peers":[{"uuid":"` + cephFSObserverDraftPeer + `"}]}]}]`
	case slices.Equal(a, []string{"fs", "snapshot", "mirror", "show", "distribution", "source"}):
		out = `{"mapping":{"4262":"1 directories","4266":"0 directories"}}`
	case len(a) == 6 && slices.Equal(a[:5], []string{"fs", "snapshot", "mirror", "remove", "source"}):
		f.removals++
		if f.applyRemoval {
			f.directories = slices.DeleteFunc(f.directories, func(name string) bool { return name == a[5] })
		}
		if f.removeError != nil {
			return 0, nil, f.removeError
		}
		out = "{}"
	case len(a) == 6 && slices.Equal(a[:5], []string{"fs", "snapshot", "mirror", "add", "source"}):
		f.adds++
		if f.applyAdd {
			f.directories = append(f.directories, a[5])
		}
		if f.addExitCode != 0 {
			return f.addExitCode, directoryRemovalStderr("Error EINVAL: directory refused"), nil
		}
		if f.addError != nil {
			return 0, nil, f.addError
		}
		out = "{}"
	default:
		return f.peerRemovalControlFake.Exec(ctx, args, opts...)
	}
	f.calls = append(f.calls, slices.Clone(args))
	return 0, cephFSObserverDraftStream(out), nil
}

type directoryRemovalDaemonFake struct {
	*peerRemovalDaemonFake
	stats      string
	statsError error
	statsHook  func(*directoryRemovalDaemonFake)
}

func (f *directoryRemovalDaemonFake) IsRunning() bool { return f.state.Running }

func (f *directoryRemovalDaemonFake) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, f.Exec)
	}
	if slices.Equal(args, []string{"ceph", "--admin-daemon", "/var/run/ceph/cephfs-mirror.asok", "fs", "mirror", "peer", "status", "source@1", cephFSObserverDraftPeer}) {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		f.calls = append(f.calls, slices.Clone(args))
		if f.statsHook != nil {
			f.statsHook(f)
		}
		if f.statsError != nil {
			return 0, nil, f.statsError
		}
		return 0, cephFSObserverDraftStream(f.stats), nil
	}
	return f.peerRemovalDaemonFake.Exec(ctx, args, opts...)
}

const directoryRemovalTracked = `{"/owned":{"state":"idle","snaps_synced":1,"snaps_deleted":0,"snaps_renamed":0}}`

func newDirectoryRemovalFixture() (*Container, *directoryRemovalControlFake, *peerRemovalControlFake, *directoryRemovalDaemonFake, *directoryRemovalDaemonFake) {
	m, source, destination, a, b := newPeerRemovalFixture()
	s := &directoryRemovalControlFake{peerRemovalControlFake: source, directories: []string{"/owned"}, applyRemoval: true, applyAdd: true}
	da := &directoryRemovalDaemonFake{peerRemovalDaemonFake: a, stats: directoryRemovalTracked}
	db := &directoryRemovalDaemonFake{peerRemovalDaemonFake: b, stats: `{}`}
	m.pair.source.Container = s
	m.roster.daemons[0].Container, m.roster.daemons[1].Container = da, db
	m.directories.generations = map[string]uint64{"/owned": 1}
	return m, s, destination, da, db
}

func beginDirectoryRemovalFixture(t *testing.T) (*DirectoryRemoval, *Container, *directoryRemovalControlFake, *peerRemovalControlFake, *directoryRemovalDaemonFake, *directoryRemovalDaemonFake) {
	t.Helper()
	m, s, d, a, b := newDirectoryRemovalFixture()
	r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
	if err != nil || r == nil {
		t.Fatalf("strict directory preflight: %v", err)
	}
	return r, m, s, d, a, b
}

func TestCephFSDirectoryRemovalProductionExactCycleRelease(t *testing.T) {
	r, m, s, _, a, b := beginDirectoryRemovalFixture(t)
	if m.ops.directoryRemoval != r || s.removals != 1 || m.ops.peerRemoval != nil || m.peer.id != cephFSObserverDraftPeer || m.directories.owned["/owned"] {
		t.Fatal("directory intent altered peer ownership or failed to retain path")
	}
	for _, stats := range []string{
		directoryRemovalTracked,
		`{"/owned":{"state":"failed","failure_reason":"copy","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0}}`,
		`{"/owned":{"state":"syncing","current_syncing_snap":{"id":7,"name":"checkpoint"},"snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0}}`,
		// Umbrella nests the same entry under metrics and the peer.
		umbrellaPeerStatus(directoryRemovalTracked),
	} {
		a.stats = stats
		st, err := r.Status(t.Context())
		if err != nil || !st.PolicyRemoved || st.Released || st.Daemons["a"].State != "tracked" || st.Daemons["b"].State != "released" {
			t.Fatalf("entry state incorrectly proved release: %+v %v", st, err)
		}
	}
	a.stats, b.stats = `{}`, directoryRemovalTracked
	st, err := r.Status(t.Context())
	if err != nil || st.Released || st.Daemons["b"].State != "tracked" {
		t.Fatalf("checked mapped owner only: %+v %v", st, err)
	}
	// An Umbrella reply without the directory releases it as the flat {} does.
	b.stats = `{"metrics":{}}`
	st, err = r.WaitReleased(t.Context())
	if err != nil || !st.Released || !st.PolicyRemoved || !r.completed || st.Directory != "/owned" || st.PeerID != cephFSObserverDraftPeer || st.SourceFilesystemID != 1 || st.DestinationFilesystemID != 2 || len(st.Daemons) != 2 {
		t.Fatalf("normal original cohort release: %+v %v", st, err)
	}
	for _, report := range st.Daemons {
		if report.State != "released" || report.ContainerID == "" || report.InstanceID == "" || report.Problem != "" {
			t.Fatalf("lost original identity: %+v", report)
		}
	}
}

func TestCephFSDirectoryRemovalProductionPreflightNeverMutatesInvalidOwnership(t *testing.T) {
	cases := []string{"public-missing-template", "owned-path", "generation", "zero-daemons", "stopped", "paused", "restarting", "dead", "missing-original-fs", "missing-source-auth", "missing-pool", "mapping", "foreign-owner", "absent-policy", "owner-path-absent", "malformed-peer-stats", "foreign-watcher", "peer-missing", "peer-command-missing"}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			m, s, _, a, _ := newDirectoryRemovalFixture()
			switch name {
			case "owned-path":
				delete(m.directories.owned, "/owned")
			case "generation":
				delete(m.directories.generations, "/owned")
			case "zero-daemons":
				m.roster.daemons = nil
			case "stopped":
				a.state.Running = false
			case "paused":
				a.state.Paused = true
			case "restarting":
				a.state.Restarting = true
			case "dead":
				a.state.Dead = true
			case "missing-original-fs":
				m.pair.sourceFilesystemID = 0
			case "missing-source-auth":
				m.pair.sourceClient = ""
			case "missing-pool":
				m.pair.metadataPool = ""
			case "mapping":
				s.mappingOverride = `{"state":"mapping"}`
			case "foreign-owner":
				s.mappingOverride = `{"state":"mapped","instance_id":"999"}`
			case "absent-policy":
				s.directories = nil
			case "owner-path-absent":
				a.stats = `{}`
			case "malformed-peer-stats":
				a.stats = `null`
			case "foreign-watcher":
				s.watchers += "watcher=172.20.0.10:0/999 client.999 cookie=3\n"
			case "peer-missing":
				s.fsPeers = `{}`
			case "peer-command-missing":
				a.catalogPeer = false
			}
			var r *DirectoryRemoval
			var err error
			if name == "public-missing-template" {
				r, err = m.BeginDirectoryRemoval(t.Context(), "/owned")
			} else {
				r, err = m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
			}
			if r != nil || !errors.Is(err, errCephFSObservationGuard) || s.removals != 0 || m.ops.directoryRemoval != nil {
				t.Fatalf("invalid preflight mutated/retained intent: receipt=%v removals=%d error=%v", r, s.removals, err)
			}
		})
	}
}

func TestCephFSDirectoryRemovalProductionRetainsLostReplyAndNoAbsentResend(t *testing.T) {
	for _, applied := range []bool{true, false} {
		t.Run(map[bool]string{true: "applied", false: "not-applied"}[applied], func(t *testing.T) {
			m, s, _, a, _ := newDirectoryRemovalFixture()
			s.removeError, s.applyRemoval = errPeerRemovalTransport, applied
			s.hook = func(_ *directoryRemovalControlFake, args []string) {
				if len(args) == 6 && args[3] == "remove" && m.ops.directoryRemoval == nil {
					t.Fatal("native mutation preceded intent storage")
				}
			}
			r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
			if r == nil || !errors.Is(err, errPeerRemovalTransport) || m.ops.directoryRemoval != r || !m.directories.owned["/owned"] || s.removals != 1 {
				t.Fatalf("lost response discarded intent: %v %v", r, err)
			}
			s.removeError, s.applyRemoval = nil, true
			if !applied {
				// The policy still shows the path mapped: the first remove
				// may still wait in the MGR, so neither path sends another
				// and both report the native state.
				for _, retry := range []func() error{
					func() error { _, err := m.BeginDirectoryRemoval(t.Context(), "/owned"); return err },
					func() error { return m.RemoveDirectory(t.Context(), "/owned") },
				} {
					err := retry()
					if !errors.Is(err, errCephFSUncertainRemoval) || errors.Is(err, errCephFSObservationGuard) || !strings.Contains(err.Error(), "mapped") || s.removals != 1 || !m.directories.owned["/owned"] {
						t.Fatalf("uncertain remove resent or not reported: count=%d error=%v", s.removals, err)
					}
				}
				// The MGR applies the first remove later.
				s.directories = slices.DeleteFunc(s.directories, func(name string) bool { return name == "/owned" })
			}
			again, err := m.BeginDirectoryRemoval(t.Context(), "/owned")
			if err != nil || again != r || s.removals != 1 {
				t.Fatalf("retained path retry failed: same=%v count=%d error=%v", again == r, s.removals, err)
			}
			if err := m.RemoveDirectory(t.Context(), "/owned"); err != nil || s.removals != 1 {
				t.Fatalf("legacy same-path retry bypassed receipt: %v", err)
			}
			a.stats = `{}`
			st, err := r.WaitReleased(t.Context())
			if err != nil || !st.Released || s.removals != 1 {
				t.Fatalf("lost response could not observe original release: %+v %v", st, err)
			}
		})
	}
}

func TestCephFSDirectoryRemovalProductionPolicyRetryTransitions(t *testing.T) {
	for _, state := range []string{"unmapping", "mapping", "shuffling", "resolving", "stalled", "null"} {
		t.Run(state, func(t *testing.T) {
			m, s, _, _, _ := newDirectoryRemovalFixture()
			s.removeError, s.applyRemoval = errPeerRemovalTransport, false
			r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
			if r == nil || !errors.Is(err, errPeerRemovalTransport) {
				t.Fatal("missing retained native uncertainty")
			}
			s.removeError = nil
			s.mappingOverride = `{"state":"` + state + `"}`
			if state == "null" {
				s.mappingOverride = `{"state":null,"instance_id":"4262"}`
			}
			again, err := m.BeginDirectoryRemoval(t.Context(), "/owned")
			if again != r || err == nil || errors.Is(err, errCephFSObservationGuard) || s.removals != 1 || !m.directories.owned["/owned"] {
				t.Fatalf("ambiguous transition resent/adopted: %v %v", again, err)
			}
			s.mappingOverride = ""
			again, err = m.BeginDirectoryRemoval(t.Context(), "/owned")
			if again != r || !errors.Is(err, errCephFSUncertainRemoval) || s.removals != 1 {
				t.Fatalf("mapped policy after an uncertain remove resent it: %v", err)
			}
		})
	}
	r, m, s, _, _, _ := beginDirectoryRemovalFixture(t)
	s.directories = []string{"/owned"}
	again, err := m.BeginDirectoryRemoval(t.Context(), "/owned")
	if again != r || err == nil || s.removals != 1 {
		t.Fatal("acknowledged request repeated against stale MGR policy")
	}
}

func TestCephFSDirectoryRemovalProductionOverlapLegacyAndGenerations(t *testing.T) {
	r, m, s, _, a, _ := beginDirectoryRemovalFixture(t)
	for _, mutate := range []func() error{
		func() error { return m.AddDirectory(t.Context(), "/owned") },
		func() error { return m.AddDirectory(t.Context(), "/new") },
		func() error { _, err := m.AddDaemon(t.Context(), "new"); return err },
		func() error { return m.RebalanceDirectories(t.Context()) },
		func() error { return m.RemovePeer(t.Context(), cephFSObserverDraftPeer) },
		func() error { _, err := m.BeginPeerRemoval(t.Context(), cephFSObserverDraftPeer); return err },
		func() error { _, err := m.RebootstrapPeer(t.Context()); return err },
		func() error { _, err := m.BeginDirectoryRemoval(t.Context(), "/other"); return err },
		func() error { return m.RemoveDirectory(t.Context(), "/other") },
	} {
		if err := mutate(); !errors.Is(err, errCephFSObservationGuard) || s.adds != 0 || s.removals != 1 {
			t.Fatalf("pending explicit release allowed native overlap: %v", err)
		}
	}
	a.stats = `{}`
	if st, err := r.Status(t.Context()); err != nil || !st.Released {
		t.Fatalf("release failed: %+v %v", st, err)
	}
	before := m.directories.generations["/owned"]
	s.addError = errPeerRemovalTransport
	s.applyAdd = false
	if err := m.AddDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) || m.directories.generations["/owned"] != before {
		t.Fatal("failed native add advanced ownership generation")
	}
	if m.directories.owned["/owned"] || !r.superseded {
		t.Fatal("uncertain re-add adopted ownership or reused old cycle receipt")
	}
	if st, err := r.Status(t.Context()); st.Released || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatalf("old cycle receipt survived an uncertain re-add: %+v %v", st, err)
	}
	s.addError = nil
	s.applyAdd = true
	if err := m.AddDirectory(t.Context(), "/owned"); err != nil || m.directories.generations["/owned"] != before+1 || !m.directories.owned["/owned"] {
		t.Fatalf("owned re-add did not advance generation: %v", err)
	}
	if st, err := r.Status(t.Context()); st.Released || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatalf("old receipt adopted re-added path: %+v %v", st, err)
	}
	a.stats = directoryRemovalTracked
	newReceipt, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
	if err != nil || newReceipt == nil || newReceipt == r || newReceipt.generation != before+1 {
		t.Fatalf("new original registration reused old receipt: %v %v", newReceipt, err)
	}
	if st, err := r.Status(t.Context()); st.Released || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatalf("old receipt adopted later removal: %+v %v", st, err)
	}
	legacy, ls, _, _, _ := newDirectoryRemovalFixture()
	legacy.roster.daemons = nil
	legacy.directories.generations = nil
	if err := legacy.RemoveDirectory(t.Context(), "/owned"); err != nil || ls.removals != 1 || legacy.ops.directoryRemoval != nil || legacy.directories.owned["/owned"] {
		t.Fatalf("legacy zero-daemon contract changed: %v", err)
	}
	stopped, ss, _, sa, _ := newDirectoryRemovalFixture()
	sa.state.Running = false
	if err := stopped.RemoveDirectory(t.Context(), "/owned"); err != nil || ss.removals != 1 || stopped.ops.directoryRemoval != nil {
		t.Fatalf("legacy stopped-daemon contract changed: %v", err)
	}
}

func TestCephFSDirectoryRemovalProductionAppliedReaddReplyLossCannotReuseOldProof(t *testing.T) {
	r, m, s, _, a, _ := beginDirectoryRemovalFixture(t)
	a.stats = `{}`
	if st, err := r.WaitReleased(t.Context()); err != nil || !st.Released {
		t.Fatalf("initial release: %+v %v", st, err)
	}
	s.addError, s.applyAdd = errPeerRemovalTransport, true
	if err := m.AddDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) {
		t.Fatal("real-shaped re-add lost reply did not fail")
	}
	if !slices.Contains(s.directories, "/owned") || m.directories.owned["/owned"] || m.directories.generations["/owned"] != r.generation || !r.superseded {
		t.Fatal("uncertain re-add did not distinguish native application from private ownership")
	}
	// Even a stale MGR ls + empty async stats cannot resurrect the old proof.
	s.policyOverride = `[]`
	st, err := r.Status(t.Context())
	if st.Released || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatalf("old cycle was reused after applied re-add uncertainty: %+v %v", st, err)
	}
}

func TestCephFSDirectoryRemovalProductionOwnedRegistrationGenerations(t *testing.T) {
	m, s, _, _, _ := newDirectoryRemovalFixture()
	m.directories.generations = nil
	if err := m.AddDirectory(t.Context(), "/new"); err != nil || m.directories.generations["/new"] != 1 || !m.directories.owned["/new"] {
		t.Fatalf("acknowledged legacy add did not establish private generation: %v", err)
	}
	before := m.directories.generations["/new"]
	if err := m.RebalanceDirectories(t.Context()); err != nil || m.directories.generations["/new"] != before+1 || m.directories.generations["/owned"] != 1 || s.removals != 2 {
		t.Fatalf("acknowledged rebalance add did not advance current ownership: %v", err)
	}
	before = m.directories.generations["/new"]
	s.addError, s.applyAdd = errPeerRemovalTransport, false
	if err := m.RebalanceDirectories(t.Context()); !errors.Is(err, errPeerRemovalTransport) || m.directories.generations["/new"] != before {
		t.Fatalf("uncertain rebalance add adopted a registration: %v", err)
	}
}

func TestCephFSDirectoryRemovalProductionRechecksPolicyAndSessions(t *testing.T) {
	t.Run("policy-reappeared", func(t *testing.T) {
		r, _, s, _, a, _ := beginDirectoryRemovalFixture(t)
		a.stats = `{}`
		reads := 0
		s.hook = func(f *directoryRemovalControlFake, args []string) {
			if len(args) == 5 && args[3] == "ls" {
				reads++
				if reads == 2 {
					f.directories = []string{"/owned"}
				}
			}
		}
		st, err := r.Status(t.Context())
		if err != nil || st.PolicyRemoved || st.Released || r.completed {
			t.Fatalf("before-only policy absence proved release: %+v %v", st, err)
		}
	})
	t.Run("command-disappeared-after-stats", func(t *testing.T) {
		r, _, _, _, a, _ := beginDirectoryRemovalFixture(t)
		a.stats = `{}`
		a.statsHook = func(f *directoryRemovalDaemonFake) { f.catalogPeer = false }
		st, err := r.Status(t.Context())
		if st.Released || !errors.Is(err, errCephFSObservationGuard) {
			t.Fatalf("before-only catalog proved release: %+v %v", st, err)
		}
	})
	t.Run("owner-drift-before-mutation", func(t *testing.T) {
		m, s, _, _, _ := newDirectoryRemovalFixture()
		reads := 0
		s.hook = func(f *directoryRemovalControlFake, args []string) {
			if len(args) == 6 && args[3] == "dirmap" {
				reads++
				if reads == 2 {
					f.mappingOverride = `{"state":"mapped","instance_id":"4266"}`
				}
			}
		}
		r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
		if r != nil || !errors.Is(err, errCephFSObservationGuard) || s.removals != 0 || m.ops.directoryRemoval != nil {
			t.Fatalf("drifted owner mutated native policy: %v %v", r, err)
		}
	})
}

func TestCephFSDirectoryRemovalProductionCommonGuardRetainsFreshRetry(t *testing.T) {
	r, m, s, _, a, _ := beginDirectoryRemovalFixture(t)
	a.stats = `{}`
	r.scope.readClusters = func(context.Context) ([2]string, error) {
		return [2]string{}, errors.Join(cephFSObserveGuard("original-template quorum unavailable"), errPeerRemovalTransport)
	}
	st, err := r.WaitReleased(t.Context())
	if st.Released || !errors.Is(err, errCephFSObservationGuard) || !errors.Is(err, errPeerRemovalTransport) || m.ops.directoryRemoval != r || s.removals != 1 {
		t.Fatalf("common original attestation failure erased intent: %+v %v", st, err)
	}
	r.scope.readClusters = peerRemovalClusterReader
	st, err = r.WaitReleased(t.Context())
	if err != nil || !st.Released {
		t.Fatalf("fresh same-original environment failed retry: %+v %v", st, err)
	}
}

func TestCephFSDirectoryRemovalProductionSchemaIdentityAndCohortFailClosed(t *testing.T) {
	cases := []string{"null-policy", "policy-alias", "policy-duplicate", "stats-null", "stats-error", "stats-wrapper", "stats-malformed-unrelated", "stats-alias", "stats-duplicate", "stats-trailing",
		"stats-metrics-mixed", "stats-metrics-other-peer", "stats-metrics-extra-key", "stats-metrics-duplicate", "peer-MON-removed", "peer-MGR-removed", "peer-command-removed", "restart", "replacement", "watcher-retired", "foreign-watcher", "FSID", "filesystem", "metadata", "cohort-expansion", "cohort-retirement"}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			r, m, s, d, a, b := beginDirectoryRemovalFixture(t)
			a.stats = `{}`
			switch name {
			case "null-policy":
				s.policyOverride = `null`
			case "policy-alias":
				s.policyOverride = `["/owned/../owned"]`
			case "policy-duplicate":
				s.policyOverride = `["/other","/other"]`
			case "stats-null":
				a.stats = `null`
			case "stats-error":
				a.stats = `{"error":"ENOENT"}`
			case "stats-wrapper":
				a.stats = `{"stats":{}}`
			case "stats-malformed-unrelated":
				a.stats = `{"/other":{"state":"idle"}}`
			case "stats-alias":
				a.stats = strings.Replace(directoryRemovalTracked, "/owned", "/owned/../owned", 1)
			case "stats-duplicate":
				a.stats = `{"/other":{"state":"idle","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0},"/other":{"state":"idle","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0}}`
			case "stats-trailing":
				a.stats = `{} {}`
			case "stats-metrics-mixed":
				a.stats = `{"metrics":{},"/owned":{"state":"idle","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0}}`
			case "stats-metrics-other-peer":
				a.stats = `{"metrics":{"/other":{"peer":{"another-peer":{"state":"idle","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0}}}}}`
			case "stats-metrics-extra-key":
				a.stats = strings.Replace(umbrellaPeerStatus(`{"/other":{"state":"idle","snaps_synced":0,"snaps_deleted":0,"snaps_renamed":0}}`), `{"peer":`, `{"rate":1,"peer":`, 1)
			case "stats-metrics-duplicate":
				a.stats = `{"metrics":{"/other":{"peer":{}},"/other":{"peer":{}}}}`
			case "peer-MON-removed":
				s.fsPeers = `{}`
			case "peer-MGR-removed":
				s.managerPeers = `{}`
			case "peer-command-removed":
				a.catalogPeer = false
			case "restart":
				a.state.StartedAt = "2026-10-07T01:00:01Z"
			case "replacement":
				a.id = strings.Repeat("c", 64)
			case "watcher-retired":
				s.watchers = "watcher=172.20.0.9:0/5678 client.4266 cookie=2\n"
			case "foreign-watcher":
				s.watchers += "watcher=172.20.0.10:0/999 client.999 cookie=3\n"
			case "FSID":
				r.scope.readClusters = func(context.Context) ([2]string, error) {
					return [2]string{peerRemovalDestinationFSID, peerRemovalSourceFSID}, nil
				}
			case "filesystem":
				d.id++
			case "metadata":
				d.pool++
			case "cohort-expansion":
				m.roster.daemons = append(m.roster.daemons, &Daemon{Container: b, DaemonName: "new"})
			case "cohort-retirement":
				m.roster.daemons = m.roster.daemons[:1]
			}
			st, err := r.WaitReleased(t.Context())
			if st.Released || !errors.Is(err, errCephFSObservationGuard) || r.completed || m.ops.directoryRemoval != r || s.removals != 1 {
				t.Fatalf("original identity/schema adopted: %+v %v", st, err)
			}
		})
	}
}

func TestCephFSDirectoryRemovalProductionTransientQueriesFreshRetryAndCausalCancel(t *testing.T) {
	r, m, s, _, a, b := beginDirectoryRemovalFixture(t)
	a.stats, b.stats = `{}`, `{}`
	a.statsError = errPeerRemovalTransport
	st, err := r.Status(t.Context())
	if st.Released || !st.PolicyRemoved || !errors.Is(err, errPeerRemovalTransport) || errors.Is(err, errCephFSObservationGuard) || st.Daemons["a"].Problem == "" {
		t.Fatalf("query failure treated as release: %+v %v", st, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := make(chan struct{}, 1)
	// The gate request's deadline passes when Wait reads stats in its next
	// observation (or returns) without the request having taken the fixture
	// gate, not after 200 ms that a slow first observation can still spend.
	gateCtx := clustertest.NewSignalDeadline(t.Context())
	statsReads := 0 // touched only by the Wait goroutine
	a.statsHook = func(*directoryRemovalDaemonFake) {
		if statsReads++; statsReads > 1 {
			gateCtx.Expire()
		}
		select {
		case first <- struct{}{}:
		default:
		}
	}
	type observed struct {
		status DirectoryRemovalStatus
		err    error
	}
	done := make(chan observed, 1)
	go func() {
		current, err := r.WaitReleased(ctx)
		gateCtx.Expire()
		done <- observed{current, err}
	}()
	select {
	case <-first:
	case <-time.After(500 * time.Millisecond):
		cancel()
		<-done
		t.Fatal("public Wait never observed the known native failure")
	}
	gateErr := clusterutil.LockMutex(gateCtx, &m.mu)
	if gateErr != nil {
		cancel()
		<-done
		t.Fatal("public Wait held gate after known query failure", gateErr)
	}
	cancel()
	m.mu.Unlock()
	result := <-done
	st, err = result.status, result.err
	if st.Released || st.Directory != "/owned" || st.Daemons["a"].Problem == "" || !errors.Is(err, context.Canceled) || !errors.Is(err, errPeerRemovalTransport) {
		t.Fatalf("deadline/cause/report lost: %+v %v", st, err)
	}
	a.statsError = nil
	a.statsHook = nil
	st, err = r.WaitReleased(t.Context())
	if err != nil || !st.Released || m.ops.directoryRemoval != r || s.removals != 1 {
		t.Fatalf("fresh context could not recover same intent: %+v %v", st, err)
	}
}

func TestCephFSDirectoryRemovalProductionBeginQueuedBeforeMutation(t *testing.T) {
	for _, name := range []string{"fixture", "daemon"} {
		t.Run(name, func(t *testing.T) {
			m, s, _, a, _ := newDirectoryRemovalFixture()
			unlock := m.mu.Unlock
			if name == "fixture" {
				m.mu.Lock()
			} else {
				m.roster.daemons[0].mu.Lock()
				unlock = m.roster.daemons[0].mu.Unlock
			}
			locked := true
			defer func() {
				if locked {
					unlock()
				}
			}()
			beforeSelected := len(a.calls)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			type result struct {
				receipt *DirectoryRemoval
				err     error
			}
			done := make(chan result, 1)
			go func() {
				r, err := m.beginDirectoryRemoval(ctx, "/owned", peerRemovalClusterReader)
				done <- result{r, err}
			}()
			var got result
			select {
			case got = <-done:
			case <-time.After(500 * time.Millisecond):
				unlock()
				locked = false
				cancel()
				select {
				case <-done:
				case <-time.After(500 * time.Millisecond):
					t.Fatal("queued Begin did not join after unlock")
				}
				t.Fatalf("Begin ignored caller deadline on %s", name)
			}
			if got.receipt != nil || !errors.Is(got.err, context.DeadlineExceeded) || m.ops.directoryRemoval != nil || s.removals != 0 || len(a.calls) != beforeSelected || !m.directories.owned["/owned"] {
				t.Fatalf("queued preflight adopted/mutated original fixture: %+v", got)
			}
			if name == "fixture" && len(s.calls) != 0 {
				t.Fatal("queued fixture preflight reached native query")
			}
			unlock()
			locked = false
			r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
			if err != nil || r == nil || s.removals != 1 || m.ops.directoryRemoval != r {
				t.Fatalf("fresh-context Begin lost original fixture: %v %v", r, err)
			}
		})
	}
}

func TestCephFSDirectoryRemovalProductionBusyLocksAndPollRelease(t *testing.T) {
	r, m, s, _, a, b := beginDirectoryRemovalFixture(t)
	type observation struct {
		status  DirectoryRemovalStatus
		receipt *DirectoryRemoval
		err     error
	}
	for _, name := range []string{"fixture", "daemon", "expired-Begin"} {
		t.Run(name, func(t *testing.T) {
			unlock := m.mu.Unlock
			if name == "daemon" {
				m.roster.daemons[0].mu.Lock()
				unlock = m.roster.daemons[0].mu.Unlock
			} else {
				m.mu.Lock()
			}
			locked := true
			defer func() {
				if locked {
					unlock()
				}
			}()
			beforeCommands, beforeSelected, beforeRemovals := len(s.calls), len(a.calls), s.removals
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			want := error(context.DeadlineExceeded)
			if name == "expired-Begin" {
				cancel()
				want = context.Canceled
			}
			done := make(chan observation, 1)
			go func() {
				if name == "expired-Begin" {
					receipt, err := m.BeginDirectoryRemoval(ctx, "/owned")
					done <- observation{receipt: receipt, err: err}
					return
				}
				st, err := r.Status(ctx)
				done <- observation{status: st, err: err}
			}()
			var observed observation
			select {
			case observed = <-done:
			case <-time.After(500 * time.Millisecond):
				// A blocking-lock regression must not hang its own test teardown.
				unlock()
				locked = false
				cancel()
				select {
				case <-done:
				case <-time.After(500 * time.Millisecond):
					t.Fatal("queued observer did not join after gate release")
				}
				t.Fatalf("caller context blocked on held %s gate", name)
			}
			if observed.status.Released || !errors.Is(observed.err, want) || observed.receipt != nil || s.removals != beforeRemovals || m.ops.directoryRemoval != r || r.completed {
				t.Fatalf("queued gate altered intent/proof: %+v", observed)
			}
			if name == "daemon" {
				if len(a.calls) != beforeSelected {
					t.Fatal("held selected daemon reached native observation")
				}
			} else if len(s.calls) != beforeCommands || len(a.calls) != beforeSelected {
				t.Fatal("held fixture reached native observation")
			}
			unlock()
			locked = false
			st, err := r.Status(t.Context())
			if err != nil || st.Released || st.Daemons["a"].State != "tracked" || len(a.calls) <= beforeSelected {
				t.Fatalf("same original fixture failed fresh-context gate retry: %+v %v", st, err)
			}
		})
	}
	// A selected real stats Exec callback attests that Wait made its first
	// pending observation before this independent gate request. The gate
	// deadline passes when Wait reads stats in its next observation (or
	// returns), not after 200 ms that a slow first observation can still
	// spend, so carrying the fixture lock through the sleep fails this test.
	first := make(chan string, 1)
	gateCtx := clustertest.NewSignalDeadline(t.Context())
	statsReads := 0 // touched only by the Wait goroutine
	a.statsHook = func(f *directoryRemovalDaemonFake) {
		if statsReads++; statsReads > 1 {
			gateCtx.Expire()
		}
		select {
		case first <- f.stats:
		default:
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		st, err := r.WaitReleased(ctx)
		gateCtx.Expire()
		if err == nil && !st.Released {
			err = errors.New("missing release proof")
		}
		done <- err
	}()
	select {
	case stats := <-first:
		if stats != directoryRemovalTracked {
			cancel()
			_ = <-done
			t.Fatal("first Wait observation did not positively witness pending path")
		}
	case <-time.After(500 * time.Millisecond):
		cancel()
		_ = <-done
		t.Fatal("Wait never observed the original tracked path")
	}
	err := clusterutil.LockMutex(gateCtx, &m.mu)
	if err != nil {
		cancel()
		_ = <-done
		t.Fatalf("Wait held fixture gate between polls: %v", err)
	}
	a.stats, b.stats = `{}`, `{}`
	m.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("public Wait did not continue after independent gate release: %v", err)
	}
}

func TestCephFSDirectoryRemovalProductionJoinedGuardAndCleanupDoNotBecomeCompletion(t *testing.T) {
	r, m, _, _, a, b := beginDirectoryRemovalFixture(t)
	a.statsError = errPeerRemovalTransport
	b.catalogPeer = false
	st, err := r.WaitReleased(t.Context())
	if st.Released || !errors.Is(err, errPeerRemovalTransport) || !errors.Is(err, errCephFSObservationGuard) || st.Daemons["a"].Problem == "" || st.Daemons["b"].Problem == "" {
		t.Fatalf("later guard hidden: %+v %v", st, err)
	}
	m.closed = true
	if st, err := r.Status(t.Context()); st.Released || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatalf("cleanup adopted as cycle proof: %+v %v", st, err)
	}
}

func directoryRemovalStderr(data string) io.Reader {
	var stream bytes.Buffer
	header := [8]byte{byte(stdcopy.Stderr)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	stream.Write(header[:])
	stream.WriteString(data)
	return bytes.NewReader(stream.Bytes())
}

// The MGR's mirroring module deadlocks when a remove waits for its RADOS
// write while a daemon acknowledgement for another directory takes the
// policy lock on the same callback strand. Such an acknowledgement is pending
// while that directory is mapping, unmapping (an earlier removal), shuffling
// or resolving, so neither removal path sends its native remove until the
// other directory is mapped again or has left the policy.
func TestCephFSDirectoryRemovalWaitsForIdleNativePolicy(t *testing.T) {
	for _, path := range []string{"begin", "legacy"} {
		for _, busy := range []string{"mapping", "unmapping", "shuffling", "resolving", "null"} {
			t.Run(path+"/"+busy, func(t *testing.T) {
				m, s, _, _, _ := newDirectoryRemovalFixture()
				s.directories = []string{"/owned", "/other"}
				state := `{"state":"` + busy + `","instance_id":"4262"}`
				if busy == "null" {
					state = `{"state":null,"instance_id":"4262"}`
				}
				s.states = map[string]string{"/other": state}
				polls := 0
				s.hook = func(f *directoryRemovalControlFake, args []string) {
					switch {
					case len(args) == 6 && args[3] == "dirmap" && args[5] == "/other":
						if polls++; polls == 2 {
							if busy == "unmapping" {
								f.directories = slices.DeleteFunc(f.directories, func(name string) bool { return name == "/other" })
							} else {
								f.states["/other"] = `{"state":"mapped","instance_id":"4262"}`
							}
						}
					case len(args) == 6 && args[3] == "remove" && polls < 2:
						t.Errorf("native remove sent while /other was %s", busy)
					}
				}
				var err error
				if path == "begin" {
					var r *DirectoryRemoval
					r, err = m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
					if r == nil {
						t.Fatal("no receipt")
					}
				} else {
					err = m.RemoveDirectory(t.Context(), "/owned")
				}
				if err != nil || s.removals != 1 || polls < 2 {
					t.Fatalf("idle admission: removals=%d polls=%d error=%v", s.removals, polls, err)
				}
			})
		}
	}
}

// A policy that stays busy fails the removal before anything is sent; the
// explicit receipt stays retained for a retry.
func TestCephFSDirectoryRemovalBusyNativePolicySendsNothing(t *testing.T) {
	for _, path := range []string{"begin", "legacy"} {
		t.Run(path, func(t *testing.T) {
			m, s, _, _, _ := newDirectoryRemovalFixture()
			s.directories = []string{"/owned", "/other"}
			s.states = map[string]string{"/other": `{"state":"unmapping","instance_id":"4262"}`}
			ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
			defer cancel()
			var err error
			if path == "begin" {
				var r *DirectoryRemoval
				r, err = m.beginDirectoryRemoval(ctx, "/owned", peerRemovalClusterReader)
				if r == nil || m.ops.directoryRemoval != r || errors.Is(err, errCephFSObservationGuard) {
					t.Fatalf("busy policy discarded or guarded the receipt: %v %v", r, err)
				}
			} else {
				err = m.RemoveDirectory(ctx, "/owned")
			}
			if err == nil || !errors.Is(err, context.DeadlineExceeded) || s.removals != 0 || !m.directories.owned["/owned"] {
				t.Fatalf("busy policy: removals=%d error=%v", s.removals, err)
			}
		})
	}
}

// RemoveDirectory without a receipt keeps the same rule: a remove that failed
// is not sent again while the native policy still tracks the path, by itself
// or by RebalanceDirectories.
func TestCephFSDirectoryRemovalLegacyNeverResendsAnUncertainRemove(t *testing.T) {
	m, s, _, _, _ := newDirectoryRemovalFixture()
	m.roster.daemons = nil
	m.directories.generations = nil
	s.removeError, s.applyRemoval = errPeerRemovalTransport, false
	if err := m.RemoveDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) || s.removals != 1 || !m.directories.pendingRelease["/owned"] {
		t.Fatalf("failed remove: count=%d error=%v", s.removals, err)
	}
	s.removeError = nil
	if err := m.RemoveDirectory(t.Context(), "/owned"); !errors.Is(err, errCephFSUncertainRemoval) || s.removals != 1 || !m.directories.owned["/owned"] {
		t.Fatalf("uncertain remove resent: count=%d error=%v", s.removals, err)
	}
	s.directories = nil
	if err := m.RemoveDirectory(t.Context(), "/owned"); err != nil || s.removals != 1 || m.directories.owned["/owned"] || m.directories.pendingRelease["/owned"] {
		t.Fatalf("path that left the policy: count=%d error=%v", s.removals, err)
	}
}

// Explicit removal and temporary removal for redistribution share the native
// command, but require different final membership.
func TestRebalanceKeepsExplicitlyRemovedPathOutOfPolicy(t *testing.T) {
	for _, first := range []string{"remove", "rebalance-then-remove"} {
		t.Run(first, func(t *testing.T) {
			m, s, _, _, _ := newDirectoryRemovalFixture()
			s.removeError, s.applyRemoval = errPeerRemovalTransport, false
			if first == "rebalance-then-remove" {
				if err := m.RebalanceDirectories(t.Context()); !errors.Is(err, errPeerRemovalTransport) {
					t.Fatal(err)
				}
				if err := m.RemoveDirectory(t.Context(), "/owned"); !errors.Is(err, errCephFSUncertainRemoval) {
					t.Fatal(err)
				}
			} else if err := m.RemoveDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) {
				t.Fatal(err)
			}

			// A malformed read cannot establish absence.
			s.policyOverride = "[null]"
			if err := m.RebalanceDirectories(t.Context()); err == nil {
				t.Fatal("malformed inventory accepted")
			}
			s.policyOverride = ""
			// The original command never reaches the MGR. Other paths can
			// be redistributed without resending it or adopting foreign policy.
			s.removeError, s.applyRemoval = nil, true
			s.directories = []string{"/owned", "/foreign", "/keep"}
			s.states = map[string]string{"/foreign": `{"state":"mapped","instance_id":"4262"}`, "/keep": `{"state":"mapped","instance_id":"4262"}`}
			m.registerDirectory("/keep", true)
			if err := m.RebalanceDirectories(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !m.directories.releasePending("/owned") || m.directories.generation("/owned") != 1 ||
				m.directories.generation("/keep") != 2 || s.removals != 2 || s.adds != 1 ||
				!slices.Equal(s.directories, []string{"/owned", "/foreign", "/keep"}) {
				t.Fatalf("rebalance with unapplied removal: %+v, native %v, removes %d, adds %d", m.directories, s.directories, s.removals, s.adds)
			}

			// Once the native policy no longer tracks the pending path the
			// fixture can also forget it.
			s.directories = []string{"/foreign", "/keep"}
			if err := m.RebalanceDirectories(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(m.registered, []string{"/keep"}) || !slices.Equal(s.directories, []string{"/foreign", "/keep"}) ||
				m.directories.releasePending("/owned") || m.directories.owns("/owned") || m.directories.generation("/owned") != 1 ||
				m.directories.generation("/keep") != 3 || s.removals != 3 || s.adds != 2 {
				t.Fatalf("rebalance changed explicitly removed or foreign membership: native=%v fixture=%v ownership=%+v removes=%d adds=%d", s.directories, m.registered, m.directories, s.removals, s.adds)
			}
		})
	}
}

func TestExplicitReaddAfterUncertainRemovalKeepsNewGeneration(t *testing.T) {
	m, s, _, _, _ := newDirectoryRemovalFixture()
	s.removeError, s.applyRemoval = errPeerRemovalTransport, false
	if err := m.RemoveDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) {
		t.Fatal(err)
	}
	if err := m.AddDirectory(t.Context(), "/owned"); !errors.Is(err, errCephFSUncertainRemoval) || s.adds != 0 {
		t.Fatalf("re-add before removal settled: %v, adds %d", err, s.adds)
	}
	s.removeError, s.applyRemoval, s.directories = nil, true, nil
	if err := m.AddDirectory(t.Context(), "/owned"); err != nil {
		t.Fatal(err)
	}
	if err := m.RebalanceDirectories(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s.directories, []string{"/owned"}) || !slices.Equal(m.registered, s.directories) ||
		m.directories.releasePending("/owned") || m.directories.generation("/owned") != 3 || s.removals != 2 || s.adds != 2 {
		t.Fatalf("re-added path: native=%v fixture=%v ownership=%+v removes=%d adds=%d", s.directories, m.registered, m.directories, s.removals, s.adds)
	}
}

// An uncertain remove sent by RemoveDirectory is not sent again through a
// receipt that BeginDirectoryRemoval creates afterwards: the receipt reports
// the native state until the path leaves the policy.
func TestCephFSDirectoryRemovalReceiptNeverResendsALegacyUncertainRemove(t *testing.T) {
	m, s, _, a, _ := newDirectoryRemovalFixture()
	s.removeError, s.applyRemoval = errPeerRemovalTransport, false
	if err := m.RemoveDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) || s.removals != 1 || !m.directories.pendingRelease["/owned"] {
		t.Fatalf("failed remove: count=%d error=%v", s.removals, err)
	}
	s.removeError, s.applyRemoval = nil, true
	r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
	if r == nil || !errors.Is(err, errCephFSUncertainRemoval) || !strings.Contains(err.Error(), "mapped") || s.removals != 1 || !m.directories.owned["/owned"] {
		t.Fatalf("receipt resent the uncertain remove: count=%d error=%v", s.removals, err)
	}
	// The MGR applies the first remove later.
	s.directories = slices.DeleteFunc(s.directories, func(name string) bool { return name == "/owned" })
	again, err := m.BeginDirectoryRemoval(t.Context(), "/owned")
	if err != nil || again != r || s.removals != 1 || m.directories.owned["/owned"] || m.directories.pendingRelease["/owned"] {
		t.Fatalf("path that left the policy: same=%v count=%d error=%v", again == r, s.removals, err)
	}
	a.stats = `{}`
	if st, err := r.WaitReleased(t.Context()); err != nil || !st.Released || s.removals != 1 {
		t.Fatalf("release after the legacy remove: %+v %v", st, err)
	}
}

func TestCephFSDirectoryMutationsRequireOriginalFilesystems(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Container, context.Context) error
	}{
		{name: "add", mutate: func(m *Container, ctx context.Context) error { return m.AddDirectory(ctx, "/new") }},
		{name: "remove", mutate: func(m *Container, ctx context.Context) error { return m.RemoveDirectory(ctx, "/owned") }},
		{name: "rebalance", mutate: (*Container).RebalanceDirectories},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, drift := range []string{"private source filesystem", "filesystem ID", "metadata pool ID", "destination ID"} {
				t.Run(drift, func(t *testing.T) {
					m, source, destination, _, _ := newDirectoryRemovalFixture()
					switch drift {
					case "private source filesystem":
						m.pair.sourceFilesystem = ""
					case "filesystem ID":
						source.id++
					case "metadata pool ID":
						source.pool++
					case "destination ID":
						destination.id++
					}
					err := tc.mutate(m, t.Context())
					if !errors.Is(err, errCephFSObservationGuard) || source.adds != 0 || source.removals != 0 ||
						!m.directories.owns("/owned") || m.directories.releasePending("/owned") || m.directories.generation("/owned") != 1 {
						t.Fatalf("drift changed native policy or ownership: %v, adds=%d, removes=%d, ownership=%+v",
							err, source.adds, source.removals, m.directories)
					}
					if drift == "private source filesystem" && len(source.calls) != 0 {
						t.Fatalf("a missing private identity reached native commands: %v", source.calls)
					}
				})
			}
		})
	}
}

func TestCephFSDirectoryRebalanceRejectsReplacementBeforeDispatch(t *testing.T) {
	m, source, _, _, _ := newDirectoryRemovalFixture()
	source.hook = func(f *directoryRemovalControlFake, args []string) {
		if slices.Equal(args, []string{"fs", "snapshot", "mirror", "dirmap", "source", "/owned"}) {
			f.id = 100
		}
	}
	err := m.RebalanceDirectories(t.Context())
	if !errors.Is(err, errCephFSObservationGuard) || source.adds != 0 || source.removals != 0 ||
		m.directories.releasePending("/owned") || m.directories.generation("/owned") != 1 {
		t.Fatalf("replacement dispatched or retained a spurious removal: %v, ownership=%+v", err, m.directories)
	}
}

func TestCephFSDirectoryPolicyOperationsWithoutDirectoryList(t *testing.T) {
	for _, tc := range []struct {
		name string
		// mutate reports whether the operation returned a receipt.
		mutate func(*Container, context.Context) (bool, error)
	}{
		{name: "remove", mutate: func(m *Container, ctx context.Context) (bool, error) { return false, m.RemoveDirectory(ctx, "/owned") }},
		{name: "rebalance", mutate: func(m *Container, ctx context.Context) (bool, error) { return false, m.RebalanceDirectories(ctx) }},
		{name: "begin-addition", mutate: func(m *Container, ctx context.Context) (bool, error) {
			r, err := m.beginDirectoryAddition(ctx, "/added", peerRemovalClusterReader)
			return r != nil, err
		}},
		{name: "begin-removal", mutate: func(m *Container, ctx context.Context) (bool, error) {
			r, err := m.beginDirectoryRemoval(ctx, "/owned", peerRemovalClusterReader)
			return r != nil, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, source, _, _, _ := newDirectoryRemovalFixture()
			m.ops.peerGeneration = 1
			testhelper.TestSetCephVersion(m.pair.source, "19.2.3")
			source.managerCommands = `{"cmd000":{"sig":["fs","snapshot","mirror","dirmap",{"name":"fs_name","type":"CephString"},{"name":"path","type":"CephString"}],"help":""}}`
			source.calls = nil
			source.legacy = true
			source.states = map[string]string{}
			source.applyRemoval = true
			source.applyAdd = true
			receipt, err := tc.mutate(m, t.Context())
			if err != nil || receipt != strings.HasPrefix(tc.name, "begin-") {
				t.Fatalf("receipt=%v err=%v", receipt, err)
			}
		})
	}
}

func TestDecodeDirectoryKeys(t *testing.T) {
	for _, invalid := range []string{"foreign", "sync_stat/", "sync_stats/fs/peer/a", "dir_map_/a\nb", "dir_map_/a/../b", "dir_map_/a\ndir_map_/a", "dir_map_"} {
		if _, err := decodeDirectoryKeys([]byte(invalid)); !errors.Is(err, errCephFSObservationGuard) {
			t.Errorf("accepted %q: %v", invalid, err)
		}
	}
	for raw, count := range map[string]int{
		"":                            0,
		"instance_42\ndir_map_/a\n":   1,
		"sync_stat/fs/peer/removed\n": 0,
		"dir_map_/a\nsync_stat/fs/peer/a\nsync_stat/fs/peer/b\n": 1,
	} {
		got, err := decodeDirectoryKeys([]byte(raw))
		if err != nil || len(got) != count || count == 1 && !got["/a"] {
			t.Fatalf("%q: %v, %v", raw, got, err)
		}
	}
}

func TestDirectoryPolicyWithoutList(t *testing.T) {
	m, source, _, _, _ := newDirectoryRemovalFixture()
	defer mgrcommand.Hide(m.pair.source, directoryListCommand...)()
	source.directories = []string{"/foreign", "/present"}
	source.states = map[string]string{}
	source.calls = nil
	read := func() (map[string]bool, error) {
		return readDirectoryPolicy(t.Context(), m.pair, "test policy", []string{"/owned", "/gone", "/present"})
	}
	got, err := read()
	if err != nil || !maps.Equal(got, map[string]bool{"/foreign": true, "/owned": true, "/present": true}) {
		t.Fatalf("window: %v %v", got, err)
	}
	var reads []string
	for _, a := range source.calls {
		if slices.Contains(a, "listomapkeys") {
			reads = append(reads, "omap")
		}
		if slices.Contains(a, "dirmap") {
			reads = append(reads, a[len(a)-1])
		}
	}
	if !slices.Equal(reads, []string{"omap", "/owned", "/gone"}) {
		t.Fatalf("read order %q", reads)
	}
	source.mappingOverride = "malformed"
	if got, err := read(); err == nil || got != nil {
		t.Fatalf("mapping failure: %v %v", got, err)
	}
	source.keyError = errors.New("index unavailable")
	if got, err := read(); !errors.Is(err, source.keyError) || got != nil {
		t.Fatalf("missing index: %v %v", got, err)
	}
}

func TestUnsentDirectoryRemovalCanRecaptureOwner(t *testing.T) {
	for _, mode := range []string{"immediate", "retry", "cohort", "remove"} {
		t.Run(mode, func(t *testing.T) {
			m, s, _, a, b := newDirectoryRemovalFixture()
			reads := 0
			const moved = `{"state":"mapped","instance_id":"4266"}`
			s.hook = func(f *directoryRemovalControlFake, args []string) {
				if len(args) == 6 && args[3] == "dirmap" {
					reads++
					if reads == 3 {
						f.mappingOverride = `{"state":"mapping"}`
						if mode == "immediate" {
							f.mappingOverride = moved
						}
					}
				}
			}
			begin := func() (*DirectoryRemoval, error) {
				return m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
			}
			r, err := begin()
			s.hook = nil
			if mode != "immediate" {
				if r == nil || err == nil || IsObservationGuard(err) || m.ops.directoryRemoval != r {
					t.Fatalf("retry lost receipt: %v %v", r, err)
				}
				old := r
				s.mappingOverride = moved
				daemons := m.roster.daemons
				if mode == "cohort" {
					m.roster.daemons = daemons[:1]
				}
				if mode == "remove" {
					r, err = nil, m.RemoveDirectory(t.Context(), "/owned")
				} else {
					r, err = begin()
				}
				m.roster.daemons = daemons
				if !old.superseded {
					t.Fatal("stale receipt remains active")
				}
			}
			if r != nil || !IsObservationGuard(err) || s.removals != 0 || m.ops.directoryRemoval != nil {
				t.Fatalf("guard retained unsent receipt: %v %v", r, err)
			}
			a.stats, b.stats = "{}", directoryRemovalTracked
			r, err = begin()
			if err != nil || r == nil || r.ownerID != "4266" || s.removals != 1 {
				t.Fatalf("new owner: %v %v", r, err)
			}
		})
	}
}
