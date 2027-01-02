package mirror

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/containerd/errdefs"
)

func beginPeerAcknowledgmentFixture(t *testing.T, lostReply bool) (*PeerRemoval, *Container, *peerRemovalControlFake, *peerRemovalControlFake, []*processRawFake) {
	t.Helper()
	m, s, d, a, b := newPeerRemovalFixture()
	raws := enableProcessDraftBindings(m, a, b)
	if lostReply {
		s.removeError = errPeerRemovalTransport
	}
	r, err := m.beginPeerRemoval(t.Context(), cephFSObserverDraftPeer, peerRemovalClusterReader)
	if r == nil || (err == nil) == lostReply {
		t.Fatalf("original peer request fixture: %v", err)
	}
	s.removeError = nil
	return r, m, s, d, raws
}

func beginDirectoryAcknowledgmentFixture(t *testing.T, lostReply bool) (*DirectoryRemoval, *Container, *directoryRemovalControlFake, *peerRemovalControlFake, []*processRawFake) {
	t.Helper()
	m, s, d, a, b := newDirectoryRemovalFixture()
	raws := enableProcessDraftBindings(m, a.peerRemovalDaemonFake, b.peerRemovalDaemonFake)
	if lostReply {
		s.removeError = errPeerRemovalTransport
	}
	r, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
	if r == nil || (err == nil) == lostReply {
		t.Fatalf("original directory request fixture: %v", err)
	}
	s.removeError = nil
	return r, m, s, d, raws
}

func removeAcknowledgmentOriginals(t *testing.T, m *Container, raw []*processRawFake) {
	t.Helper()
	for _, d := range m.Daemons() {
		if err := d.Remove(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range raw {
		f.inspectErr = errdefs.ErrNotFound
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentPeerAcceptanceAndFreshRetry(t *testing.T) {
	r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, true)
	if m.peer.id != r.scope.peerID || r.requestAcknowledged {
		t.Fatal("lost reply fixture did not retain stale peer intent")
	}
	removeAcknowledgmentOriginals(t, m, raw)
	s.watchers = ""
	if st, err := r.ProcessQuiescence(t.Context()); err != nil || !st.OriginalQuiescent || m.ops.guardAnyPending() == nil {
		t.Fatalf("read-only proof changed gate: %+v %v", st, err)
	}
	first, err := r.AcknowledgeProcessQuiescence(t.Context())
	if err != nil || !first.Acknowledged || !first.Observation.OriginalQuiescent || !r.processQuiescenceAcknowledged || !r.terminal() || r.completed || r.requestAcknowledged || m.peer.id != "" || m.ops.guardAnyPending() != nil {
		t.Fatalf("peer alternative terminal decision: %+v %v", first, err)
	}
	before := raw[0].inspects
	second, err := r.AcknowledgeProcessQuiescence(t.Context())
	if err != nil || !second.Acknowledged || raw[0].inspects < before+2 || s.removals != 1 {
		t.Fatal("repeat acknowledgment reused cached evidence or replayed deletion")
	}
	before = raw[0].inspects
	if same, err := m.BeginPeerRemoval(t.Context(), r.scope.peerID); err != nil || same != r {
		t.Fatalf("same acknowledged receipt retry: %v", err)
	}
	if err := m.RemovePeer(t.Context(), r.scope.peerID); err != nil || s.removals != 1 || raw[0].inspects != before {
		t.Fatal("legacy acknowledged retry re-probed process or replayed deletion")
	}
	if st, _ := r.Status(t.Context()); st.Drained || r.completed {
		t.Fatal("process acknowledgment promoted native Drained")
	}
	for _, f := range raw {
		if f.closes != 0 {
			t.Fatal("acknowledgment closed retained observer")
		}
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentDirectoryReconcilesExactLostReply(t *testing.T) {
	r, m, s, _, raw := beginDirectoryAcknowledgmentFixture(t, true)
	m.registered = append(m.registered, "/other")
	m.directories.owned["/other"] = true
	m.directories.pendingRelease = map[string]bool{"/owned": true, "/other": true}
	if !m.directories.owned["/owned"] || r.requestAcknowledged {
		t.Fatal("lost reply fixture did not retain desired path")
	}
	removeAcknowledgmentOriginals(t, m, raw)
	s.watchers = ""
	st, err := r.AcknowledgeProcessQuiescence(t.Context())
	if err != nil || !st.Acknowledged || st.Observation.Directory != "/owned" || !st.Observation.OriginalQuiescent || !r.processQuiescenceAcknowledged || r.completed || r.requestAcknowledged || m.ops.guardPendingRemoval() != nil {
		t.Fatalf("directory alternative terminal decision: %+v %v", st, err)
	}
	if slices.Contains(m.registered, "/owned") || m.directories.owned["/owned"] || m.directories.pendingRelease["/owned"] || !slices.Contains(m.registered, "/other") || !m.directories.owned["/other"] || !m.directories.pendingRelease["/other"] || m.peer.id != cephFSObserverDraftPeer {
		t.Fatal("acknowledgment failed exact desired-state reconciliation")
	}
	before := raw[0].inspects
	if next, err := r.AcknowledgeProcessQuiescence(t.Context()); err != nil || !next.Acknowledged || raw[0].inspects < before+2 {
		t.Fatal("directory retry did not use fresh proof")
	}
	before = raw[0].inspects
	if same, err := m.BeginDirectoryRemoval(t.Context(), "/owned"); err != nil || same != r {
		t.Fatalf("retired directory same receipt retry: %v", err)
	}
	if err := m.RemoveDirectory(t.Context(), "/owned"); err != nil || s.removals != 1 || raw[0].inspects != before {
		t.Fatal("retired directory replayed removal or raw proof")
	}
	if old, _ := r.Status(t.Context()); old.Released || r.completed {
		t.Fatal("process acknowledgment promoted native Released")
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentRequiresRemovedInventoryAndExactCID(t *testing.T) {
	for _, fault := range []string{"exited-owned", "later-owned", "direct-terminate", "mixed-inventory", "inventory-cleared-without-remove", "exited-cid", "later-cid", "mixed-cid", "old-watcher", "no-capability"} {
		t.Run(fault, func(t *testing.T) {
			r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, true)
			s.watchers = ""
			switch fault {
			case "exited-owned", "later-owned":
				for _, f := range raw {
					f.state = draftExited(processDraftStart)
					if fault == "later-owned" {
						f.state = draftRunning(processDraftLater)
					}
				}
				if g, err := r.ProcessQuiescence(t.Context()); err != nil || !g.OriginalQuiescent {
					t.Fatal("original-only diagnostic fixture did not prove old task")
				}
			case "direct-terminate":
				for _, d := range m.Daemons() {
					if err := d.Terminate(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
			case "mixed-inventory":
				if err := daemonNamed(t, m, "a").Remove(t.Context()); err != nil {
					t.Fatal(err)
				}
			case "inventory-cleared-without-remove":
				m.roster.daemons = nil
			default:
				removeAcknowledgmentOriginals(t, m, raw)
				if fault == "exited-cid" || fault == "later-cid" || fault == "mixed-cid" {
					raw[0].inspectErr = nil
					raw[0].state = draftExited(processDraftStart)
					switch fault {
					case "later-cid":
						raw[0].state = draftRunning(processDraftLater)
					case "mixed-cid":
						raw[0].state = draftRunning(processDraftStart)
					}
				}
				if fault == "old-watcher" {
					s.watchers = "watcher=moved-address client.04262 cookie=1\n"
				}
				if fault == "no-capability" {
					r.cohort.witnesses[0].originalProcess = nil
				}
			}
			queries := len(s.calls)
			st, err := r.AcknowledgeProcessQuiescence(t.Context())
			if err == nil || st.Acknowledged || r.processQuiescenceAcknowledged || r.completed || r.requestAcknowledged || m.peer.id != r.scope.peerID || m.ops.guardAnyPending() == nil || s.removals != 1 {
				t.Fatalf("invalid acknowledgment unblocked intent: %+v %v", st, err)
			}
			if len(m.roster.daemons) != 0 && len(s.calls) != queries {
				t.Fatal("owned inventory refusal queried native authority")
			}
			beforeOverlap := len(s.calls)
			if err := m.AddDirectory(t.Context(), "/other"); err == nil || len(s.calls) != beforeOverlap || s.removals != 1 {
				t.Fatal("refused acknowledgment allowed overlap")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentFailureAndFinalEvidence(t *testing.T) {
	for _, fault := range []string{"engine", "Info404", "transport", "mixed-error", "final-policy", "final-watchers", "final-cancel", "generation", "closed", "canonical-causes"} {
		t.Run(fault, func(t *testing.T) {
			r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, true)
			removeAcknowledgmentOriginals(t, m, raw)
			s.watchers = ""
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			queries := 0
			switch fault {
			case "engine":
				raw[0].engineID = "other-engine"
			case "Info404":
				raw[0].infoErr = errdefs.ErrNotFound
			case "transport":
				raw[0].inspectErr = errors.New("private backend secret 4829")
			case "mixed-error":
				raw[0].inspectErr = errors.Join(errdefs.ErrNotFound, errors.New("private backend secret 4829"))
			case "canonical-causes":
				raw[0].inspectErr = errors.Join(context.Canceled, context.DeadlineExceeded, errors.New("private backend secret 4829"))
			case "generation":
				m.ops.peerGeneration++
			case "closed":
				m.closed = true
			case "final-policy", "final-cancel":
				s.hook = func(f *peerRemovalControlFake, args []string) {
					if slices.Contains(args, "peer_list") {
						queries++
						if queries == 2 {
							if fault == "final-cancel" {
								cancel()
							} else {
								f.fsPeers, f.managerPeers = peerRemovalRemotePeers(), peerRemovalManagerPeers()
							}
						}
					}
				}
			case "final-watchers":
				s.hook = func(f *peerRemovalControlFake, args []string) {
					if slices.Contains(args, "listwatchers") {
						queries++
						if queries == 2 {
							f.watchers = "watcher=moved-address client.4262 cookie=1\n"
						}
					}
				}
			}
			st, err := r.AcknowledgeProcessQuiescence(ctx)
			if err == nil || st.Acknowledged || r.processQuiescenceAcknowledged || r.completed || m.peer.id != r.scope.peerID || s.removals != 1 || strings.Contains(err.Error(), "4829") {
				t.Fatalf("failed/final proof committed or leaked: %+v %v", st, err)
			}
			if fault == "final-cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal("final cancellation cause lost")
			}
			if fault == "canonical-causes" && (!errors.Is(err, context.Canceled) || !errors.Is(err, context.DeadlineExceeded)) {
				t.Fatal("joined canonical context causes lost")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentReplayReattestsNativeIdentity(t *testing.T) {
	for _, fault := range []string{"FSID", "source-ID", "destination-ID", "pool", "peer-reappears", "new-native-UUID", "query", "private-generation"} {
		t.Run(fault, func(t *testing.T) {
			r, m, s, d, raw := beginPeerAcknowledgmentFixture(t, false)
			removeAcknowledgmentOriginals(t, m, raw)
			s.watchers = ""
			if st, err := r.AcknowledgeProcessQuiescence(t.Context()); err != nil || !st.Acknowledged {
				t.Fatal(err)
			}
			switch fault {
			case "FSID":
				r.scope.readClusters = func(context.Context) ([2]string, error) {
					return [2]string{peerRemovalDestinationFSID, peerRemovalSourceFSID}, nil
				}
			case "source-ID":
				s.id++
			case "destination-ID":
				d.id++
			case "pool":
				s.pool++
			case "peer-reappears":
				s.fsPeers, s.managerPeers = peerRemovalRemotePeers(), peerRemovalManagerPeers()
			case "new-native-UUID":
				s.fsPeers = strings.ReplaceAll(peerRemovalRemotePeers(), r.scope.peerID, peerRemovalNewPeer)
				s.managerPeers = strings.ReplaceAll(peerRemovalManagerPeers(), r.scope.peerID, peerRemovalNewPeer)
			case "query":
				s.queryError = errPeerRemovalTransport
			case "private-generation":
				m.ops.peerGeneration++
			}
			before := raw[0].inspects
			if same, err := m.BeginPeerRemoval(t.Context(), r.scope.peerID); err == nil || same != r {
				t.Fatal("acknowledged Begin trusted only cached owner")
			}
			if err := m.RemovePeer(t.Context(), r.scope.peerID); err == nil || s.removals != 1 || raw[0].inspects != before || !r.processQuiescenceAcknowledged || r.completed {
				t.Fatal("acknowledged legacy retry removed recreated native policy")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentDirectoryReaddSupersedesBeforeAttempt(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(map[bool]string{false: "not-applied", true: "applied-reply-lost"}[applied], func(t *testing.T) {
			r, m, s, _, raw := beginDirectoryAcknowledgmentFixture(t, false)
			removeAcknowledgmentOriginals(t, m, raw)
			s.watchers = ""
			if st, err := r.AcknowledgeProcessQuiescence(t.Context()); err != nil || !st.Acknowledged {
				t.Fatal(err)
			}
			before := m.directories.generations["/owned"]
			s.applyAdd, s.addError = applied, errPeerRemovalTransport
			if err := m.AddDirectory(t.Context(), "/owned"); !errors.Is(err, errPeerRemovalTransport) || !r.superseded || m.directories.owned["/owned"] || m.directories.generations["/owned"] != before {
				t.Fatal("uncertain add reused old acknowledgment or adopted ownership")
			}
			if st, err := r.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || !errors.Is(err, errCephFSObservationGuard) || !r.processQuiescenceAcknowledged {
				t.Fatal("old acknowledgment adopted uncertain path generation")
			}
			if st, err := r.ProcessQuiescence(t.Context()); st.OriginalQuiescent || !errors.Is(err, errCephFSObservationGuard) {
				t.Fatal("old read-only receipt adopted re-add")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentDirectoryReplayAndSuccessfulReadd(t *testing.T) {
	r, m, s, _, raw := beginDirectoryAcknowledgmentFixture(t, false)
	removeAcknowledgmentOriginals(t, m, raw)
	s.watchers = ""
	if st, err := r.AcknowledgeProcessQuiescence(t.Context()); err != nil || !st.Acknowledged {
		t.Fatal(err)
	}
	for _, fault := range []string{"path", "peer", "pool"} {
		oldPool := s.pool
		switch fault {
		case "path":
			s.directories = []string{"/owned"}
		case "peer":
			s.fsPeers, s.managerPeers = "{}", "{}"
		default:
			s.pool++
		}
		if same, err := m.BeginDirectoryRemoval(t.Context(), "/owned"); err == nil || same != r {
			t.Fatalf("directory replay adopted native %s drift", fault)
		}
		if err := m.RemoveDirectory(t.Context(), "/owned"); err == nil || s.removals != 1 {
			t.Fatal("directory replay deleted recreated policy")
		}
		s.pool, s.directories, s.fsPeers, s.managerPeers = oldPool, nil, peerRemovalRemotePeers(), peerRemovalManagerPeers()
	}
	before := m.directories.generations["/owned"]
	if err := m.AddDirectory(t.Context(), "/owned"); err != nil || !r.superseded || !m.directories.owned["/owned"] || m.directories.generations["/owned"] != before+1 {
		t.Fatal("new owned registration did not supersede old terminal identity")
	}
	if st, err := r.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatal("old receipt acknowledged new path generation")
	}
	// Legacy removal addresses the newly owned path, not the superseded receipt.
	if err := m.RemoveDirectory(t.Context(), "/owned"); err != nil || s.removals != 2 || m.directories.owned["/owned"] {
		t.Fatalf("new-generation legacy removal was blocked by old receipt: %v", err)
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentDirectoryFinalAuthorityFailureKeepsDesiredIntent(t *testing.T) {
	for _, fault := range []string{"path-reappears", "peer-disappears", "cancel"} {
		t.Run(fault, func(t *testing.T) {
			r, m, s, _, raw := beginDirectoryAcknowledgmentFixture(t, true)
			removeAcknowledgmentOriginals(t, m, raw)
			s.watchers = ""
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reads := 0
			s.hook = func(f *directoryRemovalControlFake, args []string) {
				if slices.Contains(args, "ls") {
					reads++
					if reads == 2 {
						switch fault {
						case "cancel":
							cancel()
						case "path-reappears":
							f.directories = []string{"/owned"}
						default:
							f.fsPeers, f.managerPeers = "{}", "{}"
						}
					}
				}
			}
			if fault == "peer-disappears" {
				// Change the peer at its final authoritative query rather than after
				// that query has already completed and only ls remains.
				s.peerRemovalControlFake.hook = func(f *peerRemovalControlFake, args []string) {
					if slices.Contains(args, "peer_list") {
						reads++
						if reads == 2 {
							f.fsPeers, f.managerPeers = "{}", "{}"
						}
					}
				}
				s.hook = nil
			}
			st, err := r.AcknowledgeProcessQuiescence(ctx)
			if err == nil || st.Acknowledged || r.processQuiescenceAcknowledged || r.completed || r.requestAcknowledged || !m.directories.owned["/owned"] || !slices.Contains(m.registered, "/owned") || m.ops.guardPendingRemoval() == nil || s.removals != 1 {
				t.Fatalf("failed directory proof changed desired intent: %+v %v", st, err)
			}
			if fault == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal("directory final cancellation cause lost")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentLaterMembershipAndPeerGeneration(t *testing.T) {
	r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, false)
	removeAcknowledgmentOriginals(t, m, raw)
	s.watchers = ""
	if st, err := r.AcknowledgeProcessQuiescence(t.Context()); err != nil || !st.Acknowledged {
		t.Fatal(err)
	}
	// Model ordinary successful inventory registration without invoking Docker.
	m.registerDaemonContainer(&peerRemovalDaemonFake{id: strings.Repeat("c", 64)}, "new")
	if same, err := m.BeginPeerRemoval(t.Context(), r.scope.peerID); err != nil || same != r {
		t.Fatal("same-generation accepted retry required old inventory")
	}
	if err := m.RemovePeer(t.Context(), r.scope.peerID); err != nil || s.removals != 1 {
		t.Fatal("accepted retry with new cohort replayed deletion")
	}
	if st, err := r.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || err == nil || !r.processQuiescenceAcknowledged || m.ops.guardAnyPending() != nil {
		t.Fatal("failed fresh retry rolled back historical terminal decision")
	}
	m.peer.pendingImport = &cephFSPeerIdentity{"client.peer", "destination-site", "destination"}
	peers := map[string]cephFSPeerIdentity{peerRemovalNewPeer: {ClientName: "client.peer", SiteName: "destination-site", FilesystemName: "destination"}}
	if _, err := m.reconcilePendingPeer(peers); err != nil || m.ops.peerGeneration == r.scope.generation {
		t.Fatal("new peer reconciliation failed to advance generation")
	}
	if st, err := r.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatal("old acknowledgment adopted new peer generation")
	}
	if same, err := m.BeginPeerRemoval(t.Context(), r.scope.peerID); same != r || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatal("old Begin adopted new peer generation")
	}
	if err := m.RemovePeer(t.Context(), r.scope.peerID); !errors.Is(err, errCephFSObservationGuard) {
		t.Fatal("old legacy intent adopted new peer")
	}
	// A new explicit receipt's pending state belongs to that receipt, not fixture.
	m.ops.peerRemoval = &PeerRemoval{scope: &cephFSOriginalScope{mirror: m, peerID: peerRemovalNewPeer, generation: m.ops.peerGeneration}}
	if m.ops.guardAnyPending() == nil {
		t.Fatal("new receipt inherited historical acknowledgment")
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentFailedFreshRepeatKeepsHistoricalDecision(t *testing.T) {
	for _, fault := range []string{"engine", "policy", "transport"} {
		t.Run(fault, func(t *testing.T) {
			r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, false)
			removeAcknowledgmentOriginals(t, m, raw)
			s.watchers = ""
			if st, err := r.AcknowledgeProcessQuiescence(t.Context()); err != nil || !st.Acknowledged {
				t.Fatal(err)
			}
			switch fault {
			case "engine":
				raw[0].engineID = "foreign-engine"
			case "policy":
				s.fsPeers, s.managerPeers = peerRemovalRemotePeers(), peerRemovalManagerPeers()
			case "transport":
				raw[0].inspectErr = errors.New("private repeat secret 4829")
			}
			before := raw[0].infos
			st, err := r.AcknowledgeProcessQuiescence(t.Context())
			if err == nil || st.Acknowledged || st.Observation.OriginalQuiescent || !r.processQuiescenceAcknowledged || r.completed || m.peer.id != "" || m.ops.guardAnyPending() != nil || s.removals != 1 || strings.Contains(err.Error(), "4829") {
				t.Fatalf("failed repeat reused proof or revoked historical decision: %+v %v", st, err)
			}
			if fault != "policy" && raw[0].infos <= before {
				t.Fatal("repeat did not query retained raw engine freshly")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentNilGracefulAndCanceled(t *testing.T) {
	var peer *PeerRemoval
	var dir *DirectoryRemoval
	if st, err := peer.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatal("nil peer admitted acknowledgment")
	}
	if st, err := dir.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || !errors.Is(err, errCephFSObservationGuard) {
		t.Fatal("nil directory admitted acknowledgment")
	}
	r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, true)
	removeAcknowledgmentOriginals(t, m, raw)
	s.watchers = ""
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if st, err := r.AcknowledgeProcessQuiescence(ctx); st.Acknowledged || !errors.Is(err, context.Canceled) || r.processQuiescenceAcknowledged || m.peer.id != r.scope.peerID {
		t.Fatal("canceled acknowledgment mutated historical state")
	}
	r.completed = true
	if st, err := r.AcknowledgeProcessQuiescence(t.Context()); st.Acknowledged || !errors.Is(err, errCephFSObservationGuard) || r.processQuiescenceAcknowledged || !r.completed {
		t.Fatal("alternative acknowledgment rewrote graceful disposition")
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentBusyGatesHaveWatchdog(t *testing.T) {
	for _, gate := range []string{"fixture", "member", "raw"} {
		t.Run(gate, func(t *testing.T) {
			r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, true)
			removeAcknowledgmentOriginals(t, m, raw)
			s.watchers = ""
			mutex := &m.mu
			switch gate {
			case "member":
				mutex = &r.cohort.witnesses[0].daemon.mu
			case "raw":
				mutex = &r.cohort.witnesses[0].originalProcess.mu
			}
			clustertest.AssertContextLockQueued(t, mutex, func(ctx context.Context) error { _, err := r.AcknowledgeProcessQuiescence(ctx); return err })
			if r.processQuiescenceAcknowledged || m.peer.id != r.scope.peerID {
				t.Fatal("busy gate committed after deadline")
			}
		})
	}
}

func TestCephFSProcessQuiescenceAcknowledgmentFinalProofRetainsFixtureGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, m, s, _, raw := beginPeerAcknowledgmentFixture(t, true)
		removeAcknowledgmentOriginals(t, m, raw)
		s.watchers = ""
		final := newBlockedStep()
		queries := 0
		s.hook = func(_ *peerRemovalControlFake, args []string) {
			if slices.Contains(args, "peer_list") {
				if queries++; queries == 2 {
					final.block()
				}
			}
		}
		var status ProcessQuiescenceAcknowledgment
		err := requireOverlapQueued(t, final, func() (err error) {
			status, err = r.AcknowledgeProcessQuiescence(t.Context())
			return err
		}, func(ctx context.Context) error {
			before := len(s.calls)
			err := m.AddDirectory(ctx, "/other")
			if len(s.calls) != before {
				t.Error("local overlap entered during final proof")
			}
			return err
		}, func() {})
		if err != nil || !status.Acknowledged || !r.processQuiescenceAcknowledged {
			t.Fatalf("fresh final proof did not commit under gate: %+v %v", status, err)
		}
	})
}
