package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdobservation"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// ReceiverStatus observes the selected pool/namespace and an exact
// owned receiver cohort. Ready means scope discovery and native leader/member
// agreement, including an owned leader. It requires no mirrored image and
// proves neither image replay nor delivery of a particular write/checkpoint.
// ForeignInstances makes the exact-cohort predicate false; it means neither
// that another fixture shares the receiving pool nor that one is unhealthy.
//
// Daemons holds per-daemon detail keyed by daemon name. LeaderDaemonName and
// LeaderInstanceID identify an owned daemon claiming leadership. Its report
// can disagree with another receiver's view during election.
//
// Instances are all native members that the leader in Daemons lists, and are
// empty without one. They are not limited to the requested daemons: an owned
// daemon that was not requested appears here, though not in Daemons, and keeps
// Ready false. ForeignInstances are the members, or the leaders that requested
// daemons report, that the observation could not attribute to a daemon of this
// fixture. Such an instance can belong to another fixture, but also to an
// owned daemon, requested or not, whose instance was never read because it
// stopped earlier or because its read failed or timed out.
//
// DaemonProblems holds short reason codes per daemon, such as
// receiver-scope-not-ready or receiver-leader-converging.
type ReceiverStatus struct {
	Pool, SourceNamespace, DestinationNamespace string
	SourceFSID, DestinationFSID                 string
	SourcePoolID, DestinationPoolID             int64
	PeerID                                      string
	ExpectedDaemons                             []string
	Daemons                                     map[string]ReceiverDaemonStatus
	LeaderDaemonName, LeaderInstanceID          string
	Instances, ForeignInstances                 []string
	DaemonProblems                              map[string]string
	Ready                                       bool
}

// ReceiverDaemonStatus is one current owned receiver's selected native
// pool/peer and namespace discovery, not an aggregate image replay state.
type ReceiverDaemonStatus struct {
	ContainerID, ClientName, StartedAt      string
	InstanceID, LeaderInstanceID, PoolState string
	Running, NamespaceDiscovered, Leader    bool
}

type rbdReceiverMemberWitness struct {
	daemon      *Daemon
	handle      testcontainers.Container
	cid, client string
}

type rbdReceiverWitness struct {
	peer     *rbdReceiverPeerIdentity
	clusters *rbdReceiverClusterIdentities
	pools    *rbdMirrorPoolIdentities
	policies *rbdMirrorPolicyIdentities
	names    []string
	members  map[string]rbdReceiverMemberWitness
	allOwned bool
	scope    [3]string
	binding  *rbdNamespaceBindingIdentity
}

// ReceiverStatus reads an exact owned cohort in this link's configured scope.
// It checks cohort identity and peer binding beyond the local election reported by Daemon.Status.
// With no names, all current owned daemons (including stopped/partial ones)
// are expected. Explicit names support waiting for an HA survivor while another
// owned daemon is stopped. It never adopts a process, bootstraps a peer or
// creates an image. The wait for the fixture's gate, behind another observation
// or a mutation, is bounded by ctx alone. Once the gate is held, the observation
// takes at most 30 seconds or until ctx ends, including member admission. A
// partial report may accompany an error.
//
// Ready requires that every expected daemon runs, has discovered the pool, peer
// and exact namespace mapping and reports a unique instance; that exactly one
// owned daemon is leader with a member set equal to the expected set; and that
// every member reports the same leader. Instances that cannot be attributed to
// this fixture (ForeignInstances) make Ready false. When a leader or member is
// not a requested daemon, the other owned daemons are read, for at most five
// seconds each, only to tell whether it is theirs. A failure of that read is
// not an error and leaves the instance in ForeignInstances. A fixture with no
// daemons is a successful, non-ready observation. Ready can be true while the
// destination has not yet learned the remote mirror UUID: it is a discovery
// and election check only.
//
//purpose:observation
func (m *Container) ReceiverStatus(ctx context.Context, expectedDaemons ...string) (ReceiverStatus, error) {
	status, _, err := m.receiverStatus(ctx, expectedDaemons, nil)
	return status, err
}

// WaitReceiverReady waits up to four minutes, bounded by ctx, for the exact
// selected cohort's scope discovery and leader/member agreement. It pins the
// original cluster/pool/policy/peer generation and owned handles/container IDs
// on its first admitted observation; same-name replacement is never adopted.
// Same-container Stop/Start may produce a new native instance. Polls release
// the fixture lock. Cancellation returns the last useful report, with Ready
// cleared. The error's text names the operation and the site of the last failed
// read; its secret-safe chain keeps only the context causes and the error
// category. A read that only the end of ctx cut does not replace an earlier
// failure.
//
// With zero daemons it waits until ctx ends.
//
//purpose:observation
func (m *Container) WaitReceiverReady(ctx context.Context, expectedDaemons ...string) (ReceiverStatus, error) {
	if m == nil {
		return ReceiverStatus{}, rbdReceiverRefusal("RBD receiver fixture is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	return waitRBDReceiverReady(ctx, time.Second, func(ctx context.Context, previous *rbdReceiverWitness) (ReceiverStatus, *rbdReceiverWitness, error) {
		return m.receiverStatus(ctx, expectedDaemons, previous)
	})
}

// rbdReceiverWaitEnded reports a wait that ended, its context's error, with the
// last failed reads. Their causes keep only their classification, and the only
// context error is the one that ended the wait.
func rbdReceiverWaitEnded(ctx context.Context, ended, lastErr error) error {
	err := rbdReceiverQuery(ctx, "wait RBD receiver readiness", multicluster.JoinEnded(ended, lastErr)).(*rbdReceiverObservationError)
	if reads := failedRBDReads(lastErr); reads != "" {
		err.message += "; last failed read: " + reads
	}
	return err
}

func waitRBDReceiverReady(ctx context.Context, interval time.Duration, observe func(context.Context, *rbdReceiverWitness) (ReceiverStatus, *rbdReceiverWitness, error)) (ReceiverStatus, error) {
	var last ReceiverStatus
	var witness *rbdReceiverWitness
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			last.Ready = false
			return last, rbdReceiverWaitEnded(ctx, err, lastErr)
		}
		current, captured, err := observe(ctx, witness)
		if witness == nil && captured != nil {
			witness = captured
		}
		if current.PeerID != "" {
			last = current
		}
		if err != nil {
			last.Ready = false
		}
		lastErr = multicluster.RetainWaitQueryCause(ctx, lastErr, err)
		if err := ctx.Err(); err != nil {
			last.Ready = false
			return last, rbdReceiverWaitEnded(ctx, err, lastErr)
		}
		if rbdReceiverPermanent(err) {
			return last, err
		}
		if err == nil && current.Ready {
			return current, nil
		}
		select {
		case <-ctx.Done():
			last.Ready = false
			return last, rbdReceiverWaitEnded(ctx, ctx.Err(), lastErr)
		case <-time.After(interval):
		}
	}
}

func (m *Container) receiverWitness(scope *rbdReceiverScope, names []string, previous *rbdReceiverWitness) (*rbdReceiverWitness, error) {
	if m.closed || !m.receiver.setupConfirmed || m.pair.sourceClient == nil || m.pair.destinationClient == nil || m.pair.config.Source == nil || m.pair.config.Destination == nil || m.receiver.clusters == nil || m.receiver.peer == nil || m.pair.poolIdentities == nil || m.pair.policyIdentities == nil {
		return nil, rbdReceiverRefusal("RBD receiver bootstrap capability is unavailable or unconfirmed")
	}
	if err := scope.guard(m); err != nil {
		return nil, err
	}
	all := len(names) == 0
	owned := make(map[string]*Daemon)
	for _, d := range m.roster.daemons {
		if d == nil || d.DaemonName == "" || owned[d.DaemonName] != nil {
			return nil, rbdReceiverGuard("RBD owned receiver inventory is malformed")
		}
		owned[d.DaemonName] = d
	}
	if all {
		for name := range owned {
			names = append(names, name)
		}
	} else {
		names = slices.Clone(names)
	}
	slices.Sort(names)
	for i, name := range names {
		if validateRBDMirrorDaemonName(name) != nil || i > 0 && names[i-1] == name || owned[name] == nil {
			return nil, rbdReceiverRefusal("RBD expected receiver names must be distinct owned daemons")
		}
	}
	w := &rbdReceiverWitness{peer: m.receiver.peer, clusters: m.receiver.clusters, pools: m.pair.poolIdentities, policies: scope.policies, names: names, members: make(map[string]rbdReceiverMemberWitness), allOwned: all, scope: scope.selection, binding: scope.binding}
	for _, name := range names {
		member, ok := owned[name].receiverMember()
		if !ok {
			return nil, rbdReceiverGuard("RBD original owned receiver handle or identity is unavailable or substituted")
		}
		w.members[name] = member
	}
	if previous != nil {
		if previous.peer != w.peer || previous.peer.generation != m.receiver.generation || previous.clusters != w.clusters || previous.pools != w.pools || previous.policies != w.policies || previous.binding != w.binding || previous.allOwned != w.allOwned || previous.scope != w.scope || !slices.Equal(previous.names, w.names) {
			return nil, rbdReceiverGuard("RBD original receiver scope or cohort changed while waiting")
		}
		for name, current := range w.members {
			if old, ok := previous.members[name]; !ok || old.daemon != current.daemon || !sameRBDReceiverHandle(old.handle, current.handle) || old.cid != current.cid || old.client != current.client {
				return nil, rbdReceiverGuard("RBD original owned receiver changed while waiting")
			}
		}
		return previous, nil
	}
	return w, nil
}

// receiverMember returns the witness of the daemon's original container, or
// false if its handle or identity is missing or was substituted.
func (d *Daemon) receiverMember() (rbdReceiverMemberWitness, bool) {
	if d.Container == nil || d.receiverHandle == nil || !sameRBDReceiverHandle(d.Container, d.receiverHandle) || !rbdReceiverContainerID(d.receiverContainerID) || d.receiverDaemonName != d.DaemonName || d.Container.GetContainerID() != d.receiverContainerID || d.ClientName != d.receiverClientName {
		return rbdReceiverMemberWitness{}, false
	}
	return rbdReceiverMemberWitness{d, d.receiverHandle, d.receiverContainerID, d.receiverClientName}, true
}

// recordReceiverInstance remembers a native instance ID that was read from
// one of the daemons. Container.mu is held.
func (r *rbdDaemonRoster) recordReceiverInstance(id string) {
	if !rbdReceiverInstance(id) {
		return
	}
	if r.receiverInstances == nil {
		r.receiverInstances = make(map[string]bool)
	}
	r.receiverInstances[id] = true
}

// rbdOwnedReceiverReadBound limits the read of one owned daemon that the
// caller did not request, so that a frozen one cannot use up the observation.
const rbdOwnedReceiverReadBound = 5 * time.Second

// attributeOwnedReceivers removes from result.ForeignInstances the instances
// known to be of this fixture's daemons, requested or not. A daemon that was
// not requested is read only while an instance is left that no earlier read
// attributes. Its report, problem or failure is not part of the requested
// cohort's observation. Container.mu is held.
func (m *Container) attributeOwnedReceivers(ctx context.Context, scope *rbdReceiverScope, result *ReceiverStatus) {
	attribute := func() {
		result.ForeignInstances = slices.DeleteFunc(result.ForeignInstances, func(id string) bool { return m.roster.receiverInstances[id] })
	}
	attribute()
	for _, d := range m.roster.daemons {
		if len(result.ForeignInstances) == 0 {
			break
		}
		member, ok := d.receiverMember()
		if !ok || slices.Contains(result.ExpectedDaemons, d.DaemonName) {
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, rbdOwnedReceiverReadBound)
		observed, _ := m.readRBDReceiver(readCtx, scope, member, rbdReceiverRead)
		cancel()
		m.roster.recordReceiverInstance(observed.report.InstanceID)
		attribute()
	}
	if len(result.ForeignInstances) == 0 {
		result.ForeignInstances = nil
	}
}

func (m *Container) receiverStatus(ctx context.Context, names []string, previous *rbdReceiverWitness) (ReceiverStatus, *rbdReceiverWitness, error) {
	return m.receiverStatusForScope(ctx, nil, names, previous)
}

func (m *Container) receiverStatusForScope(ctx context.Context, scope *rbdReceiverScope, names []string, previous *rbdReceiverWitness) (_ ReceiverStatus, _ *rbdReceiverWitness, observationErr error) {
	var result ReceiverStatus
	if m == nil {
		return result, previous, rbdReceiverRefusal("RBD receiver fixture is unavailable")
	}
	observation := rbdobservation.Begin(ctx, "receiver")
	var cancel context.CancelFunc = func() {}
	defer func() {
		observation.Finish(ctx, observationErr)
		cancel()
	}()
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return result, previous, rbdReceiverQuery(ctx, "admit RBD receiver observation", err)
	}
	defer func() {
		observation.Releasing()
		m.mu.Unlock()
	}()
	observation.Acquired("validate-fixture")
	ctx, cancel = rbdGateContext(ctx)
	observation.Stage("capture-receiver-witness")
	if scope == nil {
		scope = m.pair.originalReceiverScope()
	}
	w, err := m.receiverWitness(scope, names, previous)
	if err != nil {
		return result, previous, err
	}
	result = ReceiverStatus{
		Pool: scope.selection[0], SourceNamespace: scope.selection[1], DestinationNamespace: scope.selection[2],
		SourceFSID: w.clusters.source, DestinationFSID: w.clusters.destination, SourcePoolID: w.pools.source, DestinationPoolID: w.pools.destination, PeerID: w.peer.uuid,
		ExpectedDaemons: slices.Clone(w.names), Daemons: make(map[string]ReceiverDaemonStatus), DaemonProblems: make(map[string]string),
	}
	observation.Stage("validate-original-identities")
	if err := m.checkRBDReceiverScopeIdentities(ctx, scope); err != nil {
		return result, w, err
	}
	var failures []error
	first := make(map[string]rbdReceiverNativeObservation)
	second := make(map[string]rbdReceiverNativeObservation)
	observation.Stage("read-receiving-processes")
	for pass, observations := range []map[string]rbdReceiverNativeObservation{first, second} {
		for _, name := range w.names {
			member := w.members[name]
			observed, err := m.readRBDReceiver(ctx, scope, member, rbdReceiverRead)
			observations[name] = observed
			m.roster.recordReceiverInstance(observed.report.InstanceID)
			result.Daemons[name] = observed.report
			if observed.problem != "" {
				result.DaemonProblems[name] = observed.problem
			}
			if err != nil {
				failures = append(failures, atRBDSite("daemon "+name, err))
				var classified *rbdReceiverObservationError
				if errors.As(err, &classified) && classified.permanent {
					return result, w, errors.Join(failures...)
				}
			}
			if pass == 1 && !reflect.DeepEqual(first[name], observed) {
				result.DaemonProblems[name] = "receiver-observation-changing"
			}
		}
	}
	deriveRBDReceiverElection(&result, second)
	m.attributeOwnedReceivers(ctx, scope, &result)
	observation.Stage("confirm-original-identities")
	if err := m.checkRBDReceiverScopeIdentities(ctx, scope); err != nil {
		return result, w, errors.Join(append(failures, err)...)
	}
	if _, err := m.receiverWitness(scope, names, w); err != nil {
		return result, w, errors.Join(append(failures, err)...)
	}
	if err := ctx.Err(); err != nil {
		return result, w, rbdReceiverQuery(ctx, "confirm RBD receiver observation", errors.Join(append(failures, err)...))
	}
	if len(failures) != 0 {
		// The identities are confirmed; the recorded stage is the one that
		// failed, not the last one reached.
		observation.Stage("read-receiving-processes")
		return result, w, errors.Join(failures...)
	}
	result.Ready = len(w.names) > 0 && result.LeaderDaemonName != "" && len(result.ForeignInstances) == 0 && len(result.DaemonProblems) == 0
	return result, w, nil
}

type rbdReceiverNativeObservation struct {
	report  ReceiverDaemonStatus
	members []string
	problem string
}

func (m *Container) readRBDReceiver(ctx context.Context, scope *rbdReceiverScope, member rbdReceiverMemberWitness, read rbdNativeRead) (rbdReceiverNativeObservation, error) {
	var result rbdReceiverNativeObservation
	result.report.ContainerID, result.report.ClientName = member.cid, member.client
	if err := clusterutil.LockMutex(ctx, &member.daemon.mu); err != nil {
		return result, read.query(ctx, "admit RBD receiving process observation", err)
	}
	defer member.daemon.mu.Unlock()
	if member.daemon.terminated {
		result.problem = "receiver-terminated"
		return result, nil
	}
	if !member.daemon.receiverStartupConfirmed {
		result.problem = "receiver-startup-unconfirmed"
		return result, nil
	}
	before, err := member.handle.State(ctx)
	if err != nil {
		result.problem = "receiver-state-query-failed"
		return result, read.query(ctx, "inspect RBD receiving process", err)
	}
	if !normalRBDReceiverProcess(before) {
		result.problem = "receiver-not-running"
		return result, nil
	}
	pid, started := before.Pid, before.StartedAt
	result.report.Running, result.report.StartedAt = true, started
	data, execErr := read.daemonStatusReply(ctx, member.handle, "read RBD receiving process discovery")
	after, err := member.handle.State(ctx)
	if err != nil {
		result.problem = "receiver-state-query-failed"
		return result, read.query(ctx, "recheck RBD receiving process", err)
	}
	if !normalRBDReceiverProcess(after) || started != after.StartedAt || pid != after.Pid {
		result.problem = "receiver-process-changing"
		result.report.Running = false
		return result, nil
	}

	if execErr != nil {
		result.problem = "receiver-status-query-failed"
		return result, execErr
	}
	selected, present, err := decodeRBDReceiverDiscovery(data, scope.selection[0], m.receiver.peer)
	if err != nil {
		result.problem = "receiver-status-invalid"
		return result, read.guard(err.Error())
	}
	if !present {
		result.problem = "receiver-scope-undiscovered"
	} else {
		result.report.PoolState, result.report.InstanceID, result.report.LeaderInstanceID = selected.state, selected.instance, selected.leaderInstance
		result.report.Leader, result.members = selected.leader, slices.Clone(selected.members)
		result.report.NamespaceDiscovered = slices.Contains(selected.namespaces, rbdReceiverNamespace{scope.selection[2], scope.selection[1]})
		if selected.state != "running" {
			result.problem = "receiver-pool-not-running"
		} else if !result.report.NamespaceDiscovered {
			result.problem = "receiver-namespace-undiscovered"
		}
	}
	return result, nil
}

func normalRBDReceiverProcess(state *container.State) bool {
	if state == nil || !state.Running || state.Paused || state.Restarting || state.Dead || state.Status != container.StateRunning || state.Pid <= 0 || state.Error != "" {
		return false
	}
	start, err := time.Parse(time.RFC3339Nano, state.StartedAt)
	return err == nil && !start.IsZero()
}

type rbdReceiverNamespace struct{ local, remote string }
type rbdReceiverDiscovery struct {
	state, instance, leaderInstance string
	leader                          bool
	members                         []string
	namespaces                      []rbdReceiverNamespace
}

// decodeRBDReceiverDiscovery reads the selected pool and peer row of an
// rbd-mirror status report. The report's shape, not a cluster's release,
// selects the decoder: the status comes from the daemon image, which can run
// another release than the cluster's client toolkit. Ceph 19 rows have
// namespaces and no namespace_replayers; one report never mixes the shapes.
func decodeRBDReceiverDiscovery(data []byte, pool string, peer *rbdReceiverPeerIdentity) (rbdReceiverDiscovery, bool, error) {
	var selected rbdReceiverDiscovery
	if err := rbdReceiverRead.json(data); err != nil {
		return selected, false, err
	}
	var native struct {
		Pools json.RawMessage `json:"pool_replayers"`
	}
	if json.Unmarshal(data, &native) != nil {
		return selected, false, rbdReceiverGuard("decode RBD receiver pool discovery")
	}
	var rows []rbdReceiverPoolRow
	if len(native.Pools) == 0 || json.Unmarshal(native.Pools, &rows) != nil || rows == nil {
		return selected, false, rbdReceiverGuard("decode RBD receiver pool discovery array")
	}
	expectedPeer := "uuid: " + peer.uuid + " cluster: " + peer.site + " client: " + peer.client
	found := false
	// Every row is validated, not only the selected one, so a malformed
	// sibling refuses the whole report.
	for _, row := range rows {
		legacy := row.legacyShape()
		if legacy != rows[0].legacyShape() {
			return selected, false, rbdReceiverGuard("RBD receiver discovery mixes release shapes")
		}
		entry, err := row.decode(legacy)
		if err != nil {
			return selected, false, err
		}
		if row.Pool == nil || *row.Pool != pool || *row.Peer != expectedPeer {
			continue
		}
		if found {
			return selected, false, rbdReceiverGuard("RBD selected receiver pool/peer discovery is ambiguous")
		}
		selected, found = entry, true
	}
	return selected, found, nil
}

// rbdReceiverPoolRow is one pool_replayers row of the rbd-mirror status.
type rbdReceiverPoolRow struct {
	Pool           *string         `json:"pool"`
	Peer           *string         `json:"peer"`
	State          *string         `json:"state"`
	Instance       *string         `json:"instance_id"`
	LeaderInstance *string         `json:"leader_instance_id"`
	Leader         *bool           `json:"leader"`
	Instances      json.RawMessage `json:"instances"`
	Namespaces     json.RawMessage `json:"namespace_replayers"`
	LegacyImages   json.RawMessage `json:"image_replayers"`
	LegacyNames    json.RawMessage `json:"namespaces"`
}

// legacyShape reports whether the row has the Ceph 19 shape: namespaces
// without namespace_replayers.
func (row rbdReceiverPoolRow) legacyShape() bool {
	return len(row.Namespaces) == 0 && len(row.LegacyNames) != 0
}

// decode validates the row's identity, state, namespaces and election fields;
// a running row must report its pool, instance, leader and, as leader, its
// membership.
func (row rbdReceiverPoolRow) decode(legacy bool) (rbdReceiverDiscovery, error) {
	if row.Peer == nil || *row.Peer == "" || row.State == nil || !slices.Contains([]string{"running", "error", "stopped", "stopped (manual)"}, *row.State) {
		return rbdReceiverDiscovery{}, rbdReceiverGuard("decode RBD receiver discovery identity/state")
	}
	if legacy {
		converted, err := legacyRBDNamespaceReplayers(row.LegacyImages, row.LegacyNames, *row.State)
		if err != nil {
			return rbdReceiverDiscovery{}, err
		}
		row.Namespaces = converted
	}
	entry := rbdReceiverDiscovery{state: *row.State}
	var err error
	if entry.namespaces, err = decodeRBDReceiverNamespaces(row.Namespaces); err != nil {
		return rbdReceiverDiscovery{}, err
	}
	if row.Instance != nil {
		if !rbdReceiverInstance(*row.Instance) {
			return rbdReceiverDiscovery{}, rbdReceiverGuard("decode RBD receiver native instance")
		}
		entry.instance = *row.Instance
	}
	if row.LeaderInstance != nil {
		if *row.LeaderInstance != "" && !rbdReceiverInstance(*row.LeaderInstance) {
			return rbdReceiverDiscovery{}, rbdReceiverGuard("decode RBD receiver native leader instance")
		}
		entry.leaderInstance = *row.LeaderInstance
	}
	if row.Leader != nil {
		entry.leader = *row.Leader
	}
	if len(row.Instances) != 0 {
		if entry.members, err = decodeRBDReceiverMembers(row.Instances); err != nil {
			return rbdReceiverDiscovery{}, err
		}
	}
	if *row.State == "running" && (row.Pool == nil || *row.Pool == "" || row.Instance == nil || row.LeaderInstance == nil || row.Leader == nil || entry.leader && len(row.Instances) == 0) {
		return rbdReceiverDiscovery{}, rbdReceiverGuard("decode RBD running receiver election fields")
	}
	return entry, nil
}

// decodeRBDReceiverNamespaces reads namespace_replayers: each namespace once,
// with both names and an image_replayers array.
func decodeRBDReceiverNamespaces(raw json.RawMessage) ([]rbdReceiverNamespace, error) {
	var namespaces []struct {
		Local  *string         `json:"local_namespace"`
		Remote *string         `json:"remote_namespace"`
		Images json.RawMessage `json:"image_replayers"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &namespaces) != nil || namespaces == nil {
		return nil, rbdReceiverGuard("decode RBD receiver namespace discovery array")
	}
	var result []rbdReceiverNamespace
	seen := make(map[string]bool)
	for _, namespace := range namespaces {
		var images []json.RawMessage
		if namespace.Local == nil || namespace.Remote == nil || seen[*namespace.Local] || len(namespace.Images) == 0 || json.Unmarshal(namespace.Images, &images) != nil || images == nil {
			return nil, rbdReceiverGuard("decode RBD receiver namespace discovery identity")
		}
		seen[*namespace.Local] = true
		result = append(result, rbdReceiverNamespace{*namespace.Local, *namespace.Remote})
	}
	return result, nil
}

// decodeRBDReceiverMembers reads the instances array: distinct valid native
// instance IDs, returned sorted.
func decodeRBDReceiverMembers(raw json.RawMessage) ([]string, error) {
	var members []string
	if json.Unmarshal(raw, &members) != nil || members == nil {
		return nil, rbdReceiverGuard("decode RBD receiver native membership")
	}
	seen := make(map[string]bool)
	for _, id := range members {
		if !rbdReceiverInstance(id) || seen[id] {
			return nil, rbdReceiverGuard("decode RBD receiver duplicate or invalid membership")
		}
		seen[id] = true
	}
	slices.Sort(members)
	return members, nil
}

// legacyRBDNamespaceReplayers rebuilds the namespace_replayers array of later
// releases from Ceph 19's rbd-mirror status. That release reports the default
// namespace's image_replayers on the pool row and each named namespace as
// {name, image_replayers}; it mirrors only same-named namespaces.
func legacyRBDNamespaceReplayers(images, names json.RawMessage, state string) (json.RawMessage, error) {
	type replayer struct {
		Local  string          `json:"local_namespace"`
		Remote string          `json:"remote_namespace"`
		Images json.RawMessage `json:"image_replayers"`
	}
	var named []struct {
		Name   *string         `json:"name"`
		Images json.RawMessage `json:"image_replayers"`
	}
	if len(names) == 0 || json.Unmarshal(names, &named) != nil || named == nil {
		return nil, rbdReceiverGuard("decode Ceph 19 RBD receiver namespace discovery")
	}
	// A failed pool can have no default namespace replayer at all.
	if state == "error" && len(images) == 0 && len(named) == 0 {
		return json.RawMessage("[]"), nil
	}
	if len(images) == 0 {
		return nil, rbdReceiverGuard("missing Ceph 19 RBD default namespace discovery")
	}
	replayers := []replayer{{Images: images}}
	for _, namespace := range named {
		if namespace.Name == nil || *namespace.Name == "" || len(namespace.Images) == 0 {
			return nil, rbdReceiverGuard("decode Ceph 19 RBD receiver namespace identity")
		}
		replayers = append(replayers, replayer{*namespace.Name, *namespace.Name, namespace.Images})
	}
	data, err := json.Marshal(replayers)
	if err != nil {
		return nil, rbdReceiverGuard("encode Ceph 19 RBD receiver namespace discovery")
	}
	return data, nil
}

func deriveRBDReceiverElection(result *ReceiverStatus, observations map[string]rbdReceiverNativeObservation) {
	e := rbdReceiverElection{result: result, observations: observations, owned: make(map[string]bool), ready: make(map[string]bool)}
	for _, name := range result.ExpectedDaemons {
		if id := observations[name].report.InstanceID; rbdReceiverInstance(id) {
			e.owned[id] = true
		}
	}
	leader := e.findLeader()
	if leader == "" {
		e.reportNoOwnedLeader()
		return
	}
	e.checkLeaderView(leader)
}

// rbdReceiverElection derives one receiver status from the expected daemons'
// observations: owned holds every valid instance ID an expected daemon
// reports, ready the IDs of the daemons whose receiving scope is ready.
type rbdReceiverElection struct {
	result       *ReceiverStatus
	observations map[string]rbdReceiverNativeObservation
	owned, ready map[string]bool
}

// findLeader marks every expected daemon whose receiving scope is not ready,
// every repeated instance ID and every second claimed leader, and returns the
// single ready daemon that reports itself as leader, or "".
func (e rbdReceiverElection) findLeader() string {
	var leader string
	for _, name := range e.result.ExpectedDaemons {
		o := e.observations[name]
		if !o.report.Running || o.report.PoolState != "running" || !o.report.NamespaceDiscovered || !rbdReceiverInstance(o.report.InstanceID) {
			if e.result.DaemonProblems[name] == "" {
				e.result.DaemonProblems[name] = "receiver-scope-not-ready"
			}
			continue
		}
		if e.ready[o.report.InstanceID] {
			e.result.DaemonProblems[name] = "receiver-instance-ambiguous"
		}
		e.ready[o.report.InstanceID] = true
		if o.report.Leader {
			if leader != "" {
				e.result.DaemonProblems[name], e.result.DaemonProblems[leader] = "receiver-leader-ambiguous", "receiver-leader-ambiguous"
			} else {
				leader = name
			}
		}
	}
	return leader
}

// reportNoOwnedLeader records the leaders that no owned daemon is, and marks
// every daemon without another problem as not having seen an owned leader.
func (e rbdReceiverElection) reportNoOwnedLeader() {
	foreign := make(map[string]bool)
	for _, observation := range e.observations {
		id := observation.report.LeaderInstanceID
		if rbdReceiverInstance(id) && !e.owned[id] {
			foreign[id] = true
		}
	}
	for id := range foreign {
		e.result.ForeignInstances = append(e.result.ForeignInstances, id)
	}
	slices.Sort(e.result.ForeignInstances)
	for _, name := range e.result.ExpectedDaemons {
		if e.result.DaemonProblems[name] == "" {
			e.result.DaemonProblems[name] = "owned-leader-unobserved"
		}
	}
}

// checkLeaderView records the leader and its membership, the members that no
// owned daemon is, and marks a leader whose membership is not exactly the
// ready owned daemons, and every daemon that follows another leader.
func (e rbdReceiverElection) checkLeaderView(leader string) {
	l := e.observations[leader]
	e.result.LeaderDaemonName, e.result.LeaderInstanceID, e.result.Instances = leader, l.report.InstanceID, slices.Clone(l.members)
	var expected []string
	for id := range e.ready {
		expected = append(expected, id)
	}
	slices.Sort(expected)
	for _, id := range l.members {
		if !e.owned[id] {
			e.result.ForeignInstances = append(e.result.ForeignInstances, id)
		}
	}
	if l.report.LeaderInstanceID != l.report.InstanceID || !slices.Equal(expected, l.members) || len(e.ready) != len(e.result.ExpectedDaemons) {
		e.result.DaemonProblems[leader] = "receiver-membership-converging"
	}
	for _, name := range e.result.ExpectedDaemons {
		if e.observations[name].report.LeaderInstanceID != l.report.InstanceID {
			e.result.DaemonProblems[name] = "receiver-leader-converging"
		}
	}
}

func sameRBDReceiverHandle(a, b testcontainers.Container) bool {
	if a == nil || b == nil {
		return false
	}
	x, y := reflect.ValueOf(a), reflect.ValueOf(b)
	return x.Kind() == reflect.Pointer && y.Kind() == reflect.Pointer && x.Type() == y.Type() && x.Pointer() == y.Pointer()
}
