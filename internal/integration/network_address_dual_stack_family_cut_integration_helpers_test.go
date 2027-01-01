package integration_test

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// dualStackActor holds one librados session whose MON session
// mon_host_override starts on argv[2], and runs operations on request. For
// each request n the test writes /tmp/<tag>.go.<n>: {"id", "op", "wait"}
// starts the operation op (mon: an fsid MON command, mgr: a pg stat MGR
// command, write: write_full of the hex "data" to "name", read: read "name")
// in its own thread, and {"id", "op": "join", "wait"} waits again for an
// operation started earlier. The actor waits up to "wait" seconds and writes
// to /tmp/<tag>.<n>.json whether the operation is done, its errno, the
// SHA-256 of what it read, its duration, the client's instance ID and the
// process's own TCP connections. It keeps a librados log of its MON client and
// messages in /tmp/<tag>.log. Operation timeouts are 120 seconds, so an
// operation on a cut path stays pending instead of failing.
var dualStackActor = dualStackSockets + dualStackActorBody

//go:embed scripts/dual_stack_actor.py
var dualStackActorBody string

// dualStackProbe connects to each endpoint in argv with a 3-second timeout
// and prints the first bytes it received, or the error.
const dualStackProbe = `import json,socket,sys
out={}
for endpoint in sys.argv[1:]:
    host,port=endpoint.rsplit(':',1)
    try:
        s=socket.create_connection((host.strip('[]'),int(port)),timeout=3)
        try:
            out[endpoint]=s.recv(9).decode(errors='replace')
        finally:
            s.close()
    except OSError as e:
        out[endpoint]='error:'+type(e).__name__
print(json.dumps(out))
`

// dualStackOracle reads the objects argv[2:] of pool argv[1] with a new
// librados session and prints the SHA-256 of each.
const dualStackOracle = `import hashlib,json,sys,rados
c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'rados_osd_op_timeout':'30'})
c.connect()
try:
    io=c.open_ioctx(sys.argv[1])
    print(json.dumps({name:hashlib.sha256(io.read(name,1<<20)).hexdigest() for name in sys.argv[2:]}))
    io.close()
finally:
    c.shutdown()
`

// actorResult is the actor's report of one request.
type actorResult struct {
	ID       string  `json:"id"`
	Done     bool    `json:"done"`
	Errno    int     `json:"errno"`
	SHA      string  `json:"sha"`
	MS       float64 `json:"ms"`
	Instance uint64  `json:"instance"`
	// Connections are the process's own TCP connections in every state.
	Connections []actorConnection `json:"connections"`
	session     *dualStackSession
}

// actorConnection is one TCP connection of the actor's process. Unacked
// bytes with retransmits mean that the peer does not answer on it.
type actorConnection struct {
	Endpoints   [4]any `json:"endpoints"`
	State       string `json:"state"`
	Unacked     int    `json:"unacked"`
	Retransmits int    `json:"retransmits"`
}

func (c actorConnection) String() string {
	local, _ := pythonEndpoint(c.Endpoints[0], c.Endpoints[1])
	remote, _ := pythonEndpoint(c.Endpoints[2], c.Endpoints[3])
	return fmt.Sprintf("%s->%s/%s/unacked=%d/retransmits=%d", local, remote, c.State, c.Unacked, c.Retransmits)
}

func (r actorResult) String() string {
	if !r.Done {
		return fmt.Sprintf("%s:pending/connections=%v", r.ID, r.Connections)
	}
	return fmt.Sprintf("%s:errno=%d/%.0fms", r.ID, r.Errno, r.MS)
}

// actorRequests holds, by ID, the requests that started an actor's
// operations.
type actorRequests map[string]map[string]any

// check validates result as the actor's report of request: whether the
// operation is done, its errno and, for a read, the SHA-256 of what it read
// against want. A join is checked against the request that started the
// operation it waits for, so a read that completes only after Restore must
// still return the bytes of the object it started to read. For a done read,
// check returns the SHA-256 it compared.
func (started actorRequests) Check(request map[string]any, result actorResult, done bool, want map[string]string) (string, error) {
	id, _ := request["id"].(string)
	origin := request
	if request["op"] == "join" {
		var ok bool
		if origin, ok = started[id]; !ok {
			return "", fmt.Errorf("join %s: no operation was started with that ID", id)
		}
	} else {
		started[id] = request
	}
	if result.ID != id {
		return "", fmt.Errorf("%v: report for %q", request, result.ID)
	}
	if result.Done != done || (done && result.Errno != 0) {
		return "", fmt.Errorf("%v: %+v, want done=%v", request, result, done)
	}
	if !done || origin["op"] != "read" {
		return "", nil
	}
	name, _ := origin["name"].(string)
	if expected, ok := want[name]; !ok || result.SHA != expected {
		return "", fmt.Errorf("%s %s of %s: SHA-256 %q, want %q", id, request["op"], name, result.SHA, expected)
	}
	return fmt.Sprintf("%s:sha256(%s)=%s", id, name, result.SHA), nil
}

// actorLogLines is how much of an actor's librados log a failure prints.
const actorLogLines = "200"

// familyActor is a running dualStackActor process.
type familyActor struct {
	ctr     testcontainers.Container
	tag     string
	n       int
	actor   *integrationActor[heldResult]
	started actorRequests
}

func startFamilyActor(t *testing.T, ctx context.Context, ctr testcontainers.Container, tag, monHost, pool string) *familyActor {
	actor := &familyActor{ctr: ctr, tag: tag, started: actorRequests{}}
	actor.actor = launchIntegrationActor(context.WithoutCancel(ctx), func(ctx context.Context) heldResult {
		code, reader, err := ctr.Exec(ctx, []string{"timeout", "1100", "python3", "-c", dualStackActor, tag, monHost, pool}, tcexec.Multiplexed())
		var output []byte
		if err == nil {
			output, err = io.ReadAll(reader)
		}
		return heldResult{code, output, err}
	})
	t.Cleanup(func() { cleanupHeldActor(t, actor.actor, ctr, tag) })
	return actor
}

// call sends one request and returns the actor's report.
func (a *familyActor) call(t *testing.T, ctx context.Context, request map[string]any) actorResult {
	t.Helper()
	data, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	n := a.n
	a.n++
	trigger := fmt.Sprintf("/tmp/%s.go.%d", a.tag, n)
	if err := a.ctr.CopyToContainer(ctx, data, trigger+".tmp", 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, err := a.ctr.Exec(ctx, []string{"mv", trigger + ".tmp", trigger}); err != nil || code != 0 {
		t.Fatalf("%s request %d: exit %d: %v", a.tag, n, code, err)
	}
	wait, _ := request["wait"].(int)
	deadline := time.Now().Add(time.Duration(wait)*time.Second + time.Minute)
	for {
		select {
		case <-a.actor.done:
			result := a.actor.result
			t.Fatalf("%s ended at request %d: exit %d: %s %v\nlibrados log:\n%s", a.tag, n, result.code, result.output, result.err, a.log(ctx))
		default:
		}
		code, reader, err := a.ctr.Exec(ctx, []string{"cat", fmt.Sprintf("/tmp/%s.%d.json", a.tag, n)}, tcexec.Multiplexed())
		if err == nil && code == 0 {
			output, readErr := io.ReadAll(reader)
			if readErr != nil {
				t.Fatal("incomplete actor/socket evidence:", readErr)
			}
			var result actorResult
			if err := json.Unmarshal(output, &result); err != nil {
				t.Fatalf("%s request %d: %s", a.tag, n, output)
			}
			tag := fmt.Sprintf("%s-%s", a.tag, result.ID)
			result.session = &dualStackSession{client: a.ctr, tag: tag, sockets: parseSocketListing(t, tag, output)}
			return result
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not answer request %d; librados log:\n%s", a.tag, n, a.log(ctx))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// log returns the end of the actor's librados log, which records why a MON
// session was lost and which address it reconnects to.
func (a *familyActor) log(ctx context.Context) string {
	code, reader, err := a.ctr.Exec(ctx, []string{"tail", "-n", actorLogLines, "/tmp/" + a.tag + ".log"}, tcexec.Multiplexed())
	if err != nil {
		return err.Error()
	}
	output, err := io.ReadAll(reader)
	if err != nil || code != 0 {
		return fmt.Sprintf("exit %d: %s %v", code, output, err)
	}
	return string(output)
}

func (a *familyActor) release(t *testing.T, ctx context.Context) {
	t.Helper()
	if code, _, err := a.ctr.Exec(ctx, []string{"touch", "/tmp/" + a.tag + ".release"}); err != nil || code != 0 {
		t.Fatalf("release %s: exit %d: %v", a.tag, code, err)
	}
	joinCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	result, err := a.actor.wait(joinCtx)
	if err != nil {
		t.Fatal("actor command reader did not join:", err)
	}
	if result.err != nil || result.code != 0 {
		t.Fatalf("%s: exit %d: %s %v", a.tag, result.code, result.output, result.err)
	}
}

// familyCutState is what must not change because of a cut: MON quorum,
// up OSDs, the active MGR and the blocklist.
type familyCutState struct {
	quorum    []string
	up        []int
	mgrGID    uint64
	blocklist int
}

func readFamilyCutState(t *testing.T, ctx context.Context, cluster *ceph.Container) familyCutState {
	t.Helper()
	quorum, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	addresses, err := harness.ObserveCluster(cluster).DaemonAddresses(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var up []int
	for _, osd := range addresses.OSDs {
		if osd.Up && osd.In {
			up = append(up, osd.ID)
		}
	}
	status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	output, err := cluster.Ceph(ctx, "osd", "blocklist", "ls", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	// The command prints one JSON list per kind of entry (Tentacle prints the
	// address and the range blocklist, "[][]" when both are empty).
	var blocklist []json.RawMessage
	decoder := json.NewDecoder(strings.NewReader(string(output)))
	for decoder.More() {
		var entries []json.RawMessage
		if err := decoder.Decode(&entries); err != nil {
			t.Fatalf("osd blocklist ls: %v: %s", err, output)
		}
		blocklist = append(blocklist, entries...)
	}
	names := slices.Clone(quorum.QuorumNames)
	slices.Sort(names)
	return familyCutState{quorum: names, up: up, mgrGID: status.ActiveGID, blocklist: len(blocklist)}
}

func (s familyCutState) String() string {
	return fmt.Sprintf("quorum=%v up=%v mgr_gid=%d blocklist=%d", s.quorum, s.up, s.mgrGID, s.blocklist)
}

// v2Endpoint returns the v2 entry of a vector in the given family.
func v2Endpoint(vector []ceph.EntityAddress, v6 bool) netip.AddrPort {
	for _, entry := range vector {
		addr := netip.MustParseAddrPort(entry.Addr)
		if entry.Type == "v2" && addr.Addr().Is6() == v6 {
			return addr
		}
	}
	return netip.AddrPort{}
}

// testDualStackFamilyCut starts a dual-stack cluster with one MON, one MGR
// and two OSDs, with osd.1 listing its IPv6 address first. A client container
// runs the librados actor v6, whose MON session mon_host_override starts on
// mon.a's IPv6 address. The test then blackholes, with NetworkProfile Peer,
// PeerPort and Loss 100 on the client container, first its packets to mon.a's
// IPv6 v2 address and then those to osd.1's IPv6 v2 address. During each cut
// the operation of the v6 actor on that path stays pending while the same
// daemon keeps serving over IPv4 and the actor's other paths complete; after
// Restore the pending operation completes on the same session without the test
// issuing it again. Last, osd.1's container restarts and the v6 actor reads
// from the new process.
//
// The MON serves a second actor, v4, which opens its session over mon.a's
// IPv4 address during the cut. mon_host_override selects only the first
// session: a client that loses it reconnects to the first address in the
// monmap, which is the IPv6 address that is cut, so a session opened before
// the cut would have to survive until the command.
func testDualStackFamilyCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	netem := harness.NetemImage(t)
	image, roles := harness.IntegrationImages(t)
	const pool = "tc-family-cut"
	opts := append(roles, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2).WithPoolDefaults(1, 1)),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithAddressFamily(ceph.AddressDualStack)),
		ceph.WithConfigFile(dualStackOrderConfig(t, "osd.1")))
	cluster, client := harness.NewServiceClusterRun(t, ceph.Run, image, opts...)
	addresses, _ := waitDualStackAddresses(t, ctx, cluster, 1, 2)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	objects := objectsPerPrimary(t, ctx, cluster, pool, 2)
	mon := addresses.Monitors[0]
	mon4, mon6 := v2Endpoint(mon.Addrs, false), v2Endpoint(mon.Addrs, true)
	osd0, osd1 := addresses.OSDs[0], addresses.OSDs[1]
	if familyOf(firstV2(osd0.Public)) != "ipv4" || familyOf(firstV2(osd1.Public)) != "ipv6" {
		t.Fatalf("osd.0 lists %s and osd.1 %s first", firstV2(osd0.Public), firstV2(osd1.Public))
	}
	osd1v4, osd1v6 := v2Endpoint(osd1.Public, false), v2Endpoint(osd1.Public, true)
	var osd1v1v6 netip.AddrPort
	for _, entry := range osd1.Public {
		if addr := netip.MustParseAddrPort(entry.Addr); entry.Type == "v1" && addr.Addr().Is6() {
			osd1v1v6 = addr
		}
	}
	mgr := addresses.ActiveManager
	monCtr, mgrCtr := monitorContainer(t, cluster, mon.Name), managerContainer(t, cluster, mgr.Name)
	osd0Ctr, osd1Ctr := osdContainer(t, cluster, 0), osdContainer(t, cluster, 1)

	v6 := startFamilyActor(t, ctx, client, "v6", "[v2:"+mon6.String()+"]", pool)
	payload := map[string][]byte{}
	want := map[string]string{}
	for _, name := range []string{objects[0], objects[1]} {
		payload[name] = []byte(strings.Repeat("family-cut/"+name+"/", 64))
		sum := sha256.Sum256(payload[name])
		want[name] = hex.EncodeToString(sum[:])
	}
	// held is the cut in effect, whose counters a failure reports.
	var held *fault.NetworkProfileLease
	cutCounters := func() string {
		if held == nil {
			return "no cut"
		}
		status, err := held.Status(ctx)
		return fmt.Sprintf("cut applied=%v dropped=%d sent=%d filters=%+v, %v", status.Applied, status.Drops, status.Packets, status.Filters, err)
	}
	// lastHash is the SHA-256 that the last expect compared for a read.
	var lastHash string
	expect := func(actor *familyActor, request map[string]any, done bool) actorResult {
		t.Helper()
		result := actor.call(t, ctx, request)
		hash, err := actor.started.Check(request, result, done, want)
		if err != nil {
			t.Fatalf("%s: %v\n%s\n%s librados log:\n%s", actor.tag, err, cutCounters(), actor.tag, actor.log(ctx))
		}
		lastHash = hash
		return result
	}
	var instance6 uint64
	sameInstance := func(result actorResult, want *uint64) {
		t.Helper()
		if *want == 0 {
			*want = result.Instance
		}
		if result.Instance != *want {
			t.Fatalf("%s: client instance %d, was %d", result.session.tag, result.Instance, *want)
		}
	}
	for i, name := range []string{objects[0], objects[1]} {
		sameInstance(expect(v6, map[string]any{"id": fmt.Sprintf("seed%d", i), "op": "write", "name": name, "data": hex.EncodeToString(payload[name]), "wait": 30}, true), &instance6)
	}
	before := expect(v6, map[string]any{"id": "before", "op": "mon", "wait": 30}, true)
	sameInstance(before, &instance6)
	baseline := []string{
		checkSessionTo(t, ctx, before.session, "mon.a", mon6.String(), monCtr),
		checkCompletedSession(t, ctx, before.session, "osd.0", osd0.Public, osd0Ctr),
		checkCompletedSession(t, ctx, before.session, "osd.1", osd1.Public, osd1Ctr),
	}
	state := readFamilyCutState(t, ctx, cluster)

	cut := func(peer netip.AddrPort) *fault.NetworkProfileLease {
		t.Helper()
		lease, err := fault.ApplyNetworkProfile(ctx, cluster, client, fault.NetworkProfile{HelperImage: netem, Plane: ceph.PublicNetworkPlane,
			Peer: peer.Addr(), PeerPort: peer.Port(), Loss: 100})
		if lease != nil {
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := lease.Restore(cleanup); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		if status, err := lease.Status(ctx); err != nil || !status.Applied || status.Loss != 100 {
			t.Fatalf("status of the cut to %s: %+v, %v", peer, status, err)
		}
		held = lease
		return lease
	}
	restore := func(lease *fault.NetworkProfileLease, peer netip.AddrPort) string {
		t.Helper()
		status, err := lease.Status(ctx)
		// With Loss 100 netem sends none of the selected packets.
		if err != nil || !status.Applied || status.Drops == 0 || status.Packets != 0 {
			t.Fatalf("the cut to %s sent %d and dropped %d selected packets: %v", peer, status.Packets, status.Drops, err)
		}
		if err := lease.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		held = nil
		if root := rootQdisc(t, ctx, netem, client, lease.Interface); root != "noqueue 0:" {
			t.Fatalf("root qdisc after Restore: %s", root)
		}
		filters, _ := json.Marshal(status.Filters)
		return fmt.Sprintf("dropped=%d sent=%d filters=%s", status.Drops, status.Packets, filters)
	}
	var receipts []string

	// MON: the v6 actor's packets to mon.a's IPv6 v2 address.
	lease := cut(mon6)
	monPending := expect(v6, map[string]any{"id": "mon-cut", "op": "mon", "wait": 8}, false)
	sameInstance(monPending, &instance6)
	var during []string
	for _, request := range []map[string]any{
		{"id": "mon-cut-osd0", "op": "read", "name": objects[0], "wait": 30},
		{"id": "mon-cut-osd1", "op": "read", "name": objects[1], "wait": 30},
		{"id": "mon-cut-mgr", "op": "mgr", "wait": 30},
	} {
		result := expect(v6, request, true)
		sameInstance(result, &instance6)
		during = append(during, "v6:"+result.String())
	}
	// The MGR session of the v6 actor goes to the MGR's first, IPv4, entry.
	mgrDuring := expect(v6, map[string]any{"id": "mon-cut-mgr2", "op": "mgr", "wait": 30}, true)
	sameInstance(mgrDuring, &instance6)
	during = append(during, "v6:"+checkCompletedSession(t, ctx, mgrDuring.session, "mgr."+mgr.Name, mgr.Addrs, mgrCtr))
	v4 := startFamilyActor(t, ctx, client, "v4", "[v2:"+mon4.String()+"]", pool)
	monIPv4 := expect(v4, map[string]any{"id": "mon-cut", "op": "mon", "wait": 30}, true)
	during = append(during, "v4:"+monIPv4.String()+":"+checkSessionTo(t, ctx, monIPv4.session, "mon.a", mon4.String(), monCtr))
	if _, ok := monIPv4.session.to(mon6.String()); ok {
		t.Fatalf("the v4 actor connected to %s", mon6)
	}
	dropped := restore(lease, mon6)
	v4.release(t, ctx)
	monAfter := expect(v6, map[string]any{"id": "mon-cut", "op": "join", "wait": 90}, true)
	sameInstance(monAfter, &instance6)
	monAgain := expect(v6, map[string]any{"id": "mon-after", "op": "mon", "wait": 30}, true)
	sameConnection(t, before, monAgain, mon6)
	receipts = append(receipts, fmt.Sprintf("cut=client->mon.a@%s %s pending=%s during=%v after_restore=%s,%s:%s",
		mon6, dropped, monPending, during, monAfter, monAgain, checkSessionTo(t, ctx, monAgain.session, "mon.a", mon6.String(), monCtr)))

	// OSD: the client's packets to osd.1's IPv6 v2 address, which librados
	// dials because osd.1 lists it first.
	lease = cut(osd1v6)
	readPending := expect(v6, map[string]any{"id": "osd-cut", "op": "read", "name": objects[1], "wait": 8}, false)
	sameInstance(readPending, &instance6)
	during = nil
	for _, request := range []map[string]any{
		{"id": "osd-cut-osd0", "op": "read", "name": objects[0], "wait": 30},
		{"id": "osd-cut-mon", "op": "mon", "wait": 30},
		{"id": "osd-cut-mgr", "op": "mgr", "wait": 30},
	} {
		result := expect(v6, request, true)
		sameInstance(result, &instance6)
		during = append(during, "v6:"+result.String())
	}
	// osd.1 keeps serving over IPv4 and on its IPv6 v1 port; only the
	// selected IPv6 v2 path is cut.
	code, reader, err := client.Exec(ctx, []string{"timeout", "60", "python3", "-c", dualStackProbe, osd1v6.String(), osd1v4.String(), osd1v1v6.String()}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	output, readErr := io.ReadAll(reader)
	if readErr != nil {
		t.Fatal("incomplete actor/socket evidence:", readErr)
	}
	var probe map[string]string
	if code != 0 || json.Unmarshal([]byte(strings.TrimSpace(string(output))), &probe) != nil {
		t.Fatalf("probe: exit %d: %s", code, output)
	}
	if !strings.HasPrefix(probe[osd1v6.String()], "error:") || !strings.HasPrefix(probe[osd1v4.String()], "ceph v2\n") || !strings.HasPrefix(probe[osd1v1v6.String()], "ceph v") {
		t.Fatalf("probes during the cut to %s: %q", osd1v6, probe)
	}
	dropped = restore(lease, osd1v6)
	// The join checks the bytes of the read started during the cut against
	// objects[1].
	readAfter := expect(v6, map[string]any{"id": "osd-cut", "op": "join", "wait": 90}, true)
	joined := lastHash
	sameInstance(readAfter, &instance6)
	if joined == "" {
		t.Fatalf("the joined read %s compared no SHA-256", readAfter)
	}
	readAgain := expect(v6, map[string]any{"id": "osd-after", "op": "read", "name": objects[1], "wait": 30}, true)
	sameConnection(t, before, readAgain, osd1v6)
	receipts = append(receipts, fmt.Sprintf("cut=client->osd.1@%s %s pending=%s during=%v probe=%q after_restore=%s,%s:%s joined=%s",
		osd1v6, dropped, readPending, during, probe, readAfter, readAgain, checkSessionTo(t, ctx, readAgain.session, "osd.1", osd1v6.String(), osd1Ctr), joined))

	// Restart: osd.1's container stops and starts again. The new process
	// advertises both families again with a new nonce, and the actor reaches
	// it over IPv6 on a new connection.
	var osd1Handle *ceph.OSDContainer
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		if osd.ID == 1 {
			osd1Handle = osd
		}
	}
	timeout := 10 * time.Second
	if err := osd1Handle.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	if err := osd1Handle.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var restarted ceph.OSDAddress
	deadline := time.Now().Add(3 * time.Minute)
	for {
		current, err := harness.ObserveCluster(cluster).DaemonAddresses(ctx)
		if err == nil && len(current.OSDs) == 2 && current.OSDs[1].Up && current.OSDs[1].Public[0].Nonce != osd1.Public[0].Nonce {
			restarted = current.OSDs[1]
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("osd.1 did not come back with a new nonce: %+v, %v", current.OSDs, err)
		}
		time.Sleep(time.Second)
	}
	checkDualStackVector(t, "restarted osd.1", restarted.Public)
	if familyOf(firstV2(restarted.Public)) != "ipv6" {
		t.Fatalf("restarted osd.1 lists %s first", firstV2(restarted.Public))
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	restartRead := expect(v6, map[string]any{"id": "osd-restart", "op": "read", "name": objects[1], "wait": 60}, true)
	sameInstance(restartRead, &instance6)
	receipts = append(receipts, fmt.Sprintf("restart=osd.1 %s->%s read=%s:%s", vectorString(osd1.Public), vectorString(restarted.Public),
		restartRead, checkCompletedSession(t, ctx, restartRead.session, "osd.1", restarted.Public, osd1Ctr)))

	v6.release(t, ctx)
	if after := readFamilyCutState(t, ctx, cluster); !slices.Equal(after.quorum, state.quorum) || !slices.Equal(after.up, state.up) || after.mgrGID != state.mgrGID || after.blocklist != state.blocklist {
		t.Fatalf("cluster state %s after the cuts, %s before", after, state)
	}
	// A new session reads both objects.
	code, reader, err = harness.ToolkitContainer(t, cluster).Exec(ctx, []string{"timeout", "120", "python3", "-c", dualStackOracle, pool, objects[0], objects[1]}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	output, err = io.ReadAll(reader)
	if err != nil {
		t.Fatal("incomplete family-cut oracle evidence:", err)
	}
	var oracle map[string]string
	if code != 0 || json.Unmarshal([]byte(strings.TrimSpace(string(output))), &oracle) != nil || oracle[objects[0]] != want[objects[0]] || oracle[objects[1]] != want[objects[1]] {
		t.Fatalf("oracle read: exit %d: %s, want %v", code, output, want)
	}
	t.Logf("DUAL_STACK_FAMILY_CUT_RECEIPT image=%s ceph=%s netem=%s mon.a=%s osd.0=%s osd.1=%s baseline=%v cuts=%q instances=v6:%d,v4:%d state=%s oracle=%v",
		harness.StaticFacts(cluster).Images.Essential, harness.StaticFacts(cluster).CephVersion, netem, vectorString(mon.Addrs), vectorString(osd0.Public), vectorString(osd1.Public),
		baseline, receipts, instance6, monIPv4.Instance, state, oracle)
}

// sameConnection checks that the actor reaches endpoint over the same TCP
// connection after a cut as before it: the session was not reopened.
func sameConnection(t *testing.T, before, after actorResult, endpoint netip.AddrPort) {
	t.Helper()
	old, ok := before.session.to(endpoint.String())
	current, found := after.session.to(endpoint.String())
	if !ok || !found || old != current {
		t.Fatalf("connection to %s: %v before the cut, %v after Restore", endpoint, old, current)
	}
}
