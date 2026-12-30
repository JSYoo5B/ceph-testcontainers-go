package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/network"
)

func topologyWait(t *testing.T, parent context.Context, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatalf("topology transition: %v", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// topologyWaitLast waits like topologyWait for check to report done, and keeps
// what the last attempt saw. check returns an error describing an observation
// that did not meet the condition, or the read that failed, so a timeout says
// whether the cluster answered with another state or stopped answering. check
// gets the wait's context, so a read that stops answering ends with the wait.
func topologyWaitLast(t *testing.T, parent context.Context, check func(context.Context) (bool, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	var last error
	for {
		done, err := check(ctx)
		if done && err == nil {
			return
		}
		// A read the wait's own deadline cut short says nothing new; keep the
		// observation before it unless there was none.
		if err != nil && (ctx.Err() == nil || last == nil) {
			last = err
		}
		select {
		case <-ctx.Done():
			t.Fatalf("topology transition: %v: last observation: %v", ctx.Err(), last)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func topologyRados(t *testing.T, ctx context.Context, client testcontainers.Container, phase string) {
	t.Helper()
	harness.TopologyExecOutput(t, ctx, client, "python3", "-c", `import rados, sys
payload = bytes(range(256)) * 256
with rados.Rados(conffile="/etc/ceph/ceph.conf", name="client.admin", conf={"client_mount_timeout": "10", "rados_mon_op_timeout": "10", "rados_osd_op_timeout": "20"}) as cluster:
    with cluster.open_ioctx("tc-topology") as io:
        if sys.argv[1] == "seed":
            io.write_full("retained", payload)
        assert io.read("retained", len(payload)) == payload
        io.write_full("fresh", payload[::-1])
        assert io.read("fresh", len(payload)) == payload[::-1]
print("fresh native librados authenticated I/O passed")`, phase)
	t.Logf("native RADOS topology %s passed", phase)
}

type topologySession struct {
	PID        int    `json:"pid"`
	Connection uint64 `json:"connection"`
	Token      string `json:"token"`
	Sequence   int    `json:"sequence"`
	Phase      string `json:"phase"`
	SHA256     string `json:"sha256"`
	finished   bool
}

func (session *topologySession) await(t *testing.T, ctx context.Context, client testcontainers.Container, sequence int) topologySession {
	t.Helper()
	data := harness.TopologyExecOutput(t, ctx, client, "python3", "-c", topologySessionAwaitScript, topologySessionDirectory, strconv.Itoa(sequence), strconv.Itoa(session.PID))
	var receipt topologySession
	if err := json.Unmarshal(data, &receipt); err != nil {
		t.Fatalf("decode retained librados acknowledgement: %v: %s", err, data)
	}
	payload := make([]byte, 256*256)
	for index := range payload {
		payload[index] = byte(index)
	}
	expectedSHA := fmt.Sprintf("%x", sha256.Sum256(payload))
	if receipt.PID != session.PID || receipt.Token != session.Token || receipt.Sequence != sequence || receipt.SHA256 != expectedSHA || (session.Connection != 0 && receipt.Connection != session.Connection) {
		t.Fatalf("retained connection or bytes changed: expected PID=%d connection=%d sequence=%d sha256=%s; got %+v", session.PID, session.Connection, sequence, expectedSHA, receipt)
	}
	return receipt
}

func (session *topologySession) Request(t *testing.T, ctx context.Context, client testcontainers.Container, phase string) topologySession {
	t.Helper()
	sequence := session.Sequence + 1
	data, err := json.Marshal(map[string]any{"sequence": sequence, "phase": phase, "token": session.Token})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CopyToContainer(ctx, data, fmt.Sprintf("%s/request-%d.json", topologySessionDirectory, sequence), 0o600); err != nil {
		t.Fatal(err)
	}
	receipt := session.await(t, ctx, client, sequence)
	if receipt.Phase != phase {
		t.Fatalf("retained librados acknowledged the wrong phase: %+v", receipt)
	}
	session.Sequence = sequence
	return receipt
}

func (session *topologySession) Check(t *testing.T, ctx context.Context, client testcontainers.Container, phase string) {
	t.Helper()
	receipt := session.Request(t, ctx, client, phase)
	t.Logf("same native librados session: PID=%d connection=%d phase=%s sequence=%d sha256=%s", receipt.PID, receipt.Connection, receipt.Phase, receipt.Sequence, receipt.SHA256)
}

func (session *topologySession) Finish(t *testing.T, ctx context.Context, client testcontainers.Container) {
	t.Helper()
	session.Request(t, ctx, client, "finished")
	session.finished = true
}

const topologySessionDirectory = "/tmp/tc-topology-session"

func startTopologyRadosSession(t *testing.T, ctx context.Context, client testcontainers.Container) *topologySession {
	t.Helper()
	token := strconv.FormatInt(time.Now().UnixNano(), 10)
	data := harness.TopologyExecOutput(t, ctx, client, "python3", "-c", topologySessionLaunchScript, topologySessionDirectory, token, topologySessionWorkerScript)
	var launched struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &launched); err != nil || launched.PID <= 1 {
		t.Fatalf("background librados process did not start: %v: %s", err, data)
	}
	session := &topologySession{PID: launched.PID, Token: token}
	t.Cleanup(func() {
		if session.finished {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		// Check the per-session token in cmdline before killing an owned PID.
		code, reader, err := client.Exec(cleanupCtx, harness.TopologyCommandWithTimeout(10*time.Second, "python3", "-c", `import os, signal, sys
pid, token = int(sys.argv[1]), sys.argv[2].encode()
try:
    command = open('/proc/%d/cmdline' % pid, 'rb').read().split(b'\0')
    if token in command:
        os.kill(pid, signal.SIGKILL)
except ProcessLookupError:
    pass
except FileNotFoundError:
    pass`, strconv.Itoa(session.PID), token), tcexec.Multiplexed())
		if err == nil {
			_, err = io.ReadAll(reader)
		}
		if err != nil || code != 0 {
			t.Errorf("stop retained librados process %d: exit=%d error=%v", session.PID, code, err)
		}
	})
	receipt := session.await(t, ctx, client, 0)
	if receipt.Connection == 0 || receipt.Phase != "ready" {
		t.Fatalf("retained librados ready handshake is incomplete: %+v", receipt)
	}
	session.Connection = receipt.Connection
	t.Logf("retained native librados ready: PID=%d connection=%d token=%s", session.PID, session.Connection, session.Token)
	return session
}

func topologyFreshConnection(t *testing.T, ctx context.Context, client testcontainers.Container, denied bool) {
	t.Helper()
	want := "connected"
	if denied {
		want = "denied"
	}
	data := harness.TopologyExecOutput(t, ctx, client, "python3", "-c", topologyFreshProbeScript, want)
	var result struct {
		State string `json:"state"`
		PID   int    `json:"pid"`
		Cause string `json:"cause"`
	}
	if err := json.Unmarshal(data, &result); err != nil || result.State != want || result.PID <= 1 {
		t.Fatalf("fresh authentication probe did not report %s: %v: %s", want, err, data)
	}
	t.Logf("fresh native librados authentication: PID=%d state=%s cause=%s", result.PID, result.State, result.Cause)
}

const topologySessionLaunchScript = `import json, os, subprocess, sys
directory, token, worker = sys.argv[1:]
os.mkdir(directory, 0o700)
with open(directory + '/worker.log', 'wb') as log:
    process = subprocess.Popen([sys.executable, '-u', '-c', worker, directory, token],
                               stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
print(json.dumps({'pid': process.pid}))
`

const topologySessionWorkerScript = `import hashlib, json, os, rados, sys, time
directory, token = sys.argv[1:]
payload = bytes(range(256)) * 256
pid = os.getpid()
connection = rados.Rados(conffile='/etc/ceph/ceph.conf', name='client.admin',
                         conf={'client_mount_timeout': '10', 'rados_mon_op_timeout': '10', 'rados_osd_op_timeout': '20'})
connection_id = id(connection)
def publish(filename, result):
    temporary = directory + '/' + filename + '.tmp'
    with open(temporary, 'w') as output:
        json.dump(result, output)
    os.replace(temporary, directory + '/' + filename)
def acknowledge(sequence, phase):
    publish('ack-%d.json' % sequence, {'pid': pid, 'connection': connection_id, 'token': token,
            'sequence': sequence, 'phase': phase, 'sha256': hashlib.sha256(payload).hexdigest()})
try:
    connection.connect()
    with connection.open_ioctx('tc-topology') as io:
        io.write_full('retained', payload)
        assert io.read('retained', len(payload) + 1) == payload
        acknowledge(0, 'ready')
        sequence = 1
        while True:
            path = directory + '/request-%d.json' % sequence
            try:
                with open(path) as request:
                    command = json.load(request)
            except (FileNotFoundError, json.JSONDecodeError):
                time.sleep(0.1)
                continue
            assert command['sequence'] == sequence and command['token'] == token
            assert id(connection) == connection_id and os.getpid() == pid
            if command['phase'] == 'finished':
                break
            assert io.read('retained', len(payload) + 1) == payload, 'retained binary payload differs'
            update = payload[::-1] + command['phase'].encode()
            name = 'session-%d' % sequence
            io.write_full(name, update)
            assert io.read(name, len(update) + 1) == update, 'retained-session write/read differs'
            acknowledge(sequence, command['phase'])
            sequence += 1
    connection.shutdown()
    acknowledge(sequence, 'finished')
except BaseException as error:
    publish('error.json', {'pid': pid, 'error': type(error).__name__ + ': ' + str(error)})
    raise
`

const topologySessionAwaitScript = `import json, os, sys, time
directory, sequence, pid = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
deadline = time.monotonic() + 40
while time.monotonic() < deadline:
    path = directory + '/ack-%d.json' % sequence
    if os.path.exists(path):
        print(open(path).read())
        break
    error = directory + '/error.json'
    if os.path.exists(error):
        raise RuntimeError(open(error).read())
    os.kill(pid, 0)
    time.sleep(0.1)
else:
    raise RuntimeError('retained librados process did not acknowledge sequence %d' % sequence)
`

const topologyFreshProbeScript = `import json, subprocess, sys
expected = sys.argv[1]
worker = r'''import json, os, rados
connection = rados.Rados(conffile='/etc/ceph/ceph.conf', name='client.admin',
                         conf={'client_mount_timeout': '10', 'rados_mon_op_timeout': '10', 'rados_osd_op_timeout': '20'})
print(json.dumps({'state': 'connecting', 'pid': os.getpid()}), flush=True)
try:
    connection.connect()
except rados.Error as error:
    print(json.dumps({'state': 'denied', 'pid': os.getpid(), 'cause': type(error).__name__}), flush=True)
else:
    payload = bytes(range(256)) * 256
    with connection.open_ioctx('tc-topology') as io:
        assert io.read('retained', len(payload) + 1) == payload
    print(json.dumps({'state': 'connected', 'pid': os.getpid(), 'cause': 'authenticated native read'}), flush=True)
    connection.shutdown()
'''
try:
    result = subprocess.run([sys.executable, '-u', '-c', worker], stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=25)
except subprocess.TimeoutExpired as error:
    output = error.stdout.decode() if isinstance(error.stdout, bytes) else error.stdout
    events = [json.loads(line) for line in (output or '').splitlines()]
    assert expected == 'denied' and len(events) == 1 and events[0]['state'] == 'connecting', 'fresh process stalled outside authentication'
    print(json.dumps({'state': 'denied', 'pid': events[0]['pid'], 'cause': 'fresh connect exceeded 25-second watchdog'}))
else:
    assert result.returncode == 0, 'fresh native probe failed: ' + result.stderr
    events = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(events) == 2 and events[0]['state'] == 'connecting' and events[-1]['state'] == expected, 'fresh native probe reported: ' + result.stdout
    print(json.dumps(events[-1]))
`

// topologyQuorumStall freezes every MON for longer than the CLI's 5 s
// connection timeout, as a stalled runner disk does, and runs a mutation
// through cluster.Ceph meanwhile. No MON answers the connection, so the CLI
// sends nothing; the call connects again and applies the mutation once the
// MONs answer, instead of failing with "timed out". Freezing only a
// majority is not enough: a MON that still holds its lease authenticates the
// client, and the command then waits for the quorum without a CLI timeout.
func topologyQuorumStall(t *testing.T, ctx context.Context, cluster *ceph.Container, frozen []*ceph.MonitorContainer) {
	t.Helper()
	pauses := make([]*fault.PauseLease, 0, len(frozen))
	resume := func() {
		for _, pause := range pauses {
			if err := pause.Resume(ctx); err != nil {
				t.Error(err)
			}
		}
		pauses = nil
	}
	defer resume()
	for _, mon := range frozen {
		pause, err := fault.Pause(ctx, cluster, mon.Container)
		if pause != nil {
			pauses = append(pauses, pause)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	const stall = 8 * time.Second
	value := strconv.FormatInt(time.Now().UnixNano(), 10)
	done := make(chan error, 1)
	started := time.Now()
	go func() {
		_, err := cluster.Ceph(ctx, "config-key", "set", "tc/quorum-stall", value)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a mutation completed without a quorum after %v: %v", time.Since(started), err)
	case <-time.After(stall):
	}
	resume()
	if err := <-done; err != nil {
		t.Fatalf("a mutation during a %v quorum stall returned %v", stall, err)
	}
	elapsed := time.Since(started)
	stored, err := cluster.Ceph(ctx, "config-key", "get", "tc/quorum-stall")
	if err != nil || string(stored) != value {
		t.Fatalf("the stalled mutation stored %q, %v", stored, err)
	}
	if _, err := cluster.Ceph(ctx, "config-key", "rm", "tc/quorum-stall"); err != nil {
		t.Fatal(err)
	}
	t.Logf("quorum stall of %v: the mutation connected again and applied after %v", stall, elapsed.Round(time.Millisecond))
}

// Each invocation runs in its own subtest so the external client goes away
// before another change or cluster cleanup. Only the network is shared.
func checkRestrictedConnection(t *testing.T, ctx context.Context, cluster *ceph.Container, admin testcontainers.Container, client *ceph.ClientConfig, fsid string, host bool, oldConfig []byte) {
	t.Helper()
	files, err := client.CurrentConnectionConfig(ctx)
	if err != nil {
		t.Fatal("could not export active client")
	}
	snapshot, err := client.ConnectionConfig()
	if err != nil || !bytes.Equal(files.Keyring, snapshot.Keyring) ||
		!bytes.Equal(monitorRollingWithoutBootstrap(files.Conf), monitorRollingWithoutBootstrap(snapshot.Conf)) {
		t.Fatal("client keyring or private settings changed")
	}
	quorum, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil || quorum.MonMap.FSID != fsid || len(quorum.MonMap.Mons) != 3 {
		t.Fatal("unexpected native cluster or membership")
	}
	var endpoints []string
	for _, mon := range quorum.MonMap.Mons {
		for _, addr := range mon.PublicAddrs.Addrvec {
			endpoint, _, _ := strings.Cut(addr.Addr, "/")
			endpoints = append(endpoints, addr.Type+":"+endpoint)
		}
	}
	slices.Sort(endpoints)
	matches := func(conf []byte) bool {
		return slices.Equal(monitorBootstrapAddressEndpoints(monitorRollingBootstrap(conf)), endpoints)
	}
	if got, err := cephconf.ClusterFSID(files.Conf); err != nil || got != fsid || len(endpoints) != 6 || !matches(files.Conf) {
		t.Fatal("export does not match the pinned FSID and native MON endpoints")
	}
	// Two old MONs survive. Connecting alone would accept a stale file.
	if oldConfig != nil && (!slices.Contains(quorum.QuorumNames, "replacement") || matches(oldConfig)) {
		t.Fatal("replacement quorum missing or old file passed the current MON address check")
	}

	facts := harness.StaticFacts(cluster)
	attach := network.WithNetworkName(nil, facts.NetworkName)
	if host {
		attach = testcontainers.WithHostConfigModifier(func(cfg *container.HostConfig) { cfg.NetworkMode = "host" })
	}
	ctr, err := testcontainers.Run(ctx, harness.NativeClientImage(t, facts.Images.Client), ceph.WithIdleEntrypoint(), attach)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal("start isolated native client")
	}
	harness.TopologyExecOutput(t, ctx, ctr, "sh", "-ec", `test ! -e /etc/ceph/ceph.client.admin.keyring && test ! -e /etc/ceph/keyring && test -z "$CEPH_ARGS"`)
	if ctr.CopyToContainer(ctx, files.Conf, "/etc/ceph/ceph.conf", 0o600) != nil ||
		ctr.CopyToContainer(ctx, files.Keyring, client.KeyringPath(), 0o600) != nil {
		t.Fatal("install restricted connection files")
	}

	// Seed and verify the protected bytes from an independent admin process.
	object, original, payload := rand.Text(), rand.Text(), rand.Text()
	harness.TopologyExecOutput(t, ctx, admin, "python3", "-c", protectedObject, "seed", object, original)
	code, _, err := ctr.Exec(ctx, harness.TopologyCommandWithTimeout(45*time.Second, "python3", "-c", restrictedObject, client.User(), fsid, object, payload))
	harness.TopologyExecOutput(t, ctx, admin, "python3", "-c", protectedObject, "verify", object, original)
	if err != nil || code != 0 {
		t.Fatalf("restricted connection, write/read or authorization check failed (exit %d)", code)
	}
}

const protectedObject = `import rados, sys
phase, obj, value = sys.argv[1:]
with rados.Rados(conffile="/etc/ceph/ceph.conf", name="client.admin") as cluster:
    with cluster.open_ioctx("tc-topology") as io:
        io.set_namespace("protected")
        if phase == "seed":
            io.write_full(obj, value.encode())
        if io.read(obj) != value.encode():
            sys.exit(1)
`

const restrictedObject = `import errno, rados, sys
user, fsid, obj, value = sys.argv[1:]
with rados.Rados(conffile="/etc/ceph/ceph.conf", rados_id=user) as cluster:
    if cluster.get_fsid() != fsid:
        sys.exit(2)
    with cluster.open_ioctx("tc-topology") as io:
        io.set_namespace("tenant")
        io.write_full(obj, value.encode())
        if io.read(obj) != value.encode():
            sys.exit(3)
        io.set_namespace("protected")
        try:
            io.write_full(obj, value.encode())
        except rados.Error as e:
            if abs(e.errno or 0) not in (errno.EACCES, errno.EPERM):
                sys.exit(4)
        else:
            sys.exit(5)
`
