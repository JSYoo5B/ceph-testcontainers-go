//go:build all || integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// backoffEvent is one line of a debug_ms 1 and debug_objecter 10 log that the
// backoff chain reads: an osd_backoff, osd_op or osd_op_reply message that the
// logging side received ("in") or sent ("out"), or an Objecter session reset.
// Gen numbers the connections of one sender in that log: it grows when the
// sender's address changes, when the per-connection sequence number does not
// grow, and after the Objecter reset that session.
type backoffEvent struct {
	Line  int    `json:"line"`
	Kind  string `json:"kind"`
	Dir   string `json:"dir,omitempty"`
	Local string `json:"local,omitempty"`
	Peer  string `json:"peer,omitempty"`
	Addr  string `json:"addr,omitempty"`
	Seq   uint64 `json:"seq,omitempty"`
	Gen   int    `json:"gen"`
	// Reconnect marks the first message of a later connection.
	Reconnect bool `json:"reconnect,omitempty"`
	// osd_backoff fields.
	PGID  string `json:"pgid,omitempty"`
	Op    string `json:"op,omitempty"`
	ID    uint64 `json:"id,omitempty"`
	Begin string `json:"begin,omitempty"`
	End   string `json:"end,omitempty"`
	Epoch uint32 `json:"epoch,omitempty"`
	// osd_op and osd_op_reply fields. Source is the request's entity, which a
	// client prints as "unknown.0" before its messenger stamps it.
	Source string `json:"source,omitempty"`
	Tid    uint64 `json:"tid,omitempty"`
	Object string `json:"object,omitempty"`
	Ops    string `json:"ops,omitempty"`
	Result int    `json:"result,omitempty"`
	Text   string `json:"-"`
}

var (
	backoffInLine  = regexp.MustCompile(`-- (\S+) <== (\S+) (\S+) (\d+) ==== (.*?) ==== \d+\+\d+\+\d+ \(`)
	backoffOutLine = regexp.MustCompile(`-- (\S+) --> (\S+) -- (.*?) -- 0x[0-9a-f]+ con `)
	backoffMessage = regexp.MustCompile(`^osd_backoff\((\S+) (block|unblock|ack-block) id (\d+) \[([^,\s]*),(\S*)\) e(\d+)\)(?: v\d+)?$`)
	backoffOp      = regexp.MustCompile(`^osd_op\((\S+)\.-?\d+:(\d+) (\S+) `)
	backoffOpObj   = regexp.MustCompile(`:::([A-Za-z0-9._-]+):head \[([^\]]*)\]`)
	backoffReply   = regexp.MustCompile(`^osd_op_reply\((\d+) (\S+) \[([^\]]*)\] v\S+ uv\d+(?: [a-z]+)? = (-?\d+)`)
	backoffReset   = regexp.MustCompile(`ms_handle_reset \S+ session \S+ (osd\.\d+)`)
)

// parseBackoffLog picks the events of the backoff chain out of one log.
func parseBackoffLog(lines []string) []backoffEvent {
	type connection struct {
		gen     int
		addr    string
		seq     uint64
		pending bool
	}
	connections := map[string]*connection{}
	var events []backoffEvent
	for index, line := range lines {
		if m := backoffReset.FindStringSubmatch(line); m != nil {
			if c := connections[m[1]]; c != nil {
				c.pending = true
			}
			events = append(events, backoffEvent{Line: index, Kind: "reset", Peer: m[1], Gen: -1, Text: line})
			continue
		}
		var event backoffEvent
		var message string
		if m := backoffInLine.FindStringSubmatch(line); m != nil {
			seq, _ := strconv.ParseUint(m[4], 10, 64)
			event = backoffEvent{Dir: "in", Local: plainAddr(m[1]), Peer: m[2], Addr: plainAddr(m[3]), Seq: seq}
			message = m[5]
		} else if m := backoffOutLine.FindStringSubmatch(line); m != nil {
			event = backoffEvent{Dir: "out", Local: plainAddr(m[1]), Addr: m[2]}
			message = m[3]
		} else {
			continue
		}
		if m := backoffMessage.FindStringSubmatch(message); m != nil {
			event.Kind, event.PGID, event.Op = "backoff", m[1], m[2]
			event.ID, _ = strconv.ParseUint(m[3], 10, 64)
			event.Begin, event.End = m[4], m[5]
			epoch, _ := strconv.ParseUint(m[6], 10, 32)
			event.Epoch = uint32(epoch)
		} else if m := backoffOp.FindStringSubmatch(message); m != nil {
			event.Kind, event.Source, event.PGID = "osd_op", m[1], m[3]
			event.Tid, _ = strconv.ParseUint(m[2], 10, 64)
			if o := backoffOpObj.FindStringSubmatch(message); o != nil {
				event.Object, event.Ops = o[1], o[2]
			}
		} else if m := backoffReply.FindStringSubmatch(message); m != nil {
			event.Kind, event.Object, event.Ops = "osd_op_reply", m[2], m[3]
			event.Tid, _ = strconv.ParseUint(m[1], 10, 64)
			event.Result, _ = strconv.Atoi(m[4])
		} else if event.Dir == "in" {
			// Any other received message still advances its sender's
			// connection, so a reconnect between two chain events is seen.
			event.Kind = "other"
		} else {
			continue
		}
		event.Line, event.Text = index, line
		if event.Dir == "in" {
			c := connections[event.Peer]
			switch {
			case c == nil:
				c = &connection{}
				connections[event.Peer] = c
			case c.pending || c.addr != event.Addr || event.Seq <= c.seq:
				c.gen++
				event.Reconnect = true
			}
			c.addr, c.seq, c.pending = event.Addr, event.Seq, false
			event.Gen = c.gen
		}
		if event.Kind != "other" || event.Reconnect {
			events = append(events, event)
		}
	}
	return events
}

// backoffTarget is what the chain must concern: the retained client, the
// primary of the seeded object's PG, the PG and the object. Op is the held
// request's operation, "read" or "writefull", and Scope what its BLOCK
// covers: "pg", the whole PG of a one-PG pool, or "object", the object alone.
type backoffTarget struct {
	Client  string `json:"client"`
	Primary string `json:"primary"`
	PGID    string `json:"pgid"`
	Object  string `json:"object"`
	Op      string `json:"op"`
	Scope   string `json:"scope"`
}

// covers reports whether a backoff message covers what the target's scope
// names: from the start of the pool's hash space to MAX for "pg", and the
// object's head alone, as an empty range at it, for "object".
func (t backoffTarget) covers(e backoffEvent) bool {
	pool, _, _ := strings.Cut(t.PGID, ".")
	switch t.Scope {
	case "pg":
		return e.Begin == pool+":00000000::::0" && e.End == "MAX"
	case "object":
		return e.Begin == e.End && strings.HasPrefix(e.Begin, pool+":") && strings.HasSuffix(e.Begin, ":::"+t.Object+":head")
	}
	return false
}

// backoffChain is the joined BLOCK, ACK_BLOCK and UNBLOCK of one backoff and
// the request it held. Block, Unblock and Reply come from the client's log,
// AckReceived and OpAtPrimary from the primary's. ExtraBlocks and Reconnects
// keep what else happened, so that noise stays visible.
type backoffChain struct {
	ClientAddr  string         `json:"client_addr"`
	Request     backoffEvent   `json:"request"`
	Block       backoffEvent   `json:"block"`
	AckSent     *backoffEvent  `json:"ack_sent,omitempty"`
	OpAtPrimary backoffEvent   `json:"op_at_primary"`
	AckReceived backoffEvent   `json:"ack_received"`
	Unblock     *backoffEvent  `json:"unblock,omitempty"`
	Reply       *backoffEvent  `json:"reply,omitempty"`
	ExtraBlocks []backoffEvent `json:"extra_blocks"`
	Reconnects  []backoffEvent `json:"reconnects"`
}

// sameRange reports whether two backoff messages name one backoff of one PG.
func (e backoffEvent) sameRange(other backoffEvent) bool {
	return e.PGID == other.PGID && e.ID == other.ID && e.Begin == other.Begin && e.End == other.End
}

// bindBackoffBlock joins the first half of the chain: the client sent the
// target's operation on the object, then received from the primary a BLOCK
// of the object's PG covering the target's scope, and the primary received
// an ACK_BLOCK with the same PG, ID, range and epoch from the client's
// address on the connection that also carried the request.
// Backoff IDs are per session, so an ID alone joins nothing.
func bindBackoffBlock(client, primary []backoffEvent, target backoffTarget) (backoffChain, error) {
	chain := backoffChain{ExtraBlocks: []backoffEvent{}, Reconnects: []backoffEvent{}}
	request := slices.IndexFunc(client, func(e backoffEvent) bool {
		return e.Kind == "osd_op" && e.Dir == "out" && e.Object == target.Object && strings.HasPrefix(e.Ops, target.Op+" ")
	})
	if request < 0 {
		return chain, fmt.Errorf("the client log has no %s of %s", target.Op, target.Object)
	}
	chain.Request = client[request]
	block := slices.IndexFunc(client, func(e backoffEvent) bool {
		return e.Line > chain.Request.Line && e.Kind == "backoff" && e.Dir == "in" && e.Op == "block" && e.Peer == target.Primary && e.PGID == target.PGID && target.covers(e)
	})
	if block < 0 {
		return chain, fmt.Errorf("the client received no BLOCK of %s covering the %s scope from %s after its %s", target.PGID, target.Scope, target.Primary, target.Op)
	}
	chain.Block, chain.ClientAddr = client[block], client[block].Local
	for _, e := range client {
		switch {
		case e.Kind == "backoff" && e.Dir == "in" && e.Op == "block" && e.Line != chain.Block.Line:
			chain.ExtraBlocks = append(chain.ExtraBlocks, e)
		case e.Kind == "backoff" && e.Dir == "out" && e.Op == "ack-block" && e.Line > chain.Block.Line && chain.AckSent == nil && e.sameRange(chain.Block):
			ack := e
			chain.AckSent = &ack
		}
		if e.Kind == "reset" || e.Reconnect {
			chain.Reconnects = append(chain.Reconnects, e)
		}
	}
	fromClient := func(e backoffEvent) bool {
		return e.Dir == "in" && e.Peer == target.Client && e.Addr == chain.ClientAddr
	}
	var acks []backoffEvent
	for _, e := range primary {
		if fromClient(e) && e.Kind == "backoff" && e.Op == "ack-block" && e.sameRange(chain.Block) {
			acks = append(acks, e)
		}
		if e.Peer == target.Client && e.Reconnect {
			chain.Reconnects = append(chain.Reconnects, e)
		}
	}
	if len(acks) == 0 {
		return chain, fmt.Errorf("%s logged no ACK_BLOCK of %s id %d from %s at %s", target.Primary, target.PGID, chain.Block.ID, target.Client, chain.ClientAddr)
	}
	for _, ack := range acks {
		op := slices.IndexFunc(primary, func(e backoffEvent) bool {
			return fromClient(e) && e.Kind == "osd_op" && e.Source == target.Client && e.Tid == chain.Request.Tid && e.Gen == ack.Gen && e.Line < ack.Line
		})
		if op < 0 {
			continue
		}
		if ack.Epoch != chain.Block.Epoch {
			return chain, fmt.Errorf("ACK_BLOCK id %d carries epoch %d, the BLOCK epoch %d", ack.ID, ack.Epoch, chain.Block.Epoch)
		}
		chain.AckReceived, chain.OpAtPrimary = ack, primary[op]
		return chain, nil
	}
	return chain, fmt.Errorf("no ACK_BLOCK id %d at %s came on the connection that carried %s tid %d", chain.Block.ID, target.Primary, target.Op, chain.Request.Tid)
}

// released reports whether the client log already shows an UNBLOCK of the
// chain's backoff or a reply to its request.
func (c backoffChain) released(client []backoffEvent) bool {
	return slices.ContainsFunc(client, func(e backoffEvent) bool {
		return e.Line > c.Block.Line && e.Dir == "in" && (e.Kind == "backoff" && e.Op == "unblock" && e.PGID == c.Block.PGID ||
			e.Kind == "osd_op_reply" && e.Tid == c.Request.Tid)
	})
}

// bindBackoffRelease completes a chain from bindBackoffBlock: the primary
// sent an UNBLOCK with the BLOCK's PG, ID and range on the same connection,
// at the BLOCK's epoch or a later one, before the expected OSD answered
// with the expected result. A reconnect between BLOCK and UNBLOCK leaves the chain unjoined.
func bindBackoffRelease(chain *backoffChain, client []backoffEvent, target backoffTarget, replyPeer string, result int) error {
	var others []uint64
	unblock := slices.IndexFunc(client, func(e backoffEvent) bool {
		if e.Line <= chain.Block.Line || e.Kind != "backoff" || e.Dir != "in" || e.Op != "unblock" || e.Peer != target.Primary {
			return false
		}
		if !e.sameRange(chain.Block) {
			others = append(others, e.ID)
			return false
		}
		return true
	})
	if unblock < 0 {
		return fmt.Errorf("the client received no UNBLOCK of %s id %d (other UNBLOCK ids %v)", chain.Block.PGID, chain.Block.ID, others)
	}
	e := client[unblock]
	if e.Gen != chain.Block.Gen || e.Addr != chain.Block.Addr {
		return fmt.Errorf("the connection to %s changed between BLOCK (connection %d) and UNBLOCK (connection %d)", target.Primary, chain.Block.Gen, e.Gen)
	}
	if e.Epoch < chain.Block.Epoch {
		return fmt.Errorf("UNBLOCK epoch %d precedes BLOCK epoch %d", e.Epoch, chain.Block.Epoch)
	}
	chain.Unblock = &e
	reply := slices.IndexFunc(client, func(e backoffEvent) bool {
		return e.Kind == "osd_op_reply" && e.Dir == "in" && e.Tid == chain.Request.Tid && e.Object == target.Object
	})
	if reply < 0 {
		return fmt.Errorf("the client received no reply to %s tid %d", target.Op, chain.Request.Tid)
	}
	r := client[reply]
	if r.Line < e.Line {
		return fmt.Errorf("%s tid %d was answered before the UNBLOCK", target.Op, chain.Request.Tid)
	}
	if r.Peer != replyPeer || r.Result != result {
		return fmt.Errorf("%s tid %d answered by %s with result %d", target.Op, chain.Request.Tid, r.Peer, r.Result)
	}
	chain.Reply = &r
	return nil
}

const (
	backoffPool    = "tc-backoff"
	backoffObject  = "backoff-read"
	backoffWorkdir = "/tmp/tc-backoff"
)

// backoffPayload is the object's content of one generation, as
// backoffPython's payload makes it: 16 KiB of (i*31 + generation) mod 256.
func backoffPayload(generation int) []byte {
	payload := make([]byte, 16<<10)
	for i := range payload {
		payload[i] = byte(i*31 + generation)
	}
	return payload
}

// backoffPython is the payload function the Python actors share with
// backoffPayload.
const backoffPython = `
def payload(generation):
    return bytes((i * 31 + generation) % 256 for i in range(16 << 10))
`

// backoffSeeder writes the object's generation given as its third argument
// with a fresh client and reads it back.
const backoffSeeder = `import json, sys, rados` + backoffPython + `
data = payload(int(sys.argv[3]))
with rados.Rados(conffile="/etc/ceph/ceph.conf") as cluster:
    with cluster.open_ioctx(sys.argv[1]) as io:
        io.write_full(sys.argv[2], data)
        assert io.read(sys.argv[2], len(data) + 1, 0) == data
        print(json.dumps({"version": io.get_last_version()}))`

// backoffVerifier reads the object with a fresh client.
const backoffVerifier = `import hashlib, json, sys, rados
with rados.Rados(conffile="/etc/ceph/ceph.conf") as cluster:
    with cluster.open_ioctx(sys.argv[1]) as io:
        try:
            data = io.read(sys.argv[2], (16 << 10) + 1, 0)
        except rados.ObjectNotFound:
            print(json.dumps({"missing": True}))
            sys.exit(0)
        print(json.dumps({"size": len(data), "sha256": hashlib.sha256(data).hexdigest(), "version": io.get_last_version()}))`

// backoffReader is the retained client. It stats the object, which opens
// its session with the primary, publishes "ready", and waits for its
// operation, "read" or "write", on its standard input. It then submits one
// asynchronous read of the object, or full write of the object's generation
// 2, with no client timeout, publishes "submitted" and prints the result
// when it completes, with what it then reads back after a write. Its
// messenger and Objecter log go to client.log.
const backoffReader = `import hashlib, json, os, sys, threading, time, rados` + backoffPython + `
pool, obj, workdir, op = sys.argv[1:5]
os.makedirs(workdir, exist_ok=True)
for name in ("ready", "submitted", "client.log"):
    if os.path.exists(os.path.join(workdir, name)):
        os.remove(os.path.join(workdir, name))
def publish(name, **fields):
    path = os.path.join(workdir, name)
    with open(path + ".tmp", "w") as f:
        json.dump(fields, f)
    os.rename(path + ".tmp", path)
conf = {"log_file": os.path.join(workdir, "client.log"), "log_to_file": "true", "log_to_stderr": "false",
        "err_to_stderr": "false", "debug_ms": "1", "debug_objecter": "10", "rados_osd_op_timeout": "0"}
with rados.Rados(conffile="/etc/ceph/ceph.conf", conf=conf) as cluster:
    with cluster.open_ioctx(pool) as io:
        size, _ = io.stat(obj)
        publish("ready", client="client.%d" % cluster.get_instance_id(), size=size, pid=os.getpid())
        if sys.stdin.readline().strip() != op:
            raise SystemExit("no %s signal" % op)
        done, result = threading.Event(), {}
        def complete(completion, data):
            result["rc"], result["data"] = completion.get_return_value(), data
            done.set()
        started = time.monotonic()
        if op == "read":
            io.aio_read(obj, size + 1, 0, complete)
        else:
            io.aio_write_full(obj, payload(2), lambda completion: complete(completion, None))
        publish("submitted", pid=os.getpid())
        done.wait()
        data = (result["data"] if op == "read" else io.read(obj, (16 << 10) + 1, 0)) or b""
        print(json.dumps({"rc": result["rc"], "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                          "seconds": round(time.monotonic() - started, 3)}))`

// backoffMark waits for the reader's named file and decodes it.
func backoffMark(t *testing.T, ctx context.Context, ctr testcontainers.Container, name string, reader *backoffRead) map[string]any {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if code, out, err := harness.SessionExec(ctx, ctr, "cat", backoffWorkdir+"/"+name); err == nil && code == 0 {
			var mark map[string]any
			if err := json.Unmarshal([]byte(out), &mark); err != nil {
				t.Fatalf("reader mark %s: %v %q", name, err, out)
			}
			return mark
		}
		select {
		case <-reader.done:
			t.Fatalf("the reader ended before %s: exit %d: %v: %.2048s", name, reader.result.ExitCode, reader.err, reader.result.Stderr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the reader did not publish %s", name)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// backoffRead is the retained reader while it runs.
type backoffRead struct {
	input  *ceph.NativeInput
	done   chan struct{}
	result ceph.NativeCommandResult
	err    error
}

func (r *backoffRead) finished() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// backoffClientLog reads the reader's log file whole.
func backoffClientLog(t *testing.T, ctx context.Context, ctr testcontainers.Container) []string {
	t.Helper()
	code, out, err := harness.SessionExec(ctx, ctr, "cat", backoffWorkdir+"/client.log")
	if err != nil || code != 0 {
		t.Fatalf("client log: exit %d: %v", code, err)
	}
	return strings.Split(out, "\n")
}

// backoffDaemonLog reads a daemon container's log, failing when it is longer
// than the bound, so that a truncated log never counts as a missing event.
func backoffDaemonLog(t *testing.T, ctx context.Context, ctr testcontainers.Container) []string {
	t.Helper()
	const limit = 256 << 20
	logs, err := ctr.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(io.LimitReader(logs, limit+1))
	_ = logs.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > limit {
		t.Fatalf("daemon log longer than %d bytes", limit)
	}
	return strings.Split(string(data), "\n")
}

// waitBackoffPG polls the pool's only PG until ok accepts it.
func waitBackoffPG(t *testing.T, parent context.Context, cluster *ceph.Container, pool, what string, ok func(ceph.PGState) bool) (ceph.PGState, uint32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	var last string
	for {
		snapshot, err := harness.PoolHandle(t, ctx, cluster, pool).PGs(ctx)
		if err == nil && len(snapshot.PGs) == 1 {
			if ok(snapshot.PGs[0]) {
				return snapshot.PGs[0], snapshot.OSDMapEpochAfter
			}
			last = fmt.Sprintf("%s up %v acting %v primary %d", snapshot.PGs[0].State, snapshot.PGs[0].Up, snapshot.PGs[0].Acting, snapshot.PGs[0].ActingPrimary)
		} else {
			last = fmt.Sprintf("%v, %d PGs", err, len(snapshot.PGs))
		}
		select {
		case <-ctx.Done():
			t.Fatalf("PG never %s: %s", what, last)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// peeredInactive reports a PG that peered without reaching active.
func peeredInactive(state string) bool {
	parts := strings.Split(state, "+")
	return slices.Contains(parts, "peered") && !slices.Contains(parts, "active")
}

// backoffPlacement is one observation of the PG.
type backoffPlacement struct {
	State   string `json:"state"`
	Up      []int  `json:"up"`
	Acting  []int  `json:"acting"`
	Primary int    `json:"primary"`
	Epoch   uint32 `json:"osdmap_epoch"`
}

func placementOf(pg ceph.PGState, epoch uint32) backoffPlacement {
	return backoffPlacement{State: pg.State, Up: pg.Up, Acting: pg.Acting, Primary: pg.ActingPrimary, Epoch: epoch}
}

// osdBackoffReceipt is the evidence of one PG-wide backoff that a native
// client observed. It is evidence for this release and image, not a
// Messenger decoder.
type osdBackoffReceipt struct {
	Release  string `json:"release"`
	Platform string `json:"platform"`
	Run      string `json:"run,omitempty"`
	Images   struct {
		OSD    string `json:"osd"`
		Client string `json:"client"`
	} `json:"images"`
	Target      backoffTarget    `json:"target"`
	Replica     string           `json:"replica"`
	Seeded      heldReadback     `json:"seeded"`
	Clean       backoffPlacement `json:"clean"`
	Held        backoffPlacement `json:"held"`
	StillHeld   backoffPlacement `json:"still_held"`
	After       backoffPlacement `json:"after"`
	Chain       backoffChain     `json:"chain"`
	ReadSeconds float64          `json:"read_seconds"`
	Read        heldReadback     `json:"read"`
	Cleanup     []string         `json:"cleanup"`
}

// testOSDBackoffReceipt makes the primary of a PG send a PG-wide backoff to
// a native client and records it. The pool has three replicas and min_size 3,
// so with noout set and one non-primary replica stopped the PG peers but
// cannot go active, and the primary answers an operation from a client whose
// connection has RADOS_BACKOFF with a BLOCK of the whole PG. One retained
// python-rados client, connected before the stop, submits one asynchronous
// read. Its log must show the BLOCK, and the primary's log the client's
// ACK_BLOCK, before the replica starts again; then the client must receive
// the UNBLOCK and the original read must complete with the seeded bytes.
// The test never lowers min_size, never takes a timed-out command as the
// backoff and writes the object only once, before the experiment.
func testOSDBackoffReceipt(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, client := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)))
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: backoffPool, PGNum: 1, Replicas: 3, MinSize: 3, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	receipt := osdBackoffReceipt{Platform: runtime.GOOS + "/" + runtime.GOARCH}
	if run := os.Getenv("GITHUB_RUN_ID"); run != "" {
		receipt.Run = run + "/" + os.Getenv("GITHUB_RUN_ATTEMPT")
	}
	seed, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", backoffSeeder, backoffPool, backoffObject, "0"}, Timeout: 2 * time.Minute,
		MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: "backoff seed",
	})
	if err != nil || seed.ExitCode != 0 || !seed.Complete() {
		t.Fatalf("seed: exit %d: %v: %.2048s", seed.ExitCode, err, seed.Stderr)
	}
	payload := backoffPayload(0)
	sum := sha256.Sum256(payload)
	receipt.Seeded = heldReadback{Size: len(payload), SHA256: hex.EncodeToString(sum[:])}
	if err := json.Unmarshal([]byte(harness.LastJSONLine(string(seed.Stdout))), &receipt.Seeded); err != nil || receipt.Seeded.Version == 0 {
		t.Fatalf("seed output: %v: %.512s", err, seed.Stdout)
	}
	clean, epoch := waitBackoffPG(t, ctx, cluster, backoffPool, "clean on three OSDs", func(pg ceph.PGState) bool {
		return pg.State == "active+clean" && len(pg.Acting) == 3 && slices.Equal(pg.Up, pg.Acting)
	})
	receipt.Clean = placementOf(clean, epoch)
	out, err := cluster.Ceph(ctx, "osd", "map", backoffPool, backoffObject, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var mapping heldMapping
	if err := json.Unmarshal(out, &mapping); err != nil || mapping.PGID != clean.PGID.String() || mapping.ActingPrimary != clean.ActingPrimary {
		t.Fatalf("osd map of %s: %v: %.1024s, PG %s primary %d", backoffObject, err, out, clean.PGID, clean.ActingPrimary)
	}
	var primary, replica *ceph.OSDContainer
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		switch {
		case osd.ID == clean.ActingPrimary:
			primary = osd
		case replica == nil && slices.Contains(clean.Acting, osd.ID):
			replica = osd
		}
	}
	if primary == nil || replica == nil {
		t.Fatalf("no primary and replica OSD containers for %+v", clean)
	}
	receipt.Target = backoffTarget{Primary: fmt.Sprintf("osd.%d", primary.ID), PGID: clean.PGID.String(), Object: backoffObject, Op: "read", Scope: "pg"}
	receipt.Replica = fmt.Sprintf("osd.%d", replica.ID)
	receipt.Images.OSD, receipt.Images.Client = imageID(t, ctx, primary), imageID(t, ctx, client)
	version := targetedJSON[map[string]string](t, ctx, cluster, "tell", receipt.Target.Primary, "version")
	receipt.Release = version["version"]

	// Bounded cleanup, independent of the test's own deadline: each restores
	// what it changed and records the outcome.
	restore := func(what string, fn func(context.Context) error) {
		restoreCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer stop()
		outcome := "restored"
		if err := fn(restoreCtx); err != nil {
			outcome = err.Error()
			t.Errorf("restore %s: %v", what, err)
		}
		receipt.Cleanup = append(receipt.Cleanup, what+": "+outcome)
	}
	debug, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: receipt.Target.Primary, Name: "debug_ms", Value: "1"})
	t.Cleanup(func() { restore("debug_ms of "+receipt.Target.Primary, debug.Restore) })
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(time.Minute); ; {
		value := targetedJSON[map[string]string](t, ctx, cluster, "tell", receipt.Target.Primary, "config", "get", "debug_ms")["debug_ms"]
		if strings.HasPrefix(value, "1/") || value == "1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s runs with debug_ms %q", receipt.Target.Primary, value)
		}
		time.Sleep(time.Second)
	}

	reader := startBackoffReader(t, ctx, cluster, client, backoffPool, backoffObject, restore)
	ready := backoffMark(t, ctx, client, "ready", reader)
	receipt.Target.Client, _ = ready["client"].(string)
	if size, _ := ready["size"].(float64); receipt.Target.Client == "" || int(size) != len(payload) {
		t.Fatalf("reader ready mark %v", ready)
	}

	noout, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
	t.Cleanup(func() { restore("noout", noout.Restore) })
	if err != nil {
		t.Fatal(err)
	}
	stopTimeout := 10 * time.Second
	if err := replica.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	stopped := true
	t.Cleanup(func() {
		if stopped {
			restore(receipt.Replica+" start", replica.Start)
		}
	})
	held, epoch := waitBackoffPG(t, ctx, cluster, backoffPool, "peered but inactive without "+receipt.Replica, func(pg ceph.PGState) bool {
		return peeredInactive(pg.State) && !slices.Contains(pg.Acting, replica.ID) && pg.ActingPrimary == primary.ID
	})
	receipt.Held = placementOf(held, epoch)

	if err := reader.input.Write(ctx, []byte("read\n")); err != nil {
		t.Fatal(err)
	}
	backoffMark(t, ctx, client, "submitted", reader)
	var chain backoffChain
	for deadline := time.Now().Add(2 * time.Minute); ; {
		clientEvents := parseBackoffLog(backoffClientLog(t, ctx, client))
		chain, err = bindBackoffBlock(clientEvents, parseBackoffLog(backoffDaemonLog(t, ctx, primary)), receipt.Target)
		if chain.released(clientEvents) || reader.finished() {
			t.Fatalf("the read was released while %s was stopped: %+v", receipt.Replica, chain)
		}
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no BLOCK and ACK_BLOCK chain while the PG was held: %v", err)
		}
		time.Sleep(time.Second)
	}
	still, epoch := waitBackoffPG(t, ctx, cluster, backoffPool, "still held", func(pg ceph.PGState) bool { return true })
	if !peeredInactive(still.State) || still.ActingPrimary != primary.ID || reader.finished() {
		t.Fatalf("the hold ended before the replica returned: %s primary %d, reader done %t", still.State, still.ActingPrimary, reader.finished())
	}
	receipt.StillHeld = placementOf(still, epoch)
	t.Logf("OSD_BACKOFF_RAW block: %s", chain.Block.Text)
	t.Logf("OSD_BACKOFF_RAW ack at %s: %s", receipt.Target.Primary, chain.AckReceived.Text)

	if err := replica.Start(ctx); err != nil {
		t.Fatal(err)
	}
	stopped = false
	select {
	case <-reader.done:
	case <-time.After(3 * time.Minute):
		t.Fatal("the held read did not complete after the replica returned")
	}
	if reader.err != nil || reader.result.ExitCode != 0 || !reader.result.Complete() {
		t.Fatalf("reader: exit %d, complete %t: %v: %.2048s", reader.result.ExitCode, reader.result.Complete(), reader.err, reader.result.Stderr)
	}
	var read struct {
		RC      int     `json:"rc"`
		Size    int     `json:"size"`
		SHA256  string  `json:"sha256"`
		Seconds float64 `json:"seconds"`
	}
	if err := json.Unmarshal([]byte(harness.LastJSONLine(string(reader.result.Stdout))), &read); err != nil {
		t.Fatalf("reader output: %v: %.512s", err, reader.result.Stdout)
	}
	receipt.Read = heldReadback{Client: receipt.Target.Client, Size: read.Size, SHA256: read.SHA256}
	receipt.ReadSeconds = read.Seconds
	if read.RC != len(payload) || read.Size != len(payload) || read.SHA256 != receipt.Seeded.SHA256 {
		t.Fatalf("held read returned %+v, want %d bytes with SHA-256 %s", read, len(payload), receipt.Seeded.SHA256)
	}

	clientEvents := parseBackoffLog(backoffClientLog(t, ctx, client))
	final, err := bindBackoffBlock(clientEvents, parseBackoffLog(backoffDaemonLog(t, ctx, primary)), receipt.Target)
	if err != nil || final.Block.Line != chain.Block.Line || final.AckReceived.Line != chain.AckReceived.Line {
		t.Fatalf("the chain moved after the replica returned: %v: %+v, was %+v", err, final, chain)
	}
	if err := bindBackoffRelease(&final, clientEvents, receipt.Target, receipt.Target.Primary, 0); err != nil {
		t.Fatal(err)
	}
	receipt.Chain = final
	t.Logf("OSD_BACKOFF_RAW unblock: %s", final.Unblock.Text)
	t.Logf("OSD_BACKOFF_RAW reply: %s", final.Reply.Text)

	after, epoch := waitBackoffPG(t, ctx, cluster, backoffPool, "clean again on three OSDs", func(pg ceph.PGState) bool {
		return pg.State == "active+clean" && len(pg.Acting) == 3 && slices.Contains(pg.Acting, replica.ID)
	})
	receipt.After = placementOf(after, epoch)
	if after.ActingPrimary != primary.ID {
		t.Fatalf("the primary moved from osd.%d to osd.%d", primary.ID, after.ActingPrimary)
	}
	restore("noout", noout.Restore)
	restore("debug_ms of "+receipt.Target.Primary, debug.Restore)
	data, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("OSD_BACKOFF_RECEIPT %s", data)
}

const (
	objectBackoffPool   = "tc-object-backoff"
	objectBackoffObject = "backoff-write"
)

// osdObjectBackoffReceipt is the evidence of one object-scoped backoff that
// a native client observed for a write to a degraded object. It is evidence
// for this release and image only.
type osdObjectBackoffReceipt struct {
	Release  string `json:"release"`
	Platform string `json:"platform"`
	Run      string `json:"run,omitempty"`
	Images   struct {
		OSD    string `json:"osd"`
		Client string `json:"client"`
	} `json:"images"`
	Target   backoffTarget    `json:"target"`
	Replica  string           `json:"replica"`
	Clean    backoffPlacement `json:"clean"`
	Down     backoffPlacement `json:"down"`
	Degraded backoffPlacement `json:"degraded"`
	// DownVersion is the object version written while the replica was down,
	// DegradedObjects how many objects the PG reported degraded just before
	// the held write.
	DownVersion     uint64           `json:"down_version"`
	DegradedObjects int64            `json:"degraded_objects"`
	Chain           backoffChain     `json:"chain"`
	WriteSeconds    float64          `json:"write_seconds"`
	ReaderReadback  heldReadback     `json:"reader_readback"`
	Readback        heldReadback     `json:"readback"`
	After           backoffPlacement `json:"after"`
	Cleanup         []string         `json:"cleanup"`
}

// waitDaemonConfig waits until daemon runs with option set to value.
func waitDaemonConfig(t *testing.T, ctx context.Context, cluster *ceph.Container, daemon, option, value string) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); ; {
		got := targetedJSON[map[string]string](t, ctx, cluster, "tell", daemon, "config", "get", option)[option]
		if got == value || strings.HasPrefix(got, value+"/") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s runs with %s %q", daemon, option, got)
		}
		time.Sleep(time.Second)
	}
}

// testOSDObjectBackoffReceipt makes the primary of a PG send an
// object-scoped backoff to a native client and records it. The pool has two
// replicas and min_size 1. With noout, norecover and nobackfill set, the
// object is rewritten while the replica is stopped, so once the replica
// returns the PG is active and the object is degraded, missing on the
// replica. The primary runs with osd_backoff_on_degraded, so a retained
// python-rados client's full write of the object gets a BLOCK of that object
// alone. The primary's log must show the client's ACK_BLOCK on the
// connection that carried the write, the client must then receive the
// UNBLOCK, which comes once the write has made the primary recover the
// object, and only then the write's reply, with result 0. A fresh client
// then reads the written bytes back.
func testOSDObjectBackoffReceipt(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	d := prepareDegradedObject(t, ctx)
	cluster, client, primary := d.cluster, d.client, d.primary
	flags, restore, receipt := d.flags, d.restore, d.receipt

	for _, setting := range []ceph.ConfigSetting{
		{Section: receipt.Target.Primary, Name: "debug_ms", Value: "1"},
		{Section: receipt.Target.Primary, Name: "osd_backoff_on_degraded", Value: "true"},
	} {
		set, err := override.SetConfig(ctx, cluster, setting)
		t.Cleanup(func() { restore(setting.Name+" of "+receipt.Target.Primary, set.Restore) })
		if err != nil {
			t.Fatal(err)
		}
		waitDaemonConfig(t, ctx, cluster, receipt.Target.Primary, setting.Name, setting.Value)
	}

	writer := &backoffRead{input: ceph.NewNativeInput(), done: make(chan struct{})}
	writeCtx, stopWriter := context.WithCancel(ctx)
	go func() {
		defer close(writer.done)
		writer.result, writer.err = cluster.RunNativeCommand(writeCtx, client, ceph.NativeCommand{
			Argv: []string{"python3", "-c", backoffReader, objectBackoffPool, objectBackoffObject, backoffWorkdir, "write"}, Timeout: 10 * time.Minute,
			MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: "retained backoff writer", Input: writer.input, MaxInput: 64,
		})
	}()
	t.Cleanup(func() {
		stopWriter()
		<-writer.done
		var unstopped *ceph.NativeCommandUnstoppedError
		if errors.As(writer.err, &unstopped) {
			restore("retained writer", unstopped.Stop)
		}
	})
	ready := backoffMark(t, ctx, client, "ready", writer)
	receipt.Target.Client, _ = ready["client"].(string)
	if receipt.Target.Client == "" {
		t.Fatalf("writer ready mark %v", ready)
	}
	still, _ := waitBackoffPG(t, ctx, cluster, objectBackoffPool, "still degraded", func(pg ceph.PGState) bool { return true })
	receipt.DegradedObjects = still.Stats.ObjectsDegraded
	if still.Stats.ObjectsDegraded == 0 || still.ActingPrimary != primary.ID {
		t.Fatalf("the object was recovered before the write: %s, %d degraded, primary %d", still.State, still.Stats.ObjectsDegraded, still.ActingPrimary)
	}
	if err := writer.input.Write(ctx, []byte("write\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-writer.done:
	case <-time.After(5 * time.Minute):
		t.Fatal("the held write did not complete")
	}
	if writer.err != nil || writer.result.ExitCode != 0 || !writer.result.Complete() {
		t.Fatalf("writer: exit %d, complete %t: %v: %.2048s", writer.result.ExitCode, writer.result.Complete(), writer.err, writer.result.Stderr)
	}
	var written struct {
		RC      int     `json:"rc"`
		Size    int     `json:"size"`
		SHA256  string  `json:"sha256"`
		Seconds float64 `json:"seconds"`
	}
	if err := json.Unmarshal([]byte(harness.LastJSONLine(string(writer.result.Stdout))), &written); err != nil {
		t.Fatalf("writer output: %v: %.512s", err, writer.result.Stdout)
	}
	payload := backoffPayload(2)
	sum := sha256.Sum256(payload)
	want := hex.EncodeToString(sum[:])
	receipt.ReaderReadback = heldReadback{Client: receipt.Target.Client, Size: written.Size, SHA256: written.SHA256}
	receipt.WriteSeconds = written.Seconds
	if written.RC != 0 || written.Size != len(payload) || written.SHA256 != want {
		t.Fatalf("held write returned %+v, want rc 0 and %d bytes with SHA-256 %s", written, len(payload), want)
	}

	clientEvents := parseBackoffLog(backoffClientLog(t, ctx, client))
	chain, err := bindBackoffBlock(clientEvents, parseBackoffLog(backoffDaemonLog(t, ctx, primary)), receipt.Target)
	if err != nil {
		t.Fatal(err)
	}
	if err := bindBackoffRelease(&chain, clientEvents, receipt.Target, receipt.Target.Primary, 0); err != nil {
		t.Fatal(err)
	}
	receipt.Chain = chain
	t.Logf("OSD_OBJECT_BACKOFF_RAW block: %s", chain.Block.Text)
	t.Logf("OSD_OBJECT_BACKOFF_RAW ack at %s: %s", receipt.Target.Primary, chain.AckReceived.Text)
	t.Logf("OSD_OBJECT_BACKOFF_RAW unblock: %s", chain.Unblock.Text)
	t.Logf("OSD_OBJECT_BACKOFF_RAW reply: %s", chain.Reply.Text)

	read, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", backoffVerifier, objectBackoffPool, objectBackoffObject}, Timeout: 2 * time.Minute,
		MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: "object backoff readback",
	})
	if err != nil || read.ExitCode != 0 || !read.Complete() {
		t.Fatalf("readback: exit %d: %v: %.2048s", read.ExitCode, err, read.Stderr)
	}
	if err := json.Unmarshal([]byte(harness.LastJSONLine(string(read.Stdout))), &receipt.Readback); err != nil || receipt.Readback.SHA256 != want || receipt.Readback.Size != len(payload) || receipt.Readback.Version <= receipt.DownVersion {
		t.Fatalf("readback %+v: %v, want %d bytes with SHA-256 %s after version %d", receipt.Readback, err, len(payload), want, receipt.DownVersion)
	}
	for flag, set := range flags {
		restore(string(flag), set.Restore)
	}
	after, epoch := waitBackoffPG(t, ctx, cluster, objectBackoffPool, "clean again on two OSDs", func(pg ceph.PGState) bool {
		return pg.State == "active+clean" && len(pg.Acting) == 2 && pg.Stats.ObjectsDegraded == 0
	})
	receipt.After = placementOf(after, epoch)
	data, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("OSD_OBJECT_BACKOFF_RECEIPT %s", data)
}

type degradedObject struct {
	cluster          *ceph.Container
	client           testcontainers.Container
	primary, replica *ceph.OSDContainer
	flags            map[ceph.OSDFlag]*override.OSDFlagHandle
	restore          func(string, func(context.Context) error)
	receipt          *osdObjectBackoffReceipt
}

func prepareDegradedObject(t *testing.T, ctx context.Context) degradedObject {
	t.Helper()
	cluster, client := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)))
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: objectBackoffPool, PGNum: 1, Replicas: 2, MinSize: 1, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	receipt := osdObjectBackoffReceipt{Platform: runtime.GOOS + "/" + runtime.GOARCH}
	if run := os.Getenv("GITHUB_RUN_ID"); run != "" {
		receipt.Run = run + "/" + os.Getenv("GITHUB_RUN_ATTEMPT")
	}
	seed := func(generation int) uint64 {
		result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
			Argv: []string{"python3", "-c", backoffSeeder, objectBackoffPool, objectBackoffObject, strconv.Itoa(generation)}, Timeout: 2 * time.Minute,
			MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: fmt.Sprintf("object backoff generation %d", generation),
		})
		if err != nil || result.ExitCode != 0 || !result.Complete() {
			t.Fatalf("write generation %d: exit %d: %v: %.2048s", generation, result.ExitCode, err, result.Stderr)
		}
		var written struct {
			Version uint64 `json:"version"`
		}
		if err := json.Unmarshal([]byte(harness.LastJSONLine(string(result.Stdout))), &written); err != nil || written.Version == 0 {
			t.Fatalf("write generation %d output: %v: %.512s", generation, err, result.Stdout)
		}
		return written.Version
	}
	seed(0)
	clean, epoch := waitBackoffPG(t, ctx, cluster, objectBackoffPool, "clean on two OSDs", func(pg ceph.PGState) bool {
		return pg.State == "active+clean" && len(pg.Acting) == 2 && slices.Equal(pg.Up, pg.Acting)
	})
	receipt.Clean = placementOf(clean, epoch)
	var primary, replica *ceph.OSDContainer
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		switch {
		case osd.ID == clean.ActingPrimary:
			primary = osd
		case slices.Contains(clean.Acting, osd.ID):
			replica = osd
		}
	}
	if primary == nil || replica == nil {
		t.Fatalf("no primary and replica OSD containers for %+v", clean)
	}
	receipt.Target = backoffTarget{Primary: fmt.Sprintf("osd.%d", primary.ID), PGID: clean.PGID.String(), Object: objectBackoffObject, Op: "writefull", Scope: "object"}
	receipt.Replica = fmt.Sprintf("osd.%d", replica.ID)
	receipt.Images.OSD, receipt.Images.Client = imageID(t, ctx, primary), imageID(t, ctx, client)
	receipt.Release = targetedJSON[map[string]string](t, ctx, cluster, "tell", receipt.Target.Primary, "version")["version"]

	restore := func(what string, fn func(context.Context) error) {
		restoreCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer stop()
		outcome := "restored"
		if err := fn(restoreCtx); err != nil {
			outcome = err.Error()
			t.Errorf("restore %s: %v", what, err)
		}
		receipt.Cleanup = append(receipt.Cleanup, what+": "+outcome)
	}
	flags := map[ceph.OSDFlag]*override.OSDFlagHandle{}
	for _, flag := range []ceph.OSDFlag{ceph.OSDFlagNoOut, ceph.OSDFlagNoRecover, ceph.OSDFlagNoBackfill} {
		set, err := override.SetOSDFlag(ctx, cluster, flag, true)
		t.Cleanup(func() { restore(string(flag), set.Restore) })
		if err != nil {
			t.Fatal(err)
		}
		flags[flag] = set
	}
	stopTimeout := 10 * time.Second
	if err := replica.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	stopped := true
	t.Cleanup(func() {
		if stopped {
			restore(receipt.Replica+" start", replica.Start)
		}
	})
	down, epoch := waitBackoffPG(t, ctx, cluster, objectBackoffPool, "active without "+receipt.Replica, func(pg ceph.PGState) bool {
		return strings.HasPrefix(pg.State, "active") && slices.Equal(pg.Acting, []int{primary.ID})
	})
	receipt.Down = placementOf(down, epoch)
	receipt.DownVersion = seed(1)
	if err := replica.Start(ctx); err != nil {
		t.Fatal(err)
	}
	stopped = false
	degraded, epoch := waitBackoffPG(t, ctx, cluster, objectBackoffPool, "active and degraded on two OSDs", func(pg ceph.PGState) bool {
		return strings.HasPrefix(pg.State, "active") && strings.Contains(pg.State, "degraded") && len(pg.Acting) == 2 &&
			pg.ActingPrimary == primary.ID && pg.Stats.ObjectsDegraded > 0
	})
	receipt.Degraded = placementOf(degraded, epoch)

	return degradedObject{cluster, client, primary, replica, flags, restore, &receipt}
}

func startBackoffReader(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, pool, object string, restore func(string, func(context.Context) error)) *backoffRead {
	t.Helper()
	reader := &backoffRead{input: ceph.NewNativeInput(), done: make(chan struct{})}
	readCtx, stopReader := context.WithCancel(ctx)
	go func() {
		defer close(reader.done)
		reader.result, reader.err = cluster.RunNativeCommand(readCtx, client, ceph.NativeCommand{
			Argv: []string{"python3", "-c", backoffReader, pool, object, backoffWorkdir, "read"}, Timeout: 12 * time.Minute,
			MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: "retained backoff reader", Input: reader.input, MaxInput: 64,
		})
	}()
	t.Cleanup(func() {
		stopReader()
		<-reader.done
		var unstopped *ceph.NativeCommandUnstoppedError
		if errors.As(reader.err, &unstopped) {
			restore("retained reader", unstopped.Stop)
		}
	})

	return reader
}

// testOSDUnfoundObject owns both stores. A misses the rewrite, then peers
// before B stops so A knows which version is missing.
func testOSDUnfoundObject(t *testing.T, outcome string) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	d := prepareDegradedObject(t, ctx)
	cluster, client := d.cluster, d.client
	a, b := d.replica, d.primary
	target := backoffTarget{Primary: d.receipt.Replica, PGID: d.receipt.Target.PGID, Object: objectBackoffObject, Op: "read", Scope: "object"}
	debug, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: target.Primary, Name: "debug_ms", Value: "1"})
	t.Cleanup(func() { d.restore("debug_ms", debug.Restore) })
	if err != nil {
		t.Fatal(err)
	}
	waitDaemonConfig(t, ctx, cluster, target.Primary, "debug_ms", "1")
	const option = "osd_backoff_on_unfound"
	setting := targetedJSON[map[string]string](t, ctx, cluster, "tell", target.Primary, "config", "get", option)[option]
	if setting == "" {
		t.Fatal("missing " + option)
	}
	restart := false
	t.Cleanup(func() {
		if restart {
			d.restore("original primary", b.Start)
		}
	})
	// The retained session must finish stat before B becomes unavailable.
	reader := startBackoffReader(t, ctx, cluster, client, objectBackoffPool, target.Object, d.restore)
	ready := backoffMark(t, ctx, client, "ready", reader)
	target.Client, _ = ready["client"].(string)
	if target.Client == "" {
		t.Fatalf("reader ready: %v", ready)
	}
	stop := 10 * time.Second
	if err := b.Stop(ctx, &stop); err != nil {
		t.Fatal(err)
	}
	restart = true
	held, list := d.waitUnfound(t, ctx, target)
	if err := reader.input.Write(ctx, []byte("read\n")); err != nil {
		t.Fatal(err)
	}
	backoffMark(t, ctx, client, "submitted", reader)
	var chain backoffChain
	for deadline := time.Now().Add(time.Minute); ; {
		events := parseBackoffLog(backoffClientLog(t, ctx, client))
		chain, err = bindBackoffBlock(events, parseBackoffLog(backoffDaemonLog(t, ctx, a)), target)
		if reader.finished() || chain.released(events) {
			t.Fatalf("read released while unfound: %+v", chain)
		}
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s=%s, object BLOCK=%t: %v", option, setting, chain.Block.Kind != "", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Logf("unfound %s=%s: %s, %s", option, setting, chain.Block.Text, chain.AckReceived.Text)
	peer, rc, generation := target.Primary, 0, 0
	if outcome == "osd-returns" {
		if err := b.Start(ctx); err != nil {
			t.Fatal(err)
		}
		restart = false
		peer, generation = d.receipt.Target.Primary, 1
		if err := d.flags[ceph.OSDFlagNoOut].Restore(ctx); err != nil {
			t.Fatal(err)
		}
		waitBackoffPG(t, ctx, cluster, objectBackoffPool, "clean after return", func(pg ceph.PGState) bool {
			return pg.State == "active+clean" && len(pg.Acting) == 2 && pg.Stats.ObjectsUnfound == 0 && pg.Stats.ObjectsDegraded == 0
		})
	} else {
		// Never restart B once the irreversible command may have reached the MON.
		restart = false
		harness.MustCeph(t, ctx, cluster, "osd", "lost", strconv.Itoa(b.ID), "--yes-i-really-mean-it")
		for deadline := time.Now().Add(time.Minute); ; {
			_, err := cluster.Ceph(ctx, "pg", target.PGID, "mark_unfound_lost", outcome)
			if err == nil {
				break
			}
			if !strings.Contains(err.Error(), "haven't probed all sources") || time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(500 * time.Millisecond)
		}
		waitBackoffPG(t, ctx, cluster, objectBackoffPool, "resolved on "+target.Primary, func(pg ceph.PGState) bool {
			return strings.HasPrefix(pg.State, "active") && pg.ActingPrimary == a.ID && pg.Stats.ObjectsUnfound == 0
		})
		if outcome == "delete" {
			rc = -2
		}
	}
	payload := backoffPayload(generation)
	want := fmt.Sprintf("%x", sha256.Sum256(payload))
	fresh, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv:    []string{"python3", "-c", backoffVerifier, objectBackoffPool, target.Object},
		Timeout: time.Minute, MaxStdout: 64 << 10, MaxStderr: 64 << 10,
	})
	var got struct {
		Missing bool
		SHA256  string
		Size    int
	}
	if err != nil || !fresh.Complete() || fresh.ExitCode != 0 ||
		json.Unmarshal([]byte(harness.LastJSONLine(string(fresh.Stdout))), &got) != nil ||
		got.Missing != (rc == -2) || (!got.Missing && (got.SHA256 != want || got.Size != len(payload))) {
		t.Fatalf("fresh read after %s: %v %s %s", outcome, err, fresh.Stdout, fresh.Stderr)
	}
	window := 2 * time.Minute
	if outcome == "revert" {
		window = 30 * time.Second
	}
	var result struct {
		RC     *int
		Size   int
		SHA256 string
	}
	pending := 0
	select {
	case <-reader.done:
		if outcome == "revert" {
			t.Fatalf("retained read completed after revert, want pending for %s: %v %s %s", window, reader.err, reader.result.Stdout, reader.result.Stderr)
		}
		if reader.err != nil || !reader.result.Complete() || reader.result.ExitCode != 0 ||
			json.Unmarshal([]byte(harness.LastJSONLine(string(reader.result.Stdout))), &result) != nil || result.RC == nil {
			t.Fatalf("retained read: %v %s %s", reader.err, reader.result.Stdout, reader.result.Stderr)
		}
		if rc == -2 && *result.RC != -2 || rc == 0 && (*result.RC != len(payload) || result.Size != len(payload) || result.SHA256 != want) {
			t.Fatalf("retained read after %s: %s", outcome, reader.result.Stdout)
		}
		events := parseBackoffLog(backoffClientLog(t, ctx, client))
		if err := bindBackoffRelease(&chain, events, target, peer, rc); err != nil {
			t.Fatalf("%v: %+v", err, events)
		}
	case <-time.After(window):
		if outcome != "revert" || chain.released(parseBackoffLog(backoffClientLog(t, ctx, client))) || reader.finished() {
			t.Fatalf("no stable pending read after %s", outcome)
		}
		pending = int(window.Seconds())
	}
	data, err := json.Marshal(map[string]any{
		"outcome": outcome, "release": d.receipt.Release, "target": target,
		"clean": d.receipt.Clean, "degraded": d.receipt.Degraded, "held": held,
		"list_unfound": list, option: setting, "chain": chain,
		"fresh": got, "retained": result, "pending_after_seconds": pending,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("OSD_UNFOUND_OBJECT_RECEIPT %s", data)
}

func (d degradedObject) waitUnfound(t *testing.T, ctx context.Context, target backoffTarget) (backoffPlacement, ecUnfoundReport) {
	t.Helper()
	cluster, replica := d.cluster, d.replica.ID
	unfound := func(pg ceph.PGState) bool {
		return strings.HasPrefix(pg.State, "active") && pg.ActingPrimary == replica && slices.Equal(pg.Acting, []int{replica}) && pg.Stats.ObjectsUnfound == 1
	}
	defer func() {
		if t.Failed() {
			diagnostic, stop := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer stop()
			query, err := cluster.Ceph(diagnostic, "pg", target.PGID, "query", "--format", "json")
			t.Logf("unfound setup pg query: %.8192s %v", query, err)
		}
	}()
	waitBackoffPG(t, ctx, cluster, objectBackoffPool, "active with one unfound object on "+target.Primary, unfound)
	list, err := parseECUnfound(ecPGCommand(t, ctx, cluster, target.PGID, "list_unfound"))
	if err != nil || list.NumUnfound != 1 || len(list.Objects) != 1 || list.More || list.Objects[0].Oid.Oid != target.Object {
		t.Fatalf("unfound setup: %+v: %v", list, err)
	}
	for _, flag := range []ceph.OSDFlag{ceph.OSDFlagNoRecover, ceph.OSDFlagNoBackfill} {
		if err := d.flags[flag].Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	held, epoch := waitBackoffPG(t, ctx, cluster, objectBackoffPool, "recovery_unfound", func(pg ceph.PGState) bool { return unfound(pg) && strings.Contains(pg.State, "recovery_unfound") })

	return placementOf(held, epoch), list
}
