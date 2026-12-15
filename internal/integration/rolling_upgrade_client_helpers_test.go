//go:build integration && ci_optional && ci_batch_rolling_upgrade

package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// Only the control messages use a new connection. The worker opens librados
// and its pool once, and exits on any I/O error or unexpected request.
const upgradeClientWorker = `import hashlib, json, os, rados, socket, sys, uuid
pool = sys.argv[1]
with socket.socket(socket.AF_UNIX) as server:
    os.umask(0o077)
    server.bind("/tmp/ctg-upgrade.sock")
    server.listen(1)
    server.settimeout(900)
    with rados.Rados(conffile="/etc/ceph/ceph.conf", conf={
            "client_mount_timeout":"30", "rados_mon_op_timeout":"30",
            "rados_osd_op_timeout":"45"}) as client, client.open_ioctx(pool) as io:
        nonce = uuid.uuid4().hex
        previous = {}
        seq = 0
        while True:
            conn, _ = server.accept()
            with conn:
                conn.settimeout(10)
                req = json.load(conn.makefile("rb"))
                if req == "stop":
                    break
                seq += 1
                if req["seq"] != seq:
                    raise ValueError("checkpoint out of order")
                key = req["key"]
                previous[req["fresh"]] = req["digest"]
                data = (nonce + "/" + key).encode()
                io.write_full(key, data)
                previous[key] = hashlib.sha256(data).hexdigest()
                for oid, digest in previous.items():
                    if hashlib.sha256(io.read(oid, 1 << 20)).hexdigest() != digest:
                        raise ValueError("readback mismatch: " + oid)
                conn.sendall(json.dumps(dict(seq=seq, key=key, nonce=nonce, pid=os.getpid(),
                    client=id(client), io=id(io), digest=previous[key])).encode())
print("closed")`

const upgradeClientRequest = `import socket, sys, time
with socket.socket(socket.AF_UNIX) as s:
    s.settimeout(70)
    for attempt in range(301):
        try:
            s.connect("/tmp/ctg-upgrade.sock")
            break
        except (FileNotFoundError, ConnectionRefusedError):
            if attempt == 300:
                raise
            time.sleep(.1)
    s.sendall(sys.argv[1].encode())
    s.shutdown(socket.SHUT_WR)
    print(s.makefile("rb").read().decode())`

type upgradeClientIdentity struct {
	Nonce           string
	PID, Client, IO uint64
}

type upgradeClient struct {
	ctr      testcontainers.Container
	identity upgradeClientIdentity
	seq      int
}

func (c *upgradeClient) start(t *testing.T, ctx context.Context, ctr testcontainers.Container) {
	t.Helper()
	run, cancel := context.WithTimeout(context.WithoutCancel(ctx), 16*time.Minute)
	done := make(chan error, 1)
	go func() {
		r, err := supervised.Run(run, ctr, "retained upgrade client", 15*time.Minute, 1024, 2048, "python3", "-c", upgradeClientWorker, upgradePool)
		if err != nil || r.ExitCode != 0 || r.TimedOut || string(r.Stdout) != "closed\n" {
			done <- fmt.Errorf("retained worker exit %d: %v %s", r.ExitCode, err, r.Stderr)
			return
		}
		done <- nil
	}()
	t.Cleanup(func() {
		defer cancel()
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		select {
		case err := <-done:
			t.Errorf("retained worker exited before shutdown: %v", err)
			return
		default:
		}
		if code, _, err := harness.SessionExec(cleanup, ctr, "python3", "-c", upgradeClientRequest, `"stop"`); err != nil || code != 0 {
			t.Errorf("stop retained worker: exit %d: %v", code, err)
			cancel()
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			} else {
				t.Log("retained client and ioctx closed")
			}
		case <-cleanup.Done():
			t.Error("retained client shutdown timed out")
		}
	})
	c.ctr = ctr
}

func (c *upgradeClient) checkpoint(t *testing.T, ctx context.Context, name string, fresh attachMutation) attachMutation {
	t.Helper()
	key := fmt.Sprintf("retained-%d-%s", c.seq+1, name)
	req := mustMarshal(map[string]any{"seq": c.seq + 1, "key": key, "fresh": fresh.Key, "digest": fresh.SHA256})
	raw := harness.ExecOutput(t, ctx, c.ctr, "python3", "-c", upgradeClientRequest, req)
	var ack struct {
		upgradeClientIdentity
		Seq         int
		Key, Digest string
	}
	if err := json.Unmarshal([]byte(raw), &ack); err != nil {
		t.Fatalf("%s retained reply: %v", name, err)
	}
	if c.seq == 0 {
		if ack.Nonce == "" || ack.PID == 0 || ack.Client == 0 || ack.IO == 0 {
			t.Fatal("missing retained client identity")
		}
		c.identity = ack.upgradeClientIdentity
		t.Logf("retained worker PID %d client %d ioctx %d nonce %s", ack.PID, ack.Client, ack.IO, ack.Nonce)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(c.identity.Nonce+"/"+key)))
	if ack.upgradeClientIdentity != c.identity || ack.Seq != c.seq+1 || ack.Key != key || ack.Digest != digest {
		t.Fatalf("%s: stale or mismatched retained client acknowledgement", name)
	}
	c.seq++
	return attachMutation{Key: key, SHA256: digest, Outcome: mutAcked}
}
