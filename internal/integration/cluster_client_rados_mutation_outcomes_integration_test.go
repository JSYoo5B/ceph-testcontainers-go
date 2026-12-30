package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// What a writer observes and what the OSD did can differ. The fixture supplies
// an owned pool on a file-backed BlueStore OSD, the OSD's own operation
// records and supervised native clients; an independent client decides every
// outcome by reading it back.
func TestRADOSMutationOutcomes(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, client := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	const pool, namespace = "tc-outcomes", "fixture"
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rados", PGNum: 1}); err != nil {
		t.Fatal(err)
	}
	poolState, err := harness.PoolHandle(t, ctx, cluster, pool).Status(ctx)
	if err != nil || poolState.ID <= 0 {
		t.Fatal("pool identity unavailable", err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	pg := fmt.Sprintf("%d.0", poolState.ID)
	osd := clusteraccess.OSDs(t, cluster)[0]
	osdName := fmt.Sprintf("osd.%d", osd.ID)
	phase := func(out any, name string, args ...string) []byte {
		t.Helper()
		return mutationOutcomePhase(t, ctx, cluster, client, out, append([]string{name, pool, namespace}, args...)...)
	}

	// A completion that returned 0 is the durable receipt: the writes survive
	// a SIGKILL of the OSD.
	var acked struct{}
	receipt := phase(&acked, "acked")
	booted := osdUpFrom(t, ctx, cluster, osd.ID)
	signalContainer(t, ctx, osd, "KILL")
	for deadline := time.Now().Add(30 * time.Second); ; {
		state, err := osd.State(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !state.Running {
			if state.ExitCode != 137 {
				t.Fatalf("%s exited %d after SIGKILL", osdName, state.ExitCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still runs after SIGKILL", osdName)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := osd.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// The MONs never saw the killed process go down, so the PG statistics stay
	// clean until the new process boots and peers.
	for deadline := time.Now().Add(2 * time.Minute); osdUpFrom(t, ctx, cluster, osd.ID) <= booted; {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not boot again", osdName)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	phase(&acked, "verify", string(receipt))

	// The OSD delays its operations, so the writer's own timeout ends the
	// call while the OSD still holds the write. The writer stays connected,
	// and the OSD applies the write after the writer gave up.
	var base, after mutationOutcomeObject
	phase(&base, "put", "late", "base;")
	restore := holdDispatchDelay(t, ctx, cluster, osdName, 2*time.Second)
	input := ceph.NewNativeInput()
	defer func() { _ = input.Close() }()
	writer, pending := startAppendWriter(t, ctx, cluster, client, pool, namespace, "late", osdName, pg, input)
	// The callback has run. Remove the delay now so queued work can drain,
	// but keep the writer connected until this request enters OSD history.
	restore()
	record := finishedClientWrite(t, ctx, cluster, osdName, pg, pending)
	release, cancelRelease := context.WithTimeout(ctx, 30*time.Second)
	defer cancelRelease()
	if err := input.Write(release, []byte(appendRelease)); err != nil {
		t.Fatalf("release late writer: %v", err)
	}
	_ = input.Close()
	out, err := writer.wait(release)
	if err != nil || out.err != nil {
		t.Fatalf("late writer: %v", errors.Join(err, out.err))
	}
	result := out.result
	var late lateAppendReceipt
	if !result.Complete() || result.ExitCode != 0 || result.InputDelivered != int64(len(appendRelease)) ||
		json.Unmarshal(result.Stdout, &late) != nil {
		t.Fatalf("invalid late writer result: %+v, stdout %s, stderr %s", result, result.Stdout, result.Stderr)
	}
	t.Logf("late receipt: %+v, historic write: %+v", late, record)
	if err := late.verify(record); err != nil {
		t.Fatalf("%s: %v: %+v, %+v", osdName, err, late, record)
	}
	phase(&after, "state", "late")
	if after.Data != base.Data+"late;" || after.Version <= base.Version {
		t.Fatalf("the late append was not applied exactly once: %+v, before %+v", after, base)
	}
	// Retrying the uncertain append unguarded appends twice. Guarded by the
	// version read before the first attempt, the retry is refused with ERANGE;
	// a version newer than the object's is refused with EOVERFLOW. Each
	// refused write still takes a version of the PG, because the PG log
	// records it for duplicate detection.
	var retry struct {
		FutureErrno  int                   `json:"future_errno"`
		GuardedErrno int                   `json:"guarded_errno"`
		AfterGuarded mutationOutcomeObject `json:"after_guarded"`
		Unguarded    mutationOutcomeObject `json:"after_unguarded"`
	}
	phase(&retry, "retry", "late", fmt.Sprint(base.Version))
	if retry.FutureErrno != 75 || retry.GuardedErrno != 34 || retry.AfterGuarded != after {
		t.Fatalf("the guarded retries were not refused with EOVERFLOW and ERANGE without a change: %+v", retry)
	}
	if retry.Unguarded.Data != after.Data+"late;" || retry.Unguarded.Version != after.Version+3 {
		t.Fatalf("the unguarded retry did not append again after the two refused versions: %+v", retry)
	}

	// A writer killed while the OSD holds its write leaves nothing behind:
	// the OSD discards an operation whose connection closed before the OSD
	// started it (osd_discard_disconnected_ops). The longer delay leaves the
	// OSD about 9 seconds between receiving the write and starting it.
	var killedBase, killed mutationOutcomeObject
	phase(&killedBase, "put", "killed", "base;")
	restore = holdDispatchDelay(t, ctx, cluster, osdName, 3*time.Second)
	actor, held := startAppendWriter(t, ctx, cluster, client, pool, namespace, "killed", osdName, pg, nil)
	if _, ok := held.event("reached_pg"); ok {
		t.Fatalf("%s already reached the PG with the writer's append when it was first seen: %+v", osdName, held)
	}
	actor.cancel()
	var unstopped *ceph.NativeCommandUnstoppedError
	joinCtx, cancelJoin := context.WithTimeout(ctx, 30*time.Second)
	defer cancelJoin()
	stopped, joinErr := actor.wait(joinCtx)
	if joinErr != nil {
		t.Fatal("writer join incomplete:", joinErr)
	}
	if err := stopped.err; !errors.Is(err, context.Canceled) || errors.As(err, &unstopped) {
		t.Fatalf("the writer was not confirmed stopped: %v", err)
	}
	killedWriter := trackedClient(held.Description)
	for deadline := time.Now().Add(time.Minute); ; {
		running := false
		for _, op := range osdClientWrites(t, ctx, cluster, osdName, "dump_ops_in_flight", pg) {
			running = running || trackedClient(op.Description) == killedWriter
		}
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still holds the killed writer's append", osdName)
		}
		time.Sleep(200 * time.Millisecond)
	}
	restore()
	discarded := finishedClientWrite(t, ctx, cluster, osdName, pg, held)
	if _, ran := discarded.event("started"); ran {
		t.Fatalf("%s started the killed writer's append: %+v", osdName, discarded)
	}
	phase(&killed, "state", "killed")
	if killed != killedBase {
		t.Fatalf("the killed writer's append changed the object: %+v, before %+v", killed, killedBase)
	}
	t.Logf("%s held %s and finished it without starting it: %+v", osdName, held.Description, discarded.TypeData.Events)

	if err := harness.PoolHandle(t, ctx, cluster, pool).Remove(ctx); err != nil {
		t.Fatal(err)
	}
}
