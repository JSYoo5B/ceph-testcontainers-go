package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// objectDomainProbe evaluates object mappings against the live hierarchy.
// hosts holds the host that osd find reports for each OSD, apart from it.
type objectDomainProbe struct {
	cluster *ceph.Container
	client  testcontainers.Container
	hosts   map[int]string
}

func (p objectDomainProbe) pool(t *testing.T, ctx context.Context, name string) ceph.PoolState {
	t.Helper()
	state, err := harness.PoolHandle(t, ctx, p.cluster, name).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// check evaluates the up and acting sets of one object at one OSDMap epoch
// and requires exactly the given reasons for both. It compares the mapping
// with osd map at the same epoch, and the verdict on shared hosts with osd
// find.
func (p objectDomainProbe) check(t *testing.T, ctx context.Context, phase string, want expect.ObjectDomains, reasons ...expect.ObjectDomainReason) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	pool := harness.PoolHandle(t, ctx, p.cluster, want.Pool.Name)
	observer := harness.ObserveCluster(p.cluster)
	for {
		object, err := pool.ObjectPlacement(ctx, "", want.Object)
		if err != nil {
			t.Fatal(phase, err)
		}
		hierarchy, err := observer.CRUSHHierarchy(ctx)
		if errors.Is(err, ceph.ErrSampleChanged) {
			continue
		}
		if err != nil {
			t.Fatal(phase, err)
		}
		data, err := p.cluster.Ceph(ctx, "osd", "map", want.Pool.Name, want.Object, "--format", "json")
		if err != nil {
			t.Fatal(phase, err)
		}
		var native struct {
			Epoch  uint32 `json:"epoch"`
			ID     int64  `json:"pool_id"`
			Up     []int  `json:"up"`
			Acting []int  `json:"acting"`
		}
		if err := json.Unmarshal(data, &native); err != nil {
			t.Fatal(phase, err)
		}
		var results []expect.ObjectDomainEvaluation
		for _, replicas := range []expect.ObjectReplicas{expect.ObjectReplicasUp, expect.ObjectReplicasActing} {
			want.Replicas = replicas
			result, err := want.Evaluate(object, hierarchy)
			if errors.Is(err, ceph.ErrSampleChanged) {
				break
			}
			if err != nil {
				t.Fatal(phase, err)
			}
			results = append(results, result)
		}
		if len(results) != 2 || native.Epoch != object.OSDMapEpoch {
			t.Logf("OBJECT_DOMAINS phase=%s the OSDMap moved between the reads; reading again", phase)
			continue
		}
		if native.ID != want.Pool.ID || !slices.Equal(native.Up, object.Up) || !slices.Equal(native.Acting, object.Acting) {
			t.Fatalf("%s: placement %+v, native %+v", phase, object, native)
		}
		for i, set := range [][]int{native.Up, native.Acting} {
			hosts := map[string]bool{}
			for _, osd := range set {
				hosts[p.hosts[osd]] = true
			}
			var got []expect.ObjectDomainReason
			for _, m := range results[i].Mismatches {
				got = append(got, m.Reason)
			}
			t.Logf("OBJECT_DOMAINS phase=%s hosts=%d %s", phase, len(hosts), results[i])
			if !slices.Equal(got, reasons) {
				t.Fatalf("%s: reasons %v, want %v", phase, got, reasons)
			}
			if shared := slices.Contains(got, expect.ObjectDomainShared); shared != (len(hosts) < len(set)) {
				t.Fatalf("%s: shared host reported %t, but osd find puts %v on %d hosts", phase, shared, set, len(hosts))
			}
		}
		return
	}
}

// checkSharedHost maps one object to all four OSDs. They are distinct, but
// host-a holds two of them. Moving the pool to the wanted rule separates the
// replicas, and restoring its policy brings the shared host back.
func (p objectDomainProbe) checkSharedHost(t *testing.T, ctx context.Context, hosts ceph.PoolPlacement) {
	t.Helper()
	const name, object = "tc-shared-host", "held"
	pool, err := p.cluster.CreatePool(ctx, ceph.PoolConfig{Name: name, PGNum: 1, Application: "rados", Replicas: 4, MinSize: 2, FailureDomain: "osd", CRUSHRoot: hosts.CRUSHRoot})
	if err != nil {
		t.Fatal(err)
	}
	clean := func() {
		t.Helper()
		if err := harness.ObserveCluster(p.cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	payload := func(phase string) {
		t.Helper()
		harness.ExecCommand(t, ctx, p.client, "timeout", "60", "python3", "-c", sharedHostClient, name, object, phase)
	}
	clean()
	payload("seed")
	separate := expect.ObjectDomains{Pool: p.pool(t, ctx, name), Object: object, Size: 3, Placement: hosts}
	shared := separate
	shared.Size, shared.Placement.DeviceClass = 4, ""
	p.check(t, ctx, "shared", shared, expect.ObjectDomainRule, expect.ObjectDomainShared)

	replication, err := pool.OverrideReplication(ctx, 3, 2)
	if replication != nil {
		t.Cleanup(func() { restorePoolPolicy(t, replication) })
	}
	if err != nil {
		t.Fatal(err)
	}
	placement, err := pool.OverridePlacement(ctx, hosts)
	if placement != nil {
		t.Cleanup(func() { restorePoolPolicy(t, placement) })
	}
	if err != nil {
		t.Fatal(err)
	}
	clean()
	p.check(t, ctx, "separated", separate)
	payload("verify")

	if err := placement.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := replication.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	clean()
	p.check(t, ctx, "restored", shared, expect.ObjectDomainRule, expect.ObjectDomainShared)
	payload("verify")
	if err := pool.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	clean()
}

func (p objectDomainProbe) requireAbsent(t *testing.T, ctx context.Context, pool, object string) {
	t.Helper()
	harness.ExecCommand(t, ctx, p.client, "timeout", "60", "python3", "-c", sharedHostClient, pool, object, "absent")
}

const sharedHostClient = `import rados, sys
pool, name, phase = sys.argv[1:]
payload = name.encode() * 4096
with rados.Rados(conffile="/etc/ceph/ceph.conf", conf={"rados_mon_op_timeout": "30", "rados_osd_op_timeout": "30"}) as cluster:
    with cluster.open_ioctx(pool) as ioctx:
        if phase == "absent":
            try:
                ioctx.stat(name)
            except rados.ObjectNotFound:
                sys.exit(0)
            raise RuntimeError("the unwritten object exists")
        if phase == "seed":
            ioctx.write_full(name, payload)
        if ioctx.read(name, len(payload) + 1) != payload:
            raise RuntimeError("object payload changed")`
