package ceph

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const stretchCreate = "osd pool create data 8 8 replicated tc-stretch --autoscale-mode=off"
const stretchDelete = "osd pool rm data data --yes-i-really-really-mean-it"

// Drop one reply after the fake has applied the command.
type stretchPoolCLI struct {
	*poolPermissionRestoreFailure
	lose string
}

func (f *stretchPoolCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	command := strings.Join(clustertest.ModuleArgs(args), " ")
	code, out, err := f.poolPermissionRestoreFailure.Exec(ctx, args, opts...)
	if code == 0 && err == nil {
		if command == stretchCreate {
			f.Pools = append(f.Pools, clustertest.FakePool{ID: 7, Name: "data", Rule: 0})
		}
		if command == f.lose {
			f.lose = ""
			return 0, nil, io.ErrUnexpectedEOF
		}
	}
	return code, out, err
}

func stretchPoolFixture(t *testing.T) (*Container, *stretchPoolCLI) {
	t.Helper()
	f := &stretchPoolCLI{poolPermissionRestoreFailure: &poolPermissionRestoreFailure{cephStateFake: newCephStateFake()}}
	f.Rules[0] = stretchRuleName
	f.Output["mon dump --format json"] = stretchMonReply
	f.Output["osd dump --format json"] = stretchOSDReply
	c := poolFixtureCluster(f, 4)
	c.settings = stretchChangeOptions(t)
	for id := range 4 {
		c.fleet.osdHandles.get(id).placement.Host = daemonName(id)
	}
	return c, f
}

func TestStretchPartialCreationCleanup(t *testing.T) {
	for _, failure := range []string{"ID read", "lost create reply", "lost reply and failed read", "bind through status"} {
		t.Run(failure, func(t *testing.T) {
			c, f := stretchPoolFixture(t)
			if strings.HasPrefix(failure, "lost") {
				f.lose = stretchCreate
			}
			if failure != "lost create reply" {
				f.FailNext("osd pool ls detail --format json", 1)
			}
			p, err := c.CreatePool(t.Context(), PoolConfig{Name: "data"})
			if err == nil || p == nil || !f.HasPool("data") {
				t.Fatalf("partial creation: %v %v", p, err)
			}
			if p.ident.bound != (failure == "lost create reply") {
				t.Fatalf("unexpected identity: %+v", p.ident)
			}
			if !p.ident.bound {
				other, err := c.Pool(t.Context(), "data")
				if err != nil {
					t.Fatal(err)
				}
				expectStretchRefusal(t, other.Remove(t.Context()))
				if !f.HasPool("data") {
					t.Fatal("lookup claimed pending creation")
				}
			}
			copyOfPool := *p
			if failure == "bind through status" {
				if _, err := p.Status(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if err := copyOfPool.Remove(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !p.ident.removed || f.HasPool("data") || !f.HasPool(".mgr") || !f.HasRule(stretchRuleName) || len(c.stretchPools) != 0 {
				t.Fatalf("incomplete cleanup: %s", f)
			}
		})
	}
}

func TestStretchRemovalRetry(t *testing.T) {
	for _, failure := range []string{"permission restoration", "lost removal reply", "still present", "replaced"} {
		t.Run(failure, func(t *testing.T) {
			c, f := stretchPoolFixture(t)
			p, err := c.CreatePool(t.Context(), PoolConfig{Name: "data"})
			if err != nil {
				t.Fatal(err)
			}
			if failure == "lost removal reply" {
				f.lose = stretchDelete
			} else {
				f.restoreCommand = "config rm mon mon_allow_pool_delete"
			}
			if failure == "still present" {
				f.FailNext(stretchDelete, 1)
			}
			if err := p.Remove(t.Context()); err == nil || f.HasPool("data") != (failure == "still present") {
				t.Fatalf("first removal: %v %s", err, f)
			}
			if failure == "replaced" {
				f.Pools = append(f.Pools, clustertest.FakePool{ID: 8, Name: "data", Rule: 0})
				if err := p.Remove(t.Context()); !errors.Is(err, errStalePool) {
					t.Fatalf("replacement: %v", err)
				}
				other, err := c.Pool(t.Context(), "data")
				if err != nil {
					t.Fatal(err)
				}
				expectStretchRefusal(t, other.Remove(t.Context()))
				if !f.HasPool("data") || f.AllowDelete != nil {
					t.Fatalf("replacement changed: %s", f)
				}
				return
			}
			if err := p.Remove(t.Context()); err != nil {
				t.Fatal("retry:", err)
			}
			if !p.ident.removed || f.AllowDelete != nil || f.HasPool("data") || !f.HasRule(stretchRuleName) || len(c.stretchPools) != 0 {
				t.Fatalf("incomplete retry: %s", f)
			}
			if err := p.Remove(t.Context()); !errors.Is(err, errStalePool) {
				t.Fatal("removed handle reused:", err)
			}
		})
	}
}

func TestStretchFailedAttemptCannotRemoveLaterPool(t *testing.T) {
	for _, failure := range []string{"refused", "absent", "superseded"} {
		t.Run(failure, func(t *testing.T) {
			c, f := stretchPoolFixture(t)
			if failure == "refused" {
				f.FailNext(stretchCreate, 1)
			} else {
				f.FailNext("osd pool ls detail --format json", 1)
			}
			p, err := c.CreatePool(t.Context(), PoolConfig{Name: "data"})
			if err == nil || p == nil || p.ident.bound {
				t.Fatalf("expected an unbound result: %v %v", p, err)
			}
			f.Pools = f.Pools[:1]
			if failure == "absent" {
				if err := p.Remove(t.Context()); !errors.Is(err, errPoolMissing) {
					t.Fatal("unconfirmed creation reported removed:", err)
				}
			}
			if failure == "superseded" {
				if _, err := c.CreatePool(t.Context(), PoolConfig{Name: "data"}); err != nil {
					t.Fatal(err)
				}
			} else {
				f.Pools = append(f.Pools, clustertest.FakePool{ID: 8, Name: "data", Rule: 0})
			}
			before := f.Snapshot()
			if err := p.Remove(t.Context()); !errors.Is(err, errStalePool) || before != f.Snapshot() {
				t.Fatalf("stale attempt reached later pool: %v %s", err, f)
			}
		})
	}
}
