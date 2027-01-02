package ceph

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// TestCreatePoolCommands pins every command of a pool creation, in order.
func TestCreatePoolCommands(t *testing.T) {
	const (
		pools    = "osd pool ls --format json"
		rules    = "osd crush rule ls --format json"
		profiles = "osd erasure-code-profile ls --format json"
		readID   = "osd pool ls detail --format json"
	)
	for name, test := range map[string]struct {
		config PoolConfig
		want   []string
	}{
		"replicated": {PoolConfig{Name: "data", Replicas: 3, MinSize: 2, DeviceClass: "ssd", NoHashPSPool: true, Application: "rados"}, []string{
			pools, rules,
			"osd crush rule create-replicated tc-data-replicated default osd ssd",
			"osd pool create data 8 8 replicated tc-data-replicated --autoscale-mode=off",
			"osd pool set data size 3",
			"osd pool set data min_size 2",
			"osd pool set data hashpspool false --yes-i-really-mean-it",
			"osd pool application enable data rados",
			readID,
		}},
		"single replica": {PoolConfig{Name: "data", Replicas: 1}, []string{
			pools, rules,
			"osd crush rule create-replicated tc-data-replicated default osd",
			"osd pool create data 8 8 replicated tc-data-replicated --autoscale-mode=off",
			"osd pool set data size 1 --yes-i-really-mean-it",
			"osd pool set data min_size 1",
			readID,
		}},
		"erasure coded": {PoolConfig{Name: "data", PGNum: 16, DeviceClass: "ssd", ErasureCode: &ErasureCodeConfig{K: 2, M: 1}}, []string{
			pools, rules, profiles,
			"osd erasure-code-profile set tc-data-ec plugin=jerasure technique=reed_sol_van k=2 m=1 crush-root=default crush-failure-domain=osd crush-device-class=ssd",
			"osd crush rule create-erasure tc-data-ec tc-data-ec",
			"osd pool create data 16 16 erasure tc-data-ec tc-data-ec --autoscale-mode=off",
			"osd pool set data min_size 3",
			readID,
		}},
		"erasure coded with overwrites": {PoolConfig{Name: "data", NoHashPSPool: true, Application: "rbd", ErasureCode: &ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true}}, []string{
			pools, rules, profiles,
			"osd erasure-code-profile set tc-data-ec plugin=jerasure technique=reed_sol_van k=2 m=1 crush-root=default crush-failure-domain=osd",
			"osd crush rule create-erasure tc-data-ec tc-data-ec",
			"osd pool create data 8 8 erasure tc-data-ec tc-data-ec --autoscale-mode=off",
			"osd pool set data allow_ec_overwrites true",
			"osd pool set data min_size 3",
			"osd pool set data hashpspool false --yes-i-really-mean-it",
			"osd pool application enable data rbd",
			readID,
		}},
		"stretch": {PoolConfig{Name: "data", NoHashPSPool: true, Application: "rados"}, []string{
			"mon dump --format json", "osd dump --format json",
			pools,
			stretchCreate,
			readID,
			"osd pool set data hashpspool false --yes-i-really-mean-it",
			"osd pool application enable data rados",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			ctr := &poolFixtureContainer{Output: map[string]string{
				readID:                   strings.Replace(createdPoolOutput()[readID], "fixture", "data", 1),
				"mon dump --format json": stretchMonReply,
				"osd dump --format json": stretchOSDReply,
			}}
			cluster := poolFixtureCluster(ctr, 4)
			if name == "stretch" {
				cluster.settings = stretchChangeOptions(t)
			}
			for id := range 4 {
				cluster.fleet.osdHandles.get(id).placement = OSDConfig{Host: daemonName(id), DeviceClass: test.config.DeviceClass}
			}
			if _, err := cluster.CreatePool(t.Context(), test.config); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, call := range ctr.Calls {
				got = append(got, strings.Join(call, " "))
			}
			if !slices.Equal(got, test.want) {
				t.Fatalf("commands:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(test.want, "\n"))
			}
		})
	}
}

// permissionLagCLI refuses each pool deletion as a monitor does that has not
// applied mon_allow_pool_delete yet, and ends the caller's context.
type permissionLagCLI struct {
	*cephStateFake
	cancel context.CancelFunc
}

func (f *permissionLagCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if strings.Join(clustertest.ModuleArgs(args), " ") == stretchDelete {
		f.cancel()
		return clustertest.Reply(args, 1, []byte("Error EPERM: pool deletion is disabled; you must first set the mon_allow_pool_delete config option to true\n"))
	}
	return f.cephStateFake.Exec(ctx, args, opts...)
}

func TestRemovePoolCanceledBetweenRetriesReportsTheRefusal(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := &permissionLagCLI{newCephStateFake(), cancel}
	f.AddFixturePool("data", false)
	err := poolHandle(t, t.Context(), poolFixtureCluster(f, 3), "data").Remove(ctx)
	var refusal *NativeFailure
	if !errors.Is(err, context.Canceled) || !errors.As(err, &refusal) || refusal.Errno != "EPERM" || !strings.Contains(err.Error(), `remove pool "data"`) {
		t.Fatalf("canceled removal = %v, want the pool name, the EPERM refusal and the cancellation", err)
	}
}
