package cephfs_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

type cloneDelay struct {
	handles []*override.ConfigHandle
	detail  string
}

func cloneDelaySettings(seconds int, hasNoWait bool) []ceph.ConfigSetting {
	var settings []ceph.ConfigSetting
	if hasNoWait {
		settings = append(settings, ceph.ConfigSetting{Section: "mgr", Name: "mgr/volumes/snapshot_clone_no_wait", Value: "false"})
	}
	return append(settings, ceph.ConfigSetting{Section: "mgr", Name: "mgr/volumes/snapshot_clone_delay", Value: strconv.Itoa(seconds)})
}

func setCloneDelay(t *testing.T, ctx context.Context, cluster *ceph.Container, seconds int) *cloneDelay {
	t.Helper()
	delay := &cloneDelay{}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := delay.Restore(cleanup); err != nil {
			t.Errorf("restore clone settings: %v", err)
		}
	})
	var detail []string
	hasNoWait := harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityCephFSCloneNoWait)
	for _, setting := range cloneDelaySettings(seconds, hasNoWait) {
		handle, err := override.SetConfig(ctx, cluster, setting)
		if handle != nil {
			delay.handles = append(delay.handles, handle)
		}
		if err != nil {
			t.Fatalf("set %s: %v", setting.Name, err)
		}
		detail = append(detail, strings.TrimPrefix(setting.Name, "mgr/volumes/")+"="+setting.Value)
	}
	delay.detail = strings.Join(detail, " ")
	return delay
}

func (d *cloneDelay) Restore(ctx context.Context) error {
	var err error
	for i := len(d.handles) - 1; i >= 0; i-- {
		err = errors.Join(err, d.handles[i].Restore(ctx))
	}
	return err
}
