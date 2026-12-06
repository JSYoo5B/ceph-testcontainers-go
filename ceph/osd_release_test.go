package ceph

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestOSDReleaseRequiresExternalPurge(t *testing.T) {
	for _, scenario := range []string{"up", "down/out", "replacement", "invalid dump", "read failure", "missing UUID", "stale", "detaching", "removing", "device", "canceled", "unconfirmed creation"} {
		t.Run(scenario, func(t *testing.T) {
			c, control, daemon := newOSDLifecycleFixture()
			o := osdHandle(t, t.Context(), c, 3)
			ctx := t.Context()
			switch scenario {
			case "down/out":
				control.native[3] = OSDState{ID: 3, UUID: osdLifecycleUUID}
			case "replacement":
				control.native[3] = OSDState{ID: 3, UUID: osdLifecycleForeignUUID}
			case "invalid dump":
				control.raw = `{}`
			case "read failure":
				control.dumpErr = errors.New("lost native read")
			case "missing UUID":
				delete(control.native, 3)
				o.nativeUUID = ""
			case "stale":
				c.fleet.osdHandles.register(3, &OSDContainer{ID: 3})
			case "detaching":
				delete(control.native, 3)
				o.detaching = true
			case "removing":
				delete(control.native, 3)
				o.removing = true
			case "device":
				delete(control.native, 3)
				c.fleet.deviceClaims.records = map[int]*osdDeviceClaim{3: {osd: 3}}
			case "unconfirmed creation":
				delete(control.native, 3)
				o.Container = nil
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if err := o.Release(ctx); err == nil {
				t.Fatal("unsafe release admitted")
			}
			if daemon.terminations != 0 || len(control.actions) != 0 || o.releasing || o.released {
				t.Fatal("refusal changed state")
			}
		})
	}
}

func TestOSDReleaseRetryRechecksAbsence(t *testing.T) {
	c, control, daemon := newOSDLifecycleFixture()
	o := osdHandle(t, t.Context(), c, 3)
	delete(control.native, 3)
	daemon.terminateErr = errors.New("termination unconfirmed")
	if err := o.Release(t.Context()); err == nil || !o.releasing || c.fleet.osdHandles.get(3) != o {
		t.Fatal("lost cleanup ownership", err)
	}
	if err := o.Remove(t.Context()); err == nil {
		t.Fatal("Remove bypassed Release retry")
	}
	daemon.terminateErr = nil
	control.native[3] = OSDState{ID: 3, UUID: osdLifecycleForeignUUID}
	if err := o.Release(t.Context()); err == nil || daemon.terminations != 1 {
		t.Fatal("retry touched replacement", err)
	}
	delete(control.native, 3)
	if err := o.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !o.released || c.fleet.osdHandles.get(3) != nil || len(control.actions) != 0 {
		t.Fatal("release did not finish without native mutation")
	}
	successor := &OSDContainer{ID: 3}
	c.fleet.osdHandles.register(3, successor)
	before := control.dumps
	if err := o.Release(t.Context()); err != nil || c.fleet.osdHandles.get(3) != successor || before != control.dumps {
		t.Fatal("completed release touched successor", err)
	}
}

func TestOSDReleaseRetainsUncertainStoreDeletion(t *testing.T) {
	for _, backing := range []string{"volume", "memory"} {
		t.Run(backing, func(t *testing.T) {
			c, control, _ := newOSDLifecycleFixture()
			o := osdHandle(t, t.Context(), c, 3)
			delete(control.native, 3)
			volume, _, base := osdVolumeFixture()
			helper := &pendingDiscardHelper{osdVolumeHelperFake: base, pending: map[string]string{}, failCancel: 2, loseReply: true}
			volume.helper = helper
			c.fleet.stores.volume = volume
			prefix := osdVolumeHelperPath
			if backing == "memory" {
				memory, _, _ := newOSDMemoryUnitFixture()
				memory.keeper, memory.keeperStarted = helper, helper.startedAt
				c.fleet.stores.memory, c.fleet.stores.volume = memory, nil
				prefix = osdMemoryKeeperPath
			}
			path, sibling := prefix+"/ceph-3", prefix+"/ceph-4"
			helper.directories[path], helper.directories[sibling] = true, true
			if err := o.Release(t.Context()); err == nil || c.fleet.osdHandles.get(3) != o {
				t.Fatal("uncertain deletion lost ownership", err)
			}
			if _, err := c.AddOSD(t.Context()); err == nil {
				t.Fatal("pending deletion allowed ID reuse")
			}
			if err := o.Release(t.Context()); err == nil || helper.discards != 1 {
				t.Fatal("unsettled deletion was replayed", err)
			}
			helper.loseReply = false
			if err := o.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			helper.directories[path] = true
			helper.release()
			if !helper.directories[path] || !helper.directories[sibling] || len(control.actions) != 0 {
				t.Fatal("cleanup damaged successor or sibling, or mutated native state")
			}
		})
	}
}

func TestOSDReleaseTopologyWaitHonorsCancellation(t *testing.T) {
	c, _, _ := newOSDLifecycleFixture()
	o := osdHandle(t, t.Context(), c, 3)
	c.mu.Lock()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := o.Release(ctx)
	c.mu.Unlock()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
