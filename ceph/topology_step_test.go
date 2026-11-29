package ceph

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Every topology step checks its context before it waits for the topology
// lock: with the lock held elsewhere, a canceled step returns at once.
func TestTopologyStepsRefuseACanceledContextBeforeTheLock(t *testing.T) {
	steps := map[string]func(context.Context, *Container) error{
		"startInitialOSDs":      func(ctx context.Context, c *Container) error { return c.startInitialOSDs(ctx) },
		"startInitialManagers":  func(ctx context.Context, c *Container) error { return c.startInitialManagers(ctx) },
		"finishInitialManagers": func(ctx context.Context, c *Container) error { return c.finishInitialManagers(ctx) },
		"addBlockDeviceOSD": func(ctx context.Context, c *Container) error {
			_, err := c.addBlockDeviceOSD(ctx, osdBlockDevice{}, "")
			return err
		},
		"detachOSD": func(ctx context.Context, c *Container) error {
			_, err := c.detachOSD(ctx, &OSDContainer{})
			return err
		},
		"reopenOSD": func(ctx context.Context, c *Container) error {
			_, err := c.reopenOSD(ctx, &DetachedOSD{}, osdPlan{})
			return err
		},
		"replaceMonitor": func(ctx context.Context, c *Container) error {
			_, err := c.replaceMonitor(ctx, &MonitorContainer{}, nil)
			return err
		},
	}
	for name, step := range steps {
		t.Run(name, func(t *testing.T) {
			c := &Container{settings: options{osds: 1, managers: 1, monitorVolume: true, startupTimeout: time.Minute}}
			c.mu.Lock()
			defer c.mu.Unlock()
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			done := make(chan error, 1)
			go func() { done <- step(ctx, c) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("%s with a canceled context = %v", name, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s waited for the topology lock with a canceled context", name)
			}
		})
	}
}

func TestLockTopologyStepRefusesATerminatedClusterAndReleasesTheLock(t *testing.T) {
	c := &Container{closed: true}
	if err := c.lockTopologyStep(t.Context()); !errors.Is(err, errClusterTerminated) {
		t.Fatalf("terminated cluster = %v", err)
	}
	if !c.mu.TryLock() {
		t.Fatal("a refused step kept the topology lock")
	}
	c.mu.Unlock()
}
