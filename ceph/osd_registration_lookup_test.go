package ceph

import (
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// lossyOSDMon is the initial-OSD MON fake that also models the removal of an
// OSD and lets a test decide what the caller sees of the next osd new.
type lossyOSDMon struct {
	*initialOSDMon
	// register replaces the next osd new. commit applies it to the OSDMap.
	register func(commit func()) (int, io.Reader, error)
	// beforeDump runs before each osd dump and fails it with its error.
	beforeDump func() error
	dumps      int
}

func (m *lossyOSDMon) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if args[0] == "rm" {
		return 0, noInitialOSDStream(""), nil
	}
	action := ""
	if len(args) > 3 {
		action = strings.Join(args[3:], " ")
	}
	switch {
	case strings.HasPrefix(action, "osd new ") && m.register != nil:
		register := m.register
		m.register = nil
		return register(func() { _, _, _ = m.initialOSDMon.Exec(context.WithoutCancel(ctx), args, opts...) })
	case action == "osd dump --format json":
		m.dumps++
		if m.beforeDump != nil {
			if err := m.beforeDump(); err != nil {
				return 0, nil, err
			}
		}
	case strings.HasPrefix(action, "osd crush reweight "), strings.HasPrefix(action, "osd out "), strings.HasPrefix(action, "osd safe-to-destroy "):
		return 0, noInitialOSDStream(""), nil
	case strings.HasPrefix(action, "osd purge "):
		id, err := strconv.Atoi(args[5])
		if err != nil {
			return 0, nil, err
		}
		m.mu.Lock()
		delete(m.native, id)
		m.mu.Unlock()
		return 0, noInitialOSDStream(""), nil
	}
	return m.initialOSDMon.Exec(ctx, args, opts...)
}

// newLossyOSDCluster returns a cluster that owns osd.0, so that another OSD
// can be removed.
func newLossyOSDCluster(t *testing.T) (*Container, *lossyOSDMon) {
	t.Helper()
	c, mon, _ := newInitialOSDCluster(options{essentialImage: "synthetic-osd-image", startupTimeout: time.Minute})
	lossy := &lossyOSDMon{initialOSDMon: mon}
	c.Container = lossy
	if _, err := c.AddOSD(t.Context()); err != nil {
		t.Fatal(err)
	}
	lossy.dumps = 0
	return c, lossy
}

func ownedOSDIDs(c *Container) []int {
	var ids []int
	for id := range c.fleet.osdHandles.each() {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func TestAddOSDReturnsARegisteredOSDWhoseReplyWasLost(t *testing.T) {
	lost := errors.New("synthetic lost reply")
	for name, test := range map[string]struct {
		prepare func(mon *lossyOSDMon, cancel context.CancelFunc)
		want    error
	}{
		"lost reply": {func(mon *lossyOSDMon, _ context.CancelFunc) {
			mon.register = func(commit func()) (int, io.Reader, error) { commit(); return 0, nil, lost }
		}, lost},
		"canceled after the commit": {func(mon *lossyOSDMon, cancel context.CancelFunc) {
			mon.register = func(commit func()) (int, io.Reader, error) {
				commit()
				cancel()
				return 0, nil, context.Canceled
			}
		}, context.Canceled},
		"canceled before the commit": {func(mon *lossyOSDMon, cancel context.CancelFunc) {
			mon.register = func(commit func()) (int, io.Reader, error) {
				mon.beforeDump = func() error {
					if mon.dumps == 3 {
						commit()
					}
					return nil
				}
				cancel()
				return 0, nil, context.Canceled
			}
		}, context.Canceled},
		"unreadable reply": {func(mon *lossyOSDMon, _ context.CancelFunc) {
			mon.register = func(commit func()) (int, io.Reader, error) {
				commit()
				return 0, noInitialOSDStream("not an ID"), nil
			}
		}, strconv.ErrSyntax},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, mon := newLossyOSDCluster(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				test.prepare(mon, cancel)
				osd, err := c.AddOSD(ctx)
				if !errors.Is(err, test.want) || strings.Contains(err.Error(), "unconfirmed") {
					t.Fatalf("AddOSD error = %v, want %v and a confirmed registration", err, test.want)
				}
				if osd == nil || osd.ID != 1 || osd.nativeUUID != mon.uuids[1] || osd.Container != nil || !slices.Equal(ownedOSDIDs(c), []int{0, 1}) {
					t.Fatalf("AddOSD = %+v, owned %v, want the registered osd.1 without a container", osd, ownedOSDIDs(c))
				}
				if err := osd.Remove(t.Context()); err != nil {
					t.Fatal(err)
				}
				if len(mon.native) != 1 || !slices.Equal(ownedOSDIDs(c), []int{0}) {
					t.Fatalf("after Remove the OSDMap has %v and the cluster owns %v", mon.native, ownedOSDIDs(c))
				}
			})
		})
	}
}

func TestAddOSDReturnsNoOSDWithoutAConfirmedRegistration(t *testing.T) {
	failed := errors.New("synthetic transport failure")
	for name, test := range map[string]struct {
		register    func(func()) (int, io.Reader, error)
		dumpErr     error
		unconfirmed bool
	}{
		// The command exited, so one dump settles the outcome.
		"refused":       {register: func(func()) (int, io.Reader, error) { return 22, noInitialOSDStream("Error EINVAL: synthetic"), nil }},
		"never applied": {register: func(func()) (int, io.Reader, error) { return 0, nil, failed }, unconfirmed: true},
		"failed lookup": {register: func(func()) (int, io.Reader, error) { return 0, nil, failed }, dumpErr: errors.New("synthetic dump failure"), unconfirmed: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, mon := newLossyOSDCluster(t)
				mon.register = test.register
				mon.beforeDump = func() error { return test.dumpErr }
				start := time.Now()
				osd, err := c.AddOSD(t.Context())
				if osd != nil || err == nil || !slices.Equal(ownedOSDIDs(c), []int{0}) {
					t.Fatalf("AddOSD = %+v, %v, owned %v, want only an error", osd, err, ownedOSDIDs(c))
				}
				if strings.Contains(err.Error(), "unconfirmed") != test.unconfirmed || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("AddOSD error = %v, want unconfirmed %t without the lookup's deadline as a cause", err, test.unconfirmed)
				}
				if test.dumpErr != nil && !strings.Contains(err.Error(), test.dumpErr.Error()) {
					t.Fatalf("AddOSD error = %v, want the lookup failure", err)
				}
				if waited := time.Since(start); test.unconfirmed != (waited == osdRegistrationLookupTimeout) || !test.unconfirmed && mon.dumps != 1 {
					t.Fatalf("lookup took %s and %d dumps", waited, mon.dumps)
				}
				mon.beforeDump = nil
				if osd, err := c.AddOSD(t.Context()); err != nil || osd == nil || osd.ID != 1 || len(mon.native) != 2 {
					t.Fatalf("retry = %+v, %v with OSDMap %v", osd, err, mon.native)
				}
			})
		})
	}
}
