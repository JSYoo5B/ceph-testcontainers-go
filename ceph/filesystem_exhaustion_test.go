package ceph

import (
	"context"
	"errors"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestFilesystemLimitConfiguration(t *testing.T) {
	for _, opts := range [][]testcontainers.ContainerCustomizer{
		{WithOSDStorage(OSDStorage{}.WithFilesystemLimit(0))},
		{WithMonitorStorage(MonitorStorage{}.WithFilesystemLimit(-1))},
		{WithOSDStorage(OSDStorage{}.WithFilesystemLimit(1).WithVolume())},
		{WithOSDStorage(OSDStorage{}.WithFilesystemLimit(1).WithInMemory(1))},
		{WithOSDStorage(OSDStorage{}.WithFilesystemLimit(1).WithObjectStore(OSDMemStore))},
		{WithMonitorStorage(MonitorStorage{}.WithFilesystemLimit(1).WithVolume())},
		{WithOSDStorage(OSDStorage{}.WithFilesystemLimit(1)), WithOSDStorage(OSDStorage{}.WithFilesystemLimit(2))},
		{WithMonitorStorage(MonitorStorage{}.WithFilesystemLimit(1)), WithMonitorStorage(MonitorStorage{}.WithFilesystemLimit(2))},
	} {
		if _, err := resolveOptions("example.invalid/ceph:test", opts); err == nil {
			t.Fatalf("accepted incompatible configuration: %v", opts)
		}
	}
	opts := []testcontainers.ContainerCustomizer{
		WithOSDStorage(OSDStorage{}.WithFilesystemLimit(1 << 30).WithFilesystemLimit(512 << 20)),
		WithMonitorStorage(MonitorStorage{}.WithFilesystemLimit(128 << 20)),
	}
	o, err := resolveOptions("example.invalid/ceph:test", opts)
	if err != nil || o.osdCapacity != 512<<20 || o.monitorCapacity != 128<<20 || o.osdMemorySize != 0 || o.monitorVolume {
		t.Fatalf("settings: %+v, %v", o, err)
	}
}

func TestFilesystemFillRefusalsRetainReservation(t *testing.T) {
	c := &Container{settings: options{osdCapacity: 1024}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, fill := range []FilesystemFill{{}, {MaxBytes: 1, Timeout: 3 * time.Minute}, {MaxBytes: -1, Timeout: time.Second}} {
		if _, err := c.exhaustFilesystem(ctx, "osd.0", fill, nil); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("invalid fill: %v", err)
		}
	}
	record := &capacityStore{storage: newOSDMemoryStorage(1024)}
	c.boundedStores.current = map[string]*capacityStore{"osd.0": record}
	osd := &OSDContainer{ID: 0, owner: c, Container: &osdMemoryContainerFake{}}
	c.fleet.osdHandles.register(0, osd)
	lease := &FilesystemExhaustion{cluster: c, store: record}
	record.filler = lease
	if _, err := c.exhaustFilesystem(t.Context(), "osd.0", FilesystemFill{MaxBytes: 1024, Timeout: time.Second}, osd); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("overlap: %v", err)
	}
	if record.filler != lease {
		t.Fatal("refusal lost existing ownership")
	}
	record.storage.volumeRemoved = true
	if err := lease.Release(t.Context()); err != nil {
		t.Fatal("terminated store did not settle filler:", err)
	}
}

// This fake substitutes only the exec reply boundary. It commits a fill before
// losing the reply, and can refuse one release, to check retained Go ownership.
// Native allocation and the file protocol are verified separately.
type capacityExecFake struct {
	*osdMemoryContainerFake
	loseReply     error
	cancel        context.CancelFunc
	refuseRelease bool
	filling       bool
	seconds       string
}

func (f *capacityExecFake) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if args[0] == "stat" {
		return clustertest.Reply(args, 0, []byte("42\n"))
	}
	switch args[2] {
	case "probe":
		return clustertest.Reply(args, 0, []byte(`{"device":42}`))
	case "fill":
		f.seconds = args[6]
		f.filling = true
		if f.cancel != nil {
			f.cancel()
		}
		return 0, nil, f.loseReply
	case "release":
		if f.refuseRelease {
			return 0, nil, errors.New("injected busy writer")
		}
		f.filling = false
		return clustertest.Reply(args, 0, []byte(`{"released":true}`))
	}
	return 0, nil, errors.New("unexpected capacity command")
}

func TestFilesystemUncertainFillAndReleaseKeepOwnership(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(strconv.FormatBool(cancelled), func(t *testing.T) {
			storage, _, helper := newOSDMemoryUnitFixture()
			fake := &capacityExecFake{osdMemoryContainerFake: helper, loseReply: errors.New("injected lost fill reply"), refuseRelease: true}
			storage.keeper = fake
			record := &capacityStore{storage: storage}
			c := &Container{settings: options{osdCapacity: storage.size}, boundedStores: capacityStores{current: map[string]*capacityStore{"osd.0": record}}}
			osd := &OSDContainer{ID: 0, owner: c, Container: fake}
			c.fleet.osdHandles.register(0, osd)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if cancelled {
				fake.cancel = cancel
				fake.loseReply = context.Canceled
			}
			lease, err := osd.ExhaustFilesystem(ctx, FilesystemFill{MaxBytes: 4096, Timeout: time.Second})
			if lease == nil || err == nil || record.filler != lease || !fake.filling {
				t.Fatalf("lost reply dropped ownership: %v %v", lease, err)
			}
			if cancelled && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation lost: %v", err)
			}
			copied := *lease
			if err := copied.Release(t.Context()); err == nil || record.filler != lease {
				t.Fatalf("busy cleanup dropped ownership: %v", err)
			}
			fake.refuseRelease = false
			if err := copied.Release(t.Context()); err != nil || record.filler != nil || fake.filling {
				t.Fatalf("retry did not release: %v", err)
			}
			if err := lease.Release(t.Context()); err != nil {
				t.Fatal("idempotent release:", err)
			}
			for d, want := range map[time.Duration]string{400: "0.0004", 600: "0.0006", 1400: "0.0014"} {
				next, err := osd.ExhaustFilesystem(t.Context(), FilesystemFill{MaxBytes: 4096, Timeout: d * time.Microsecond})
				if next == nil || err == nil || fake.seconds != want {
					t.Fatalf("next fill: %v, timeout %q, want %q", err, fake.seconds, want)
				}
				if err := copied.Release(t.Context()); err != nil || record.filler != next || !fake.filling {
					t.Fatalf("old copy interfered with next fill: %v", err)
				}
				if err := next.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
