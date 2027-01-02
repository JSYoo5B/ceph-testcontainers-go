package blockio

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/google/uuid"
	mobycl "github.com/moby/moby/client"
)

const (
	ownerProgram = "/tc-blockio-owner.py"
	// keeperWork is the keeper's private tmpfs, which holds the backing file
	// and the manifests.
	keeperWork = "/tc-blk"
)

func randomID() string { return uuid.NewString() }

type ownerReply struct {
	Lease                 string `json:"lease"`
	Instance              string `json:"instance"`
	Attempt               string `json:"attempt"`
	Done                  *bool  `json:"done"`
	Error, ErrorKind      string
	Targets               []string `json:"targets"`
	File                  string   `json:"file"`
	Inode, FileDev        uint64
	Loop                  string `json:"loop"`
	LoopMajor, LoopMinor  uint32
	Bytes                 int64 `json:"bytes"`
	Detached, FileRemoved bool
	Started               *bool `json:"started"`
	BuildNotLaunched      bool  `json:"build_not_launched"`
}

// ownerCommand returns the owner program's command line for one action.
func (b *Container) ownerCommand(action string, args ...string) []string {
	return append([]string{"python3", "-I", ownerProgram, action, b.name, strconv.FormatInt(b.size, 10), b.instance, keeperWork, ""}, args...)
}

func (b *Container) owner(ctx context.Context, action string) (ownerReply, error) {
	argv := b.ownerCommand(action)
	detachAction := action == "start-detach" || action == "detached" || action == "detach-started"
	if detachAction {
		if b.detachID == "" {
			return ownerReply{}, failure(nil, "detach invocation identity is missing")
		}
		argv = append(argv, b.detachID)
	}
	raw, err := b.command(ctx, argv...)
	if err != nil {
		return ownerReply{}, err
	}
	var reply ownerReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return reply, failure(nil, "invalid owner receipt: %w", err)
	}
	if reply.Lease != b.name || reply.Instance == "" || b.instance != "" && reply.Instance != b.instance {
		return reply, failure(nil, "keeper generation or lease identity changed; resources retained")
	}
	if detachAction && reply.Attempt != b.detachID {
		return reply, failure(nil, "detach receipt belongs to another invocation; resources retained")
	}
	if (action == "build-started" || action == "detach-started") && reply.Started == nil {
		return reply, failure(nil, "owner %s receipt lacks explicit started evidence; resources retained", action)
	}
	if reply.ErrorKind != "" {
		kind := ceph.ErrNativeFailure
		if reply.ErrorKind == string(control.GateImage) {
			kind = ceph.ErrImageCapability
		}
		if reply.ErrorKind == string(control.GateEnvironment) {
			kind = ceph.ErrEnvironmentUnavailable
		}
		return reply, failure(kind, "%s", reply.Error)
	}
	return reply, nil
}

// startCreation dispatches the owner's detached build once.
func (b *Container) startCreation(ctx context.Context) error {
	b.creationSent = true
	_, err := b.owner(ctx, "start")
	b.creationStopped = stopped(err)
	return err
}

// withdrawUnstarted settles a creation or detachment dispatch that failed
// while its keeper invocation was confirmed stopped. The owner claims the
// started marker before launching the detached process, so an absent marker
// proves that nothing ran and nothing can run later: the dispatch is recorded
// as not sent, and a retry allocates a fresh detachment identity. A present
// marker keeps the dispatch pending.
func (b *Container) withdrawUnstarted(ctx context.Context) error {
	if b.creationSent && b.creationStopped {
		r, err := b.owner(ctx, "build-started")
		if err != nil {
			return err
		}
		b.creationSent, b.creationStopped = *r.Started, false
	}
	if b.detachSent && b.detachStopped {
		r, err := b.owner(ctx, "detach-started")
		if err != nil {
			return err
		}
		b.detachSent, b.detachStopped = *r.Started, false
	}
	return nil
}

func (b *Container) acceptOwner(r ownerReply) error {
	if r.File != keeperWork+"/data-"+b.name || r.Inode == 0 || r.FileDev == 0 || r.Loop == "" || r.LoopMajor == 0 || r.Bytes != b.size {
		return failure(nil, "owned file/loop identity or device size is incomplete")
	}
	b.loop = control.LoopIdentity{Loop: r.Loop, File: r.File, Inode: r.Inode, Dev: fmt.Sprintf("%d:%d", r.LoopMajor, r.LoopMinor)}
	b.fileDev = r.FileDev
	return nil
}

// ownerScript keeps creation and detachment receipts inside the keeper.
// Dispatch acknowledgements can be lost; their detached process and manifest
// remain discoverable without a second mutation. The private tmpfs and helper
// must stay alive until these operations and their consumers are excluded.
//
// Its arguments name the work directory and the keeper instance. The fixture
// passes keeperWork and no instance, so that the program reads its instance
// from the kernel; a test passes its own directory and instance. The program
// calls the functions of control.ProbeSource, which comes before it.
var ownerScript = control.ProbeSource + ownerSource

//go:embed owner.py
var ownerSource string

func (b *Container) chainEvidence(ctx context.Context) (faulthook.ChainEvidence, error) {
	ev := faulthook.ChainEvidence{Lease: b.name, BorrowsClosed: faulthook.FactYes}
	view, err := b.observe(ctx)
	if err != nil {
		return ev, err
	}
	if !view.Exists || view.UUID != b.record.UUID || view.Major != b.record.Major || view.Minor != b.record.Minor || control.Classify(b.record, b.linear, view) != control.Applied {
		return ev, failure(nil, "owned mapping identity/table is not established")
	}
	file, err := b.owner(ctx, "file")
	if err != nil {
		return ev, err
	}
	if file.Loop != b.loop.Loop || file.Inode != b.loop.Inode || file.FileDev != b.fileDev || file.Detached {
		return ev, failure(nil, "owned loop or backing identity changed")
	}
	ev.Device = faulthook.BlockDevice{HostPath: "/dev/mapper/" + b.name, Major: view.Major, Minor: view.Minor, SizeBytes: file.Bytes}
	ev.ScanComplete, ev.Openers = faulthook.FactYes, view.Open
	if b.osd == nil || b.osd.Container == nil {
		// AttachOSD returned no container. One whose create reply was lost
		// can still exist: the cluster keeps its device claim until the
		// removal is confirmed, and that claim retains the chain.
		ev.DaemonStopped = faulthook.FactYes
	} else {
		result, err := b.docker.ContainerInspect(ctx, b.osd.GetContainerID(), mobycl.ContainerInspectOptions{})
		if err != nil && !faulthook.OnlyMissingHostResource(err) {
			return ev, err
		}
		if err != nil || result.Container.State != nil && !result.Container.State.Running {
			ev.DaemonStopped = faulthook.FactYes
		} else {
			ev.DaemonStopped = faulthook.FactNo
		}
	}
	return ev, nil
}

// waitOwner repeats action until the owner reports its operation as done. A
// reply without an error is always a finished one.
func (b *Container) waitOwner(ctx context.Context, action string) (ownerReply, error) {
	for {
		r, err := b.owner(ctx, action)
		if err != nil {
			return r, err
		}
		if r.Done != nil && *r.Done {
			return r, nil
		}
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
