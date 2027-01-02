package fault

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// profileCluster is a bridge cluster whose OSD osd-0 is attached to tc-public.
func profileCluster(netem netemBackend) (*profileTestCluster, *fakeNetemHelper) {
	osd := &fakeNetemHelper{id: "osd-0"}
	cluster := newProfileTestCluster(netem, osd, false)
	return cluster, osd
}

var testDelay = NetworkProfile{HelperImage: "netem-helper:test", Plane: ceph.PublicNetworkPlane, Delay: 200 * time.Millisecond, Jitter: 20 * time.Millisecond}

func TestNetworkProfileValidation(t *testing.T) {
	for name, test := range map[string]struct {
		profile NetworkProfile
		kind    error
		want    string
	}{
		"no helper":       {NetworkProfile{Plane: ceph.PublicNetworkPlane, Delay: time.Second}, ceph.ErrImageCapability, "NetworkProfile.HelperImage"},
		"no plane":        {NetworkProfile{HelperImage: "h", Delay: time.Second}, ceph.ErrInvalidRequest, "network plane"},
		"too short":       {NetworkProfile{HelperImage: "h", Plane: ceph.PublicNetworkPlane, Delay: time.Microsecond}, ceph.ErrInvalidRequest, "Delay must be between"},
		"too long":        {NetworkProfile{HelperImage: "h", Plane: ceph.PublicNetworkPlane, Delay: MaxNetworkDelay + time.Millisecond}, ceph.ErrInvalidRequest, "Delay must be between"},
		"jitter > delay":  {NetworkProfile{HelperImage: "h", Plane: ceph.PublicNetworkPlane, Delay: time.Millisecond, Jitter: 2 * time.Millisecond}, ceph.ErrInvalidRequest, "Jitter must be between"},
		"negative jitter": {NetworkProfile{HelperImage: "h", Plane: ceph.PublicNetworkPlane, Delay: time.Millisecond, Jitter: -1}, ceph.ErrInvalidRequest, "Jitter must be between"},
		"nanoseconds":     {NetworkProfile{HelperImage: "h", Plane: ceph.PublicNetworkPlane, Delay: time.Millisecond + 1}, ceph.ErrInvalidRequest, "must be whole microseconds"},
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			cluster, osd := profileCluster(netem)
			if lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, test.profile); !errors.Is(err, test.kind) || !strings.Contains(err.Error(), test.want) || lease != nil {
				t.Fatalf("%+v: %v, want %q", test.profile, err, test.want)
			}
			if len(netem.helpers) != 0 {
				t.Fatal("a helper started for an invalid profile")
			}
		})
	}
}

func TestNetworkProfileAppliesAndRestores(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	root := netem.root("osd-0")
	if root == nil || root.kind != "netem" || root.delay != testDelay.Delay || root.jitter != testDelay.Jitter || root.handle != lease.shape.Handle {
		t.Fatalf("root qdisc %+v", root)
	}
	if lease.Interface != "eth0" || lease.InterfaceIndex == 0 || lease.Namespace == "" || lease.HelperImageID != "sha256:helper" || lease.SandboxID != "1" {
		t.Fatalf("lease identity %+v", lease)
	}
	// The preflight helper is gone; the helper in the target's namespace stays.
	if live := netem.liveHelpers(); live != 1 {
		t.Fatalf("%d helpers run", live)
	}
	status, err := lease.Status(t.Context())
	if err != nil || !status.Applied || status.Gone || status.Delay != testDelay.Delay || status.Jitter != testDelay.Jitter || status.Packets == 0 {
		t.Fatalf("status %+v, %v", status, err)
	}
	if _, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay); err == nil {
		t.Fatal("a second profile of the same endpoint was accepted")
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
		t.Fatalf("root %+v and %d helpers after Restore", netem.root("osd-0"), netem.liveHelpers())
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatalf("a repeated Restore: %v", err)
	}
	if _, err := lease.Status(t.Context()); err == nil {
		t.Fatal("Status of a restored profile")
	}
	again, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatalf("a new profile after Restore: %v", err)
	}
	if err := again.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// Each unmet requirement is its own error, found before the target changes.
func TestNetworkProfileRefusesUnsupportedHelpers(t *testing.T) {
	for name, tc := range map[string]struct {
		setup      func(*fakeNetem)
		want, kind error
	}{
		"no tc":        {func(n *fakeNetem) { n.missing = []string{"tc", "ip"} }, ErrNetemImageUnsupported, ceph.ErrImageCapability},
		"no python3":   {func(n *fakeNetem) { n.noPython = true }, ErrNetemImageUnsupported, ceph.ErrImageCapability},
		"no NET_ADMIN": {func(n *fakeNetem) { n.netAdmin = false }, ErrNetemPermissionDenied, ceph.ErrEnvironmentUnavailable},
		"no netem":     {func(n *fakeNetem) { n.kernel = false }, ErrNetemKernelUnsupported, ceph.ErrEnvironmentUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			tc.setup(netem)
			cluster, osd := profileCluster(netem)
			lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
			if !errors.Is(err, tc.want) || !errors.Is(err, tc.kind) || lease != nil {
				t.Fatalf("got %v, lease %v; want %v", err, lease, tc.want)
			}
			for _, other := range categories {
				if other != tc.kind && errors.Is(err, other) {
					t.Fatalf("%v also matches %v", err, other)
				}
			}
			for _, command := range netem.commands {
				if strings.HasPrefix(command, "tc ") {
					t.Fatalf("ran %q on the target", command)
				}
			}
			if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
				t.Fatal("the refusal left a change or a helper")
			}
			// The endpoint is free again.
			if len(cluster.faultsOf(faulthook.NetworkProfile)) != 0 {
				t.Fatalf("reservations left: %v", cluster.faultsOf(faulthook.NetworkProfile))
			}
		})
	}
}

func TestNetworkProfileRequiresSandboxIdentity(t *testing.T) {
	netem := newFakeNetem()
	netem.targets["osd-0"].sandbox = 0
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if lease != nil || !errors.Is(err, ceph.ErrEnvironmentUnavailable) || errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("lease %v, error %v", lease, err)
	}
	if len(netem.helpers) != 0 || len(cluster.faultsOf(faulthook.NetworkProfile)) != 0 {
		t.Fatal("missing identity started a helper or left a reservation")
	}
}

func TestNetworkProfileRefusesTargets(t *testing.T) {
	for name, setup := range map[string]func(*fakeNetemTarget){
		"paused":  func(target *fakeNetemTarget) { target.paused = true },
		"stopped": func(target *fakeNetemTarget) { target.running = false },
		"shared":  func(target *fakeNetemTarget) { target.mode = "container:other" },
		"custom root": func(target *fakeNetemTarget) {
			target.namespace.links[1].root = &fakeQdisc{kind: "tbf", handle: "8001:"}
		},
		"not on the plane": func(target *fakeNetemTarget) { target.namespace.links = target.namespace.links[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			setup(netem.targets["osd-0"])
			before := netem.root("osd-0")
			cluster, osd := profileCluster(netem)
			if lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay); !errors.Is(err, ceph.ErrInvalidRequest) || lease != nil {
				t.Fatalf("returned %v, lease %v", err, lease)
			}
			if name != "custom root" && name != "not on the plane" && len(netem.helpers) != 0 {
				t.Fatal("a helper started before the target was admitted")
			}
			if netem.liveHelpers() != 0 || netem.root("osd-0") != before {
				t.Fatal("the refusal left a change or a helper")
			}
			for _, command := range netem.commands {
				if strings.HasPrefix(command, "tc ") {
					t.Fatalf("ran %q on a refused target", command)
				}
			}
		})
	}
	netem := newFakeNetem()
	osd := &fakeNetemHelper{id: "osd-0"}
	cluster := newProfileTestCluster(netem, osd, true)
	if _, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay); !errors.Is(err, ceph.ErrInvalidRequest) || len(netem.helpers) != 0 {
		t.Fatalf("a host-network cluster: %v", err)
	}
}

// An unselected extension, an image that fails its contract, an engine that
// denies what it needs, and a tc command that fails otherwise are told apart.
func TestNetworkProfileClassifiesSelectionAndNativeFailures(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	unselected := testDelay
	unselected.HelperImage = ""
	var missing *ceph.OperationError
	if lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, unselected); !errors.As(err, &missing) || missing.Kind != ceph.ErrImageCapability ||
		missing.Capability != "netem extension" || errors.Is(err, ErrNetemImageUnsupported) || lease != nil || len(netem.helpers) != 0 {
		t.Fatalf("an unselected extension returned %v", err)
	}
	for name, change := range map[string]func(*NetworkProfile){
		"no delay":      func(d *NetworkProfile) { d.Delay = 0 },
		"long jitter":   func(d *NetworkProfile) { d.Jitter = 2 * d.Delay },
		"unknown plane": func(d *NetworkProfile) { d.Plane = "storage" },
	} {
		request := testDelay
		change(&request)
		if _, err := cluster.ApplyNetworkProfile(t.Context(), osd, request); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("%s returned %v", name, err)
		}
	}
	// The kernel refuses the qdisc for another reason: tc's own failure, and
	// nothing changed.
	netem.onAdd = func(func() supervised.Report) (supervised.Report, error) {
		return supervised.Report{ExitCode: 2, Stderr: []byte("RTNETLINK answers: Invalid argument")}, nil
	}
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	var failure *ceph.NativeFailure
	if !errors.As(err, &failure) || failure.Program != "tc" || failure.ExitCode != 2 || failure.Reason != "RTNETLINK answers: Invalid argument" ||
		errors.Is(err, ceph.ErrImageCapability) || errors.Is(err, ceph.ErrEnvironmentUnavailable) || lease != nil {
		t.Fatalf("a refused tc command returned %v, lease %v", err, lease)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
		t.Fatal("the failed command left a change or a helper")
	}
	// A preflight that runs out of time says nothing about the image.
	netem = newFakeNetem()
	netem.slowPreflight = true
	cluster, osd = profileCluster(netem)
	if lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay); err == nil || classifiedError(err) || !strings.Contains(err.Error(), "timed out") ||
		lease != nil || netem.liveHelpers() != 0 {
		t.Fatalf("a slow preflight returned %v, lease %v", err, lease)
	}
}

// A call canceled while tc runs returns its lease: the change may have been
// applied, and only Restore can tell and undo it.
func TestNetworkProfileCanceledApplyKeepsALease(t *testing.T) {
	netem := newFakeNetem()
	netem.onAdd = func(apply func() supervised.Report) (supervised.Report, error) {
		apply()
		return supervised.Report{}, context.Canceled
	}
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if !errors.Is(err, context.Canceled) || classifiedError(err) || lease == nil {
		t.Fatalf("got %v, %v", lease, err)
	}
	if status, err := lease.Status(t.Context()); err != nil || !status.Applied {
		t.Fatalf("status %+v, %v", status, err)
	}
	if err := cluster.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
		t.Fatal("Terminate left the profile")
	}
}

// A tc command whose stop is unconfirmed fences the lease: nothing runs in
// the namespace until the canceler confirms it.
func TestNetworkProfileUnconfirmedApplyIsFenced(t *testing.T) {
	netem := newFakeNetem()
	netem.onAdd = func(apply func() supervised.Report) (supervised.Report, error) {
		return supervised.Report{}, &supervised.NotStoppedError{Marker: "m1", Err: errors.New("cancel failed")}
	}
	netem.cancelErr = errors.New("the helper is frozen")
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if lease == nil || err == nil || lease.pending != "m1" {
		t.Fatalf("got %+v, %v", lease, err)
	}
	commands := len(netem.commands)
	if err := lease.Restore(t.Context()); err == nil || len(netem.commands) != commands {
		t.Fatalf("Restore ran %v before the earlier tc was confirmed stopped: %v", netem.commands[commands:], err)
	}
	// The late command lands; once confirmed, Restore removes it.
	netem.setRoot("osd-0", &fakeQdisc{kind: "netem", handle: lease.shape.Handle, delay: testDelay.Delay})
	netem.cancelErr = nil
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
		t.Fatal("Restore left the profile")
	}
}

// A root qdisc that someone else installed is refused, not removed.
func TestNetworkProfileRestoreRefusesAReplacedRoot(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	foreign := &fakeQdisc{kind: "tbf", handle: "8001:"}
	netem.setRoot("osd-0", foreign)
	if status, err := lease.Status(t.Context()); err != nil || status.Applied || status.RootKind != "tbf" {
		t.Fatalf("status %+v, %v", status, err)
	}
	if err := lease.Restore(t.Context()); err == nil || netem.root("osd-0") != foreign || netem.liveHelpers() != 1 {
		t.Fatalf("Restore replaced a foreign root: %v", err)
	}
	netem.setRoot("osd-0", nil)
	if err := lease.Restore(t.Context()); err != nil || netem.liveHelpers() != 0 {
		t.Fatalf("Restore after the foreign root left: %v", err)
	}
}

// A restart replaces the namespace and ends the profile; Restore must not touch
// the new namespace.
func TestNetworkProfileEndsWithARestart(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	netem.restart("osd-0")
	foreign := &fakeQdisc{kind: "tbf", handle: "8001:"}
	netem.setRoot("osd-0", foreign)
	if status, err := lease.Status(t.Context()); err != nil || !status.Gone || status.Applied {
		t.Fatalf("status %+v, %v", status, err)
	}
	commands := len(netem.commands)
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, command := range netem.commands[commands:] {
		if strings.HasPrefix(command, "tc ") {
			t.Fatalf("Restore ran %q after the restart", command)
		}
	}
	if netem.root("osd-0") != foreign || netem.liveHelpers() != 0 {
		t.Fatal("Restore changed the new namespace or kept the helper")
	}
}

// Disconnecting and reconnecting the target replaces its interface: the profile
// ended with the old one, and a qdisc on the new one is not the lease's.
func TestNetworkProfileEndsWithAReconnect(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	netem.mu.Lock()
	links := netem.targets["osd-0"].namespace.links
	foreign := &fakeQdisc{kind: "tbf", handle: "8001:"}
	links[1] = &fakeLink{name: "eth0", index: links[1].index + 100, mac: links[1].mac, address: links[1].address, root: foreign}
	netem.mu.Unlock()
	if status, err := lease.Status(t.Context()); err != nil || !status.Gone {
		t.Fatalf("status %+v, %v", status, err)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if netem.root("osd-0") != foreign || netem.liveHelpers() != 0 {
		t.Fatal("Restore changed the new interface or kept the helper")
	}
}

// A helper that died or was removed is replaced in the same namespace, so
// that the qdisc it leaves behind is still removed.
func TestNetworkProfileRestoreReplacesALostHelper(t *testing.T) {
	for name, lose := range map[string]func(*fakeNetemHelper){
		"exited":  func(helper *fakeNetemHelper) { helper.running = false },
		"removed": func(helper *fakeNetemHelper) { helper.removed = true },
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			cluster, osd := profileCluster(netem)
			lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
			if err != nil {
				t.Fatal(err)
			}
			netem.mu.Lock()
			lose(lease.helper.(*fakeNetemHelper))
			netem.mu.Unlock()
			if err := lease.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
				t.Fatalf("root %+v and %d helpers after Restore", netem.root("osd-0"), netem.liveHelpers())
			}
		})
	}
}

// Terminate restores profiles first; one that finishes applying after Terminate
// started is restored by the call itself.
func TestNetworkProfileTerminate(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	if _, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay); err != nil {
		t.Fatal(err)
	}
	if err := cluster.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 || len(cluster.faultsOf(faulthook.NetworkProfile)) != 0 {
		t.Fatal("Terminate left a profile")
	}

	netem = newFakeNetem()
	cluster, osd = profileCluster(netem)
	netem.onAdd = func(apply func() supervised.Report) (supervised.Report, error) {
		if err := cluster.Terminate(context.Background()); err != nil {
			t.Error(err)
		}
		return apply(), nil
	}
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if !errors.Is(err, nativeTerminated()) || lease == nil {
		t.Fatalf("got %v, %v", lease, err)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
		t.Fatal("a profile applied during Terminate remained")
	}
}

// Only one call at a time may shape an endpoint.
func TestNetworkProfileReservesTheEndpoint(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	second := make(chan error, 1)
	netem.onAdd = func(apply func() supervised.Report) (supervised.Report, error) {
		_, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
		second <- err
		return apply(), nil
	}
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-second; err == nil || !strings.Contains(err.Error(), "being applied") {
		t.Fatalf("a concurrent profile: %v", err)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// A new profile of an endpoint whose lease is being restored is refused at once;
// it must not wait for the lease while holding the cluster's lock, which
// Restore takes last.
func TestNetworkProfileReserveDuringRestore(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	removing, proceed := make(chan struct{}), make(chan struct{})
	netem.onRemove = func() {
		close(removing)
		<-proceed
		netem.onRemove = nil
	}
	restored := make(chan error, 1)
	go func() { restored <- lease.Restore(context.Background()) }()
	<-removing
	second := make(chan error, 1)
	go func() {
		_, err := cluster.ApplyNetworkProfile(context.Background(), osd, testDelay)
		second <- err
	}()
	select {
	case err := <-second:
		if err == nil || !strings.Contains(err.Error(), "restore the existing") {
			t.Fatalf("a profile during Restore: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(proceed)
		select {
		case _ = <-restored:
		case <-time.After(2 * time.Second):
			t.Fatal("ApplyNetworkProfile and Restore deadlocked")
		}
		t.Fatal("ApplyNetworkProfile waited for a lease that is being restored")
	}
	close(proceed)
	if err := <-restored; err != nil {
		t.Fatal(err)
	}
}

// The interface stays the shaped one when its address, MAC or name changes.
func TestNetworkProfileFollowsTheInterfaceIndex(t *testing.T) {
	for name, change := range map[string]func(*fakeLink){
		"address": func(link *fakeLink) { link.address = netip.MustParseAddr("10.88.0.99") },
		"mac":     func(link *fakeLink) { link.mac = "02:42:0a:58:00:99" },
		"name":    func(link *fakeLink) { link.name = "veth9" },
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			cluster, osd := profileCluster(netem)
			lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
			if err != nil {
				t.Fatal(err)
			}
			netem.mu.Lock()
			link := netem.targets["osd-0"].namespace.links[1]
			change(link)
			netem.mu.Unlock()
			if status, err := lease.Status(t.Context()); err != nil || status.Gone || !status.Applied || status.Interface != link.name {
				t.Fatalf("status %+v, %v", status, err)
			}
			if err := lease.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
				t.Fatal("Restore left the profile")
			}
		})
	}
}

// Helpers of a call canceled before it returned a lease are still removed.
func TestNetworkProfileCanceledPreflightRemovesItsHelper(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	ctx, cancel := context.WithCancel(t.Context())
	netem.onStart = func(container.NetworkMode) { cancel() }
	if lease, err := cluster.ApplyNetworkProfile(ctx, osd, testDelay); !errors.Is(err, context.Canceled) || lease != nil {
		t.Fatalf("got %v, %v", lease, err)
	}
	if len(netem.helpers) == 0 || netem.liveHelpers() != 0 {
		t.Fatalf("%d of %d helpers left", netem.liveHelpers(), len(netem.helpers))
	}
}

// A replacement helper runs the image that was checked, by its ID, even when
// the tag now names another image.
func TestNetworkProfileReplacesTheHelperFromTheCheckedImage(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	netem.mu.Lock()
	netem.tags[testDelay.HelperImage], netem.broken = "sha256:retagged", "sha256:retagged"
	lease.helper.(*fakeNetemHelper).removed = true
	netem.mu.Unlock()
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if netem.root("osd-0") != nil || netem.liveHelpers() != 0 {
		t.Fatal("Restore left the profile")
	}
	for _, helper := range netem.helpers[2:] {
		if helper.image != "sha256:helper" {
			t.Fatalf("a helper ran %s", helper.image)
		}
	}
}

// A helper that does not run the checked image is removed and refused.
func TestNetworkProfileRefusesAHelperOfAnotherImage(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	netem.onStart = func(mode container.NetworkMode) {
		if mode != "none" {
			netem.tags["sha256:helper"] = "sha256:other"
		}
	}
	if lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay); err == nil || lease != nil {
		t.Fatalf("got %v, %v", lease, err)
	}
	if netem.liveHelpers() != 0 || netem.root("osd-0") != nil {
		t.Fatal("a helper or a change remained")
	}
}

func TestNetemHelperOptions(t *testing.T) {
	var request testcontainers.GenericContainerRequest
	for _, option := range netem.HelperOptions("container:osd-0") {
		if err := option.Customize(&request); err != nil {
			t.Fatal(err)
		}
	}
	config, host := &container.Config{User: "nobody"}, &container.HostConfig{}
	request.ConfigModifier(config)
	request.HostConfigModifier(host)
	if config.User != "0:0" || host.NetworkMode != "container:osd-0" || !slices.Equal(host.CapDrop, []string{"ALL"}) ||
		!slices.Equal(host.CapAdd, []string{"NET_ADMIN"}) || host.Init == nil || !*host.Init || host.Privileged {
		t.Fatalf("helper config %+v, host config %+v", config, host)
	}
	if request.Labels["org.testcontainers.ceph.role"] != "netem-helper" || !slices.Equal(request.Entrypoint, []string{"sleep"}) {
		t.Fatalf("helper request %+v", request.ContainerRequest)
	}
}

// A malformed preflight is refused without changing the target. Missing image
// observations are inconclusive; completed invalid tc observations retain the
// operation's protocol classification. Both remove the helper and reservation.
func TestNetworkProfileRefusesMalformedPreflightReports(t *testing.T) {
	for name, edit := range map[string]func(map[string]any){
		"no delete result":      func(out map[string]any) { delete(out, "delete") },
		"empty delete result":   func(out map[string]any) { out["delete"] = []any{} },
		"short delete result":   func(out map[string]any) { out["delete"] = []any{0} },
		"failed delete":         func(out map[string]any) { out["delete"] = []any{2, "RTNETLINK answers: Device or resource busy"} },
		"string add code":       func(out map[string]any) { out["add"] = []any{"0", ""} },
		"fractional add code":   func(out map[string]any) { out["add"] = []any{0.5, ""} },
		"numeric add text":      func(out map[string]any) { out["add"] = []any{0, 7} },
		"no add result":         func(out map[string]any) { delete(out, "add") },
		"no missing list":       func(out map[string]any) { delete(out, "missing") },
		"no broken list":        func(out map[string]any) { delete(out, "broken") },
		"non-netem shown qdisc": func(out map[string]any) { out["shown"] = `[{"kind":"noqueue","root":true}]` },
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			netem.editPreflight = edit
			cluster, osd := profileCluster(netem)
			lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
			if err == nil || lease != nil {
				t.Fatalf("got %v, %v", lease, err)
			}
			switch name {
			case "no missing list", "no broken list":
				if classifiedError(err) {
					t.Fatalf("incomplete image observation was classified: %v", err)
				}
			case "failed delete":
			default:
				if !errors.Is(err, ErrNetemImageUnsupported) {
					t.Fatalf("not reported as an unsupported helper: %v", err)
				}
			}
			for _, command := range netem.commands {
				if strings.HasPrefix(command, "tc ") {
					t.Fatalf("ran %q on the target", command)
				}
			}
			if netem.liveHelpers() != 0 || netem.root("osd-0") != nil || len(cluster.faultsOf(faulthook.NetworkProfile)) != 0 {
				t.Fatalf("%d helpers, root %+v, reservations %v", netem.liveHelpers(), netem.root("osd-0"), cluster.faultsOf(faulthook.NetworkProfile))
			}
		})
	}
}

func TestNetworkProfileRestoreUsesOriginalEndpointIdentity(t *testing.T) {
	for _, loseHelper := range []bool{false, true} {
		t.Run(map[bool]string{false: "live helper", true: "replace helper"}[loseHelper], func(t *testing.T) {
			netem := newFakeNetem()
			cluster, osd := profileCluster(netem)
			lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
			if err != nil {
				t.Fatal(err)
			}
			if loseHelper {
				lease.helper.(*fakeNetemHelper).removed = true
			}
			lease.ContainerID, lease.NetworkName, lease.SandboxID = "unrelated", "foreign-network", "another-sandbox"
			lease.Namespace, lease.Interface, lease.InterfaceIndex = "another-namespace", "other", 999
			lease.HelperImageID = "sha256:unverified"
			if status, err := lease.Status(t.Context()); err != nil || !status.Applied || status.Gone || status.Interface != "eth0" {
				t.Fatalf("edited descriptors changed status: %+v, %v", status, err)
			}
			if err := cluster.Terminate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if netem.root("osd-0") != nil || netem.liveHelpers() != 0 || len(cluster.faultsOf(faulthook.NetworkProfile)) != 0 {
				t.Fatal("cluster teardown left the original profile or helper")
			}
		})
	}
}
