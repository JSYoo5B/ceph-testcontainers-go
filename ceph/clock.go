package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clockimage"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
)

// The clock helper's files (contract 1 of the clock extension of
// ceph-testcontainers-images) and where an armed MON container holds them.
// mon.sh and mon-join.sh read the two container paths in their mon-clock
// block.
const (
	clockInterposerPath = "/tc/clock/libfaketime.so.1"
	clockOffsetPath     = "/tc/clock/offset"
)

// clockField names one setting of ClockConfig.
type clockField uint8

const (
	clockHelperImage clockField = 1 << iota
	clockMonitors
)

// ClockConfig arms MONs for per-daemon wall-clock offsets, which
// fault.ApplyClockOffset applies. It is a plain value with chainable,
// value-returning methods; pass it to Run through WithClockConfig. The zero
// value arms nothing and starts every daemon unchanged.
//
//	clock := ceph.ClockConfig{}.WithHelperImage(fault.ClockHelperImage).WithMonitors("a", "b", "c")
//	const image = "quay.io/ceph/ceph:v20.2.6"
//	c, err := ceph.Run(ctx, image,
//		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3)), ceph.WithClockConfig(clock))
//
// An armed MON container receives the helper's libfaketime interposer and a
// timestamp file at +0 that the cluster owns, both copied in before the
// container starts. Its startup script preloads them into the final exec of
// ceph-mon only, with FAKETIME_DONT_FAKE_MONOTONIC=1 and a cache duration of
// one second: --mkfs, the key and map tools before it and every command
// executed in the container later run without the interposer, and
// CLOCK_MONOTONIC is not faked. An interposer cannot be attached to a running
// process, so a MON must be armed when its container is created. The
// interposer covers the public clock_gettime and related libc calls only; a
// clock read through the libc syscall() function, the vDSO symbol or a raw
// system call bypasses it, and the host clock is never changed.
//
// The MON image's C library must load the interposer. fault.ClockHelperImage
// needs glibc 2.34, which Quincy 17.2.0 to 17.2.7 and Reef 18.2.0 to
// 18.2.2 do not have. There an armed MON refuses to start its daemon
// with an error matching ErrImageCapability.
type ClockConfig struct {
	helperImage string
	monitors    []string
	set         clockField
}

// WithHelperImage selects the clock helper: fault.ClockHelperImage, or another
// image that meets contract 1 of the clock extension. Run pulls it, copies the
// interposer and its build manifest out of it without starting it, and
// refuses it before any daemon starts unless the manifest describes the
// libfaketime default build (no INTERCEPT_SYSCALL, no extra compile flags),
// its hash matches the interposer, and the interposer is a 64-bit
// little-endian shared object for the manifest's architecture that does not
// export syscall. The intercept-syscall build hangs every process that loads
// tcmalloc, which every Ceph daemon does. ClusterFacts.ClockInterposer records
// the accepted identity. The helper is never selected implicitly.
//
//purpose:construction
func (c ClockConfig) WithHelperImage(image string) ClockConfig {
	c.helperImage = image
	c.set |= clockHelperImage
	return c
}

// WithMonitors arms the initial MONs of these names (a, b, c, ... up to
// ClusterConfig.WithMonitorCount). It needs WithHelperImage. A MON that
// AddMonitor adds later is armed with DaemonOptions.WithClockInstrumentation.
// An armed MON stays armed for its lifetime: Stop and Start keep its container
// and its timestamp file, and MonitorContainer.Replace arms the replacement.
//
//purpose:construction
func (c ClockConfig) WithMonitors(names ...string) ClockConfig {
	c.monitors = slices.Clone(names)
	c.set |= clockMonitors
	return c
}

// WithClockConfig carries a ClockConfig to Run. Run refuses a field that two
// WithClockConfig options both set. Like every Option it changes the cluster
// settings only and never reaches a container request.
//
//purpose:construction
func WithClockConfig(clock ClockConfig) Option {
	return func(o *options) error { return clock.apply(o) }
}

// apply validates every field c sets and then merges them into the cluster
// settings, so that a refused value writes nothing.
func (c ClockConfig) apply(o *options) error {
	if err := c.validate(o.clock); err != nil {
		return err
	}
	if c.set&clockHelperImage != 0 {
		o.clock.helperImage = c.helperImage
	}
	if c.set&clockMonitors != 0 {
		o.clock.monitors = slices.Clone(c.monitors)
	}
	o.clock.set |= c.set
	return nil
}

// validate checks the fields c sets on their own and against held, the
// ClockConfig fields already set. It changes nothing.
func (c ClockConfig) validate(held ClockConfig) error {
	if clash := c.set & held.set; clash != 0 {
		name := "helper image"
		if clash&clockMonitors != 0 {
			name = "monitors"
		}
		return fmt.Errorf("clock %s set by more than one WithClockConfig", name)
	}
	if c.set&clockHelperImage != 0 {
		if err := clusterutil.ValidateImageReference(c.helperImage); err != nil {
			return fmt.Errorf("clock helper image: %w", err)
		}
	}
	if c.set&clockMonitors != 0 {
		if len(c.monitors) == 0 {
			return errors.New("ClockConfig.WithMonitors needs at least one MON name")
		}
		for i, name := range c.monitors {
			if slices.Contains(c.monitors[:i], name) {
				return fmt.Errorf("ClockConfig.WithMonitors names MON %q twice", name)
			}
		}
	}
	return nil
}

// validateClock checks the clock settings against the assembled settings,
// before anything is created.
func validateClock(settings options) error {
	clock := settings.clock
	if clock.set&clockMonitors != 0 && clock.set&clockHelperImage == 0 {
		return errors.New("ClockConfig.WithMonitors needs ClockConfig.WithHelperImage: the clock helper is never selected implicitly")
	}
	for _, name := range clock.monitors {
		if !slices.Contains(initialMonitorNames(settings.monitors), name) {
			return fmt.Errorf("ClockConfig.WithMonitors names MON %q, which is not one of the %d initial MONs %v", name, settings.monitors, initialMonitorNames(settings.monitors))
		}
	}
	return nil
}

// initialMonitorNames are the names Run gives its initial MONs.
func initialMonitorNames(count int) []string {
	names := make([]string, 0, count)
	for i := range count {
		names = append(names, daemonName(i))
	}
	return names
}

// ClockInterposer is the identity of the clock interposer that a cluster
// copies into its armed MONs, read from the helper's build manifest and the
// interposer itself. The zero value means the cluster has no clock helper.
type ClockInterposer struct {
	// HelperImage is the reference given to ClockConfig.WithHelperImage.
	HelperImage string
	// SourceRepository, SourceTag, SourceCommit and SourceTree identify the
	// libfaketime source the helper built.
	SourceRepository, SourceTag, SourceCommit, SourceTree string
	// Compiler and Libc are the helper's build toolchain.
	Compiler, Libc string
	// Architecture is the machine the interposer is built for (x86_64 or
	// aarch64).
	Architecture string
	// SHA256 is the hash of the interposer, checked against the manifest.
	SHA256 string
	// Build is the libfaketime build, always "default".
	Build string
}

// admitClockInterposer uses the image preflight's admission rule before
// fixture startup copies any interposer into a daemon.
func admitClockInterposer(image string, manifestData, interposer []byte) (ClockInterposer, error) {
	identity, err := clockimage.Validate(image, manifestData, interposer)
	if err != nil {
		return ClockInterposer{}, classify(ErrImageCapability, err)
	}
	return ClockInterposer(identity), nil
}

// clockHelperRequest creates, but never starts, the helper labelled for its cluster.
func clockHelperRequest(owner string) []testcontainers.ContainerCustomizer {
	return append(clockimage.Options(), testcontainers.WithLabels(map[string]string{clusterOwnerLabel: owner}))
}

var errClockHelperRemoval = errors.New("remove clock helper container")

// clockHelperFiles copies the interposer and manifest with the same bounded
// reads as image preflight, then removes the created helper.
//
//testdouble:dependency-port
var clockHelperFiles = func(ctx context.Context, image, owner string) (manifest, interposer []byte, err error) {
	ctr, err := runContainer(ctx, image, clockHelperRequest(owner)...)
	if ctr != nil {
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if terminateErr := ctr.Terminate(cleanupCtx); terminateErr != nil {
				err = errors.Join(err, fmt.Errorf("%w: %w", errClockHelperRemoval, terminateErr))
			}
		}()
	}
	if err != nil {
		return nil, nil, classifyDocker(ctx, fmt.Errorf("create clock helper container from %s: %w", image, err))
	}
	manifest, interposer, err = clockimage.ReadFiles(ctx, ctr)
	if errors.Is(err, clockimage.ErrCapability) {
		err = classify(ErrImageCapability, err)
	} else if err != nil {
		err = classifyDocker(ctx, err)
	}
	return manifest, interposer, err
}

// clockState is the clock instrumentation of a cluster: the admitted
// interposer, recorded by Run before any daemon starts, and the names of the
// armed MONs, guarded by c.mu.
type clockState struct {
	identity   ClockInterposer
	interposer []byte
	armed      map[string]bool
}

// loadClockInterposer admits the helper of settings, when it names one,
// before Run creates anything else; owner is the ID that labels the
// cluster's containers. Only MON a is armed here, because Run creates it
// without AddMonitor; the other initial MONs are armed by AddMonitor through
// clockDaemonOption, like any MON it adds.
func loadClockInterposer(ctx context.Context, settings options, owner string) (clockState, error) {
	state := clockState{armed: map[string]bool{}}
	if settings.clock.set&clockHelperImage == 0 {
		return state, nil
	}
	manifest, interposer, err := clockHelperFiles(ctx, settings.clock.helperImage, owner)
	if err != nil {
		return clockState{}, err
	}
	state.identity, err = admitClockInterposer(settings.clock.helperImage, manifest, interposer)
	if err != nil {
		return clockState{}, err
	}
	state.interposer = interposer
	if slices.Contains(settings.clock.monitors, "a") {
		state.armed["a"] = true
	}
	return state, nil
}

// clockArmed reports whether MON name is armed. The caller holds c.mu or
// runs before the cluster is shared.
func (c *Container) clockArmed(name string) bool { return c.clock.armed[name] }

// checkClockArming refuses WithClockInstrumentation on a cluster without an
// admitted interposer. It changes nothing, so it runs before any work.
func (c *Container) checkClockArming(daemon DaemonOptions) error {
	if daemon.clock && c.clock.interposer == nil {
		return invalidRequest("DaemonOptions.WithClockInstrumentation needs ClockConfig.WithHelperImage on the cluster")
	}
	return nil
}

// recordClockArming records that MON name is armed once the cluster owns a
// MON, or a new container of one, that was created armed. An operation that
// fails before that leaves the name as it was. The caller holds c.mu and has
// passed checkClockArming.
func (c *Container) recordClockArming(name string) { c.clock.armed[name] = true }

// disarmClock forgets MON name after its removal, so that a later MON of the
// same name is armed only when asked. The caller holds c.mu.
func (c *Container) disarmClock(name string) { delete(c.clock.armed, name) }

// clockFiles copies the interposer and the owned timestamp file at +0 into
// the container of MON name when the name is armed or this operation asks
// for it (requested).
func (c *Container) clockFiles(name string, requested bool) []testcontainers.ContainerCustomizer {
	if !requested && !c.clockArmed(name) {
		return nil
	}
	return []testcontainers.ContainerCustomizer{testcontainers.WithFiles(
		textFile(clockInterposerPath, c.clock.interposer, 0o644),
		textFile(clockOffsetPath, []byte("+0\n"), 0o644))}
}

// clockTarget resolves container id to an owned MON. The caller holds c.mu.
func (c *Container) clockTarget(id string) (daemon string, armed, owned bool) {
	for _, mon := range c.monitorTopology().monitorsLocked() {
		if mon.Container != nil && mon.GetContainerID() == id {
			return "mon." + mon.DaemonName, c.clockArmed(mon.DaemonName), true
		}
	}
	return "", false, false
}

// clockDaemonOption returns the DaemonOptions of initial MON name.
func (o options) clockDaemonOption(name string) []DaemonOptions {
	if slices.Contains(o.clock.monitors, name) {
		return []DaemonOptions{DaemonOptions{}.WithClockInstrumentation()}
	}
	return nil
}

// WithClockInstrumentation arms the one new MON for clock offsets, as
// ClockConfig.WithMonitors does for the initial MONs; see ClockConfig. The
// cluster needs ClockConfig.WithHelperImage. Only AddMonitor and
// MonitorContainer.Replace accept it: an interposer reaches only MON daemons,
// the one kind with native evidence for it. A refusal matches
// ErrInvalidRequest and happens before anything is created.
//
//purpose:construction
func (o DaemonOptions) WithClockInstrumentation() DaemonOptions {
	o.clock = true
	return o
}

// clockOnlyForMonitors refuses clock instrumentation of another daemon kind.
func clockOnlyForMonitors(daemon DaemonOptions, operation string) error {
	if daemon.clock {
		return invalidRequest("%s: DaemonOptions.WithClockInstrumentation arms MONs only", operation)
	}
	return nil
}
