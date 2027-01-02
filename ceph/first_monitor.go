package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// bootstrapFirstMonitor starts the first MON as the cluster's embedded
// container and records what it bootstraps: the configuration, the Ceph
// version, the key-type option, the image and the admin keyring. Each
// record is written even with an error, so that a partial cluster reports
// what it got. Run is its only caller, before the cluster is returned.
func (c *Container) bootstrapFirstMonitor(ctx context.Context, opts []testcontainers.ContainerCustomizer) error {
	mon, err := c.runMonitor(ctx, c.settings.essentialImage, uuid.NewString(), opts...)
	if mon != nil {
		c.Container = mon
	}
	if err != nil {
		return withStartupContext(ctx, "", fmt.Errorf("run ceph monitor: %w", err), startupTarget{"mon." + daemonName(0), mon})
	}
	config, err := readFile(ctx, mon, "/etc/ceph/ceph.conf")
	c.bootstrap.recordConfig(config)
	if err != nil {
		return err
	}
	if err := c.recordCephVersion(ctx); err != nil {
		return err
	}
	keyTypeOption, err := detectKeyTypeOption(ctx, mon)
	c.startup.recordKeyTypeOption(keyTypeOption)
	if err != nil {
		return err
	}
	c.startup.recordFirstMonitorImage(containerImageID(ctx, mon))
	keyring, err := readFile(ctx, mon, "/etc/ceph/ceph.client.admin.keyring")
	c.bootstrap.recordKeyring(keyring)
	if err != nil {
		return err
	}
	return nil
}

// runMonitor starts the first MON. It holds c.mu throughout, as every MON
// start does, so that its host-port leases and store record are published
// under the lock that Terminate takes.
func (c *Container) runMonitor(ctx context.Context, image, fsid string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.settings.monitorVolume {
		// The first generation of the store starts the MON.
		gens := c.monitorGenerations("a", func(ports []int) []testcontainers.ContainerCustomizer {
			return c.firstMonitorOptions(fsid, ports, opts)
		}, firstMonitorReady)
		gens.probeLease = true
		mon, err := c.startMonitorStore(ctx, "a", image, gens)
		if err != nil {
			_, err = withBootstrapRefusal(ctx, "mon.a", mon, err)
			return mon, err
		}
		if c.settings.hostNetwork {
			// As below: validate the environment before MGR/OSD creation.
			return mon, verifyHostMonitor(ctx, c.settings.publicAddress, c.monStores.Store("a").Endpoint.Ports[0])
		}
		return mon, nil
	}
	create := func(ctx context.Context, ports []int) (testcontainers.Container, error) {
		return runContainer(ctx, image, append(c.firstMonitorOptions(fsid, ports, opts), c.startup.ownedLabel())...)
	}
	return c.startMonitorRetryingPorts(ctx, monitorPortStart{
		host: c.settings.hostNetwork,
		attempt: func(ctx context.Context) (testcontainers.Container, bool, error) {
			// A failed bootstrap can persist its lost port in store.db.
			if err := c.prepareMonitorCapacity(ctx, "a"); err != nil {
				return nil, false, err
			}

			if !c.settings.hostNetwork {
				mon, err := create(ctx, nil)
				if err != nil {
					_, err = withBootstrapRefusal(ctx, "mon.a", mon, err)
				}
				return mon, false, err
			}
			mon, ports, started, err := c.startOnLeasedPorts(ctx, true, image, c.settings.publicAddress, create)
			if !started {
				return mon, false, err
			}
			if err == nil {
				// Validate the environment before MGR/OSD creation. A probe
				// failure is not a port conflict, so it is not retried.
				return mon, false, verifyHostMonitor(ctx, c.settings.publicAddress, ports[0])
			}
			// A refused bootstrap is not a lost port race and is not retried.
			refused, err := withBootstrapRefusal(ctx, "mon.a", mon, err)
			return mon, !refused, err
		},
		discard: terminateLostPortsMonitor,
	})
}

// firstMonitorReady is the ready check of the first MON.
var firstMonitorReady = []string{"ceph", "--connect-timeout", "5", "status", "--format", "json"}

// firstMonitorOptions is the container recipe of the first MON: mon.sh with
// the bootstrap environment, its ready wait, the run directory, and either the
// reserved host ports (created, not started) or the kept bridge address, then
// the caller's options, the Messenger mode and the user configuration. ports is
// nil on a bridge. The caller holds Container.mu.
func (c *Container) firstMonitorOptions(fsid string, ports []int, opts []testcontainers.ContainerCustomizer) []testcontainers.ContainerCustomizer {
	moduleOpts := []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("/bin/sh", "/tc/mon.sh"),
		testcontainers.WithCmd(),
		testcontainers.WithEnv(c.monitorEnvironment(fsid)),
		testcontainers.WithFiles(scriptFile("mon")),
		clusterutil.WaitReady(c.settings.startupTimeout, wait.ForExec(firstMonitorReady)),
	}
	moduleOpts = append(moduleOpts, c.boundedStores.mount("mon.a", "/var/lib/ceph/mon/ceph-a")...)
	moduleOpts = append(moduleOpts, c.runDir.mounts()...)
	if ports == nil {
		moduleOpts = append(moduleOpts, testcontainers.WithExposedPorts(c.settings.monitorExposedPorts()...), network.WithNetwork([]string{"ceph-mon"}, c.nets.public),
			c.nets.keepMonitorAddress(c.nets.public.Name, "a"))
	} else {
		monEnv := c.settings.monitorPortEnvironment(ports)
		monEnv["CEPH_PUBLIC_ADDRESS"] = c.settings.publicAddress
		moduleOpts = append(moduleOpts, testcontainers.WithEnv(monEnv))
	}
	moduleOpts = append(moduleOpts, opts...)
	if env := c.settings.messengerEnvironment(); env != nil {
		moduleOpts = append(moduleOpts, testcontainers.WithEnv(env))
	}
	if len(c.settings.userConfig) > 0 {
		moduleOpts = append(moduleOpts, testcontainers.WithFiles(textFile(userConfigPath, renderUserConfig(c.settings.userConfig), 0o644)))
	}
	moduleOpts = append(moduleOpts, c.clockFiles("a", false)...)
	if ports != nil {
		// Last, because the options above, also the caller's, must not bring
		// back bridge networking or published ports.
		moduleOpts = append(moduleOpts, hostContainerCustomizer(c.settings.publicAddress), testcontainers.WithNoStart())
	}
	return append(moduleOpts, c.quorumMember("mon.a"))
}

// monitorEnvironment returns the mon.sh variables of the first MON:
// bootstrap settings, address family, networks and Cephx. Run adds the
// Messenger mode's variables after the caller's options.
func (c *Container) monitorEnvironment(fsid string) map[string]string {
	env := map[string]string{
		"CEPH_FSID": fsid, "CEPH_OSD_BLOCK_SIZE": strconv.FormatInt(c.settings.blockSize, 10),
		"CEPH_OSD_OBJECTSTORE": string(c.settings.objectStore()),
		"CEPH_POOL_SIZE":       strconv.Itoa(c.settings.poolReplicas), "CEPH_POOL_MIN_SIZE": strconv.Itoa(c.settings.poolMinSize),
		"CEPH_PUBLIC_NETWORK": c.nets.publicSubnet, "CEPH_CLUSTER_NETWORK": c.nets.clusterSubnet,
		addressFamilyEnvironment: c.settings.addressFamily.String(),
	}
	maps.Copy(env, c.settings.auth.environment())
	return env
}

// detectKeyTypeOption reports whether ctr's ceph-authtool accepts --key-type.
// Its usage text lists the option when it does.
func detectKeyTypeOption(ctx context.Context, ctr testcontainers.Container) (bool, error) {
	code, reader, err := ctr.Exec(ctx, []string{"ceph-authtool", "--help"}, tcexec.Multiplexed())
	if err != nil {
		return false, fmt.Errorf("inspect ceph-authtool options: %w", classifyDispatched(ctx, err))
	}
	usage, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return false, fmt.Errorf("inspect ceph-authtool options: %w", classifyDispatched(ctx, err))
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if code == 126 || code == 127 {
		return false, &OperationError{Kind: ErrImageCapability, Capability: "ceph-authtool",
			Err: errors.New("inspect ceph-authtool options: the container cannot run ceph-authtool: it is missing or not executable")}
	}
	text := strings.TrimSpace(string(usage))
	if code != 0 && code != 1 || !strings.HasPrefix(text, "usage: ceph-authtool ") {
		if code != 0 {
			return false, fmt.Errorf("inspect ceph-authtool options: %w", nativeFailure("ceph-authtool", code, nil, nil))
		}
		return false, errors.New("inspect ceph-authtool options: missing usage text")
	}
	return strings.Contains(text, "--key-type"), nil
}

// containerImageID returns the ID of the image that ctr runs, or "" when it
// cannot be read; it only details errors.
func containerImageID(ctx context.Context, ctr testcontainers.Container) string {
	inspect, err := ctr.Inspect(ctx)
	if err != nil || inspect == nil {
		return ""
	}
	return inspect.Image
}

// bootstrapRefused is what a bootstrap script printed before it refused to
// start, in lines "tc-ceph: KIND: REASON": an "unsupported" Cephx cipher that
// the image's tools cannot generate, an "image" without a tool that the
// bootstrap needs or that cannot load the clock interposer, or an
// "environment" without an address of the requested family.
type bootstrapRefused struct {
	kind    error
	reasons []string
}

// with returns the refusal of daemon with the error of its start. A start
// that ctx ended keeps the reasons but no category.
func (r *bootstrapRefused) with(ctx context.Context, daemon string, err error) error {
	text := fmt.Errorf("%s: %w", strings.Join(r.reasons, "; "), err)
	if r.kind == nil || ctx.Err() != nil {
		return text
	}
	return &OperationError{Kind: r.kind, Target: daemon, Err: text}
}

// withBootstrapRefusal returns err with the refusal that the bootstrap script
// of ctr, the container of daemon (mon.a, osd.1), printed and whether it
// printed one; without one err is unchanged.
func withBootstrapRefusal(ctx context.Context, daemon string, ctr testcontainers.Container, err error) (bool, error) {
	if refusal := bootstrapRefusal(ctx, ctr); refusal != nil {
		return true, refusal.with(ctx, daemon, err)
	}
	return false, err
}

// bootstrapRefusal returns the refusal that ctr's bootstrap script printed,
// or nil when it printed none.
func bootstrapRefusal(ctx context.Context, ctr testcontainers.Container) *bootstrapRefused {
	if ctr == nil {
		return nil
	}
	logCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	reader, err := ctr.Logs(logCtx)
	if err != nil {
		return nil
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return nil
	}
	return parseBootstrapRefusal(data)
}

// parseBootstrapRefusal reads the refusal lines of a bootstrap script's log.
func parseBootstrapRefusal(data []byte) *bootstrapRefused {
	refused := &bootstrapRefused{}
	kinds := map[string]error{"unsupported": ErrUnsupported, "image": ErrImageCapability, "environment": ErrEnvironmentUnavailable}
	for _, line := range strings.Split(string(data), "\n") {
		_, reason, ok := strings.Cut(line, "tc-ceph: ")
		if !ok {
			continue
		}
		name, text, tagged := strings.Cut(strings.TrimSpace(reason), ": ")
		kind, known := kinds[name]
		if !tagged || !known {
			kind, text = nil, strings.TrimSpace(reason)
		}
		// Lines of different kinds leave the refusal unclassified.
		if len(refused.reasons) == 0 {
			refused.kind = kind
		} else if refused.kind != kind {
			refused.kind = nil
		}
		refused.reasons = append(refused.reasons, text)
	}
	if len(refused.reasons) == 0 {
		return nil
	}
	return refused
}
