package ceph

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
)

// featureClient starts and returns the cluster's feature client: the
// container of the client image that runs the commands the essential image
// lacks. It owns the feature-client state (Container.toolkit, see
// featureClientState), bound once by its constructor, and binds it to what
// the startup reads: the native-command state, the settings, the command
// transport, the recipe of an admin CLI container and the cluster facts. Its
// startup lock is taken after Container.mu where a caller holds both; see
// featureClientState.
type featureClient struct {
	toolkit  *featureClientState
	native   *nativeCommands
	settings options
	conn     cephConn
	// adminCLIOptions is the recipe of a container that runs the admin CLI.
	adminCLIOptions func(member string) []testcontainers.ContainerCustomizer
	facts           func() ClusterFacts
	// run starts the container. Tests replace it.
	//
	//testdouble:wired-operation
	run func(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)
}

// featureClient returns the feature client of the cluster. A nil cluster
// returns one whose startedContainer reports the cluster unavailable.
func (c *Container) featureClient() featureClient {
	if c == nil {
		return featureClient{}
	}
	return featureClient{
		toolkit: &c.toolkit, native: &c.native, settings: c.settings,
		conn: c.conn(), adminCLIOptions: c.adminCLIOptions, facts: c.staticFacts,
		run: runContainer,
	}
}

// startedContainer returns the feature client, starting it on first use. It
// uses its own mutex: service callers can already hold the topology mutex.
func (f featureClient) startedContainer(ctx context.Context) (testcontainers.Container, error) {
	if f.facts == nil {
		return nil, invalid(fmt.Errorf("ceph cluster is unavailable"))
	}
	images := f.facts().Images
	if images.Client == images.Essential {
		return f.conn.controlContainer(ctx)
	}
	if images.Client == "" {
		return nil, invalidRequest("client image is required for this operation")
	}
	if err := f.toolkit.lock(ctx); err != nil {
		return nil, err
	}
	defer f.toolkit.unlock()
	if f.native.calls.isClosed() {
		return nil, errClusterTerminated
	}
	if f.toolkit.startupReady() {
		return f.toolkit.current(), nil
	}
	ctx, cancel := context.WithTimeout(ctx, f.settings.startupTimeout)
	if !f.native.calls.beginClientStartup(cancel) {
		cancel()
		return nil, errClusterTerminated
	}
	defer func() { f.native.calls.endClientStartup(); cancel() }()
	if partial := f.toolkit.current(); partial != nil {
		if err := partial.Terminate(ctx); !onlyMissingHostResource(err) {
			return nil, classifyDocker(ctx, fmt.Errorf("remove partial client before retry: %w", err))
		}
		f.toolkit.clear()
	}
	ctr, err := f.run(ctx, images.Client, f.adminCLIOptions("client")...)
	f.toolkit.publish(ctr)
	if err == nil && ctr != nil {
		output, versionErr := command(ctx, ctr, "ceph", "--version")
		if versionErr != nil {
			err = versionErr
		} else {
			version, parseErr := parseCephVersion(string(output))
			if parseErr != nil {
				err = parseErr
			} else if version != f.facts().CephVersion { // Unchanged: daemons with DaemonOptions.WithImage do not take part.
				err = fmt.Errorf("client Ceph release %s differs from core %s", version, f.facts().CephVersion)
			}
		}
	}
	if f.native.calls.isClosed() {
		err = errClusterTerminated
	}
	if err == nil && ctr == nil {
		err = fmt.Errorf("client startup returned no container")
	}
	f.toolkit.markReady(err == nil && ctr != nil)
	return ctr, err
}

// radosLookup binds a RADOS query lookup to the feature client. Each call
// selects the client container again.
func (f featureClient) radosLookup() radosClientLookup {
	return func(ctx context.Context) (radosQuery, error) {
		client, err := f.startedContainer(ctx)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, args ...string) ([]byte, error) {
			return command(ctx, client, args...)
		}, nil
	}
}
