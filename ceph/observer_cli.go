package ceph

import (
	"context"
	"encoding/json"
	"fmt"
)

// The observations that only run `ceph` commands through the control container
// (Status, ManagerStatus and DaemonAddresses) are implemented here against the
// narrow cliQuery contract. They take no topology lock and no admission check,
// exactly like the exported methods that delegate to them, and every query goes
// through whatever the caller passes in, so the control container is still
// selected on each call by cephConn.ceph. The contract is deliberately not
// given to observations that need the topology lock, a captured control handle
// with the bootstrap identity, a client container or supervised execution.
//
// The reads of the MGR services and the blocklist below, of the configuration
// in observer_config.go and of the OSD policy in observer_osd.go use the same
// contract, but their exported methods take the topology lock and the liveness
// check first; that acquisition stays on the methods. Internal callers that
// reuse a read (the wait loops and the override families) go through the same
// functions, so there is one command order for each observation. The reads of
// the MGR modules, which combine several native replies under their own rule,
// are in mgr_modules.go.

// cliQuery runs one `ceph` command and returns its standard output. It carries
// the caller's context for cancellation and returns the original error.
type cliQuery func(ctx context.Context, args ...string) ([]byte, error)

func readStatus(ctx context.Context, run cliQuery) (Status, error) {
	var s Status
	data, err := run(ctx, "status", "--format", "json")
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(data, &s); err != nil {
		return s, fmt.Errorf("decode ceph status: %w", err)
	}
	return s, nil
}

func readManagerStatus(ctx context.Context, run cliQuery) (ManagerStatus, error) {
	data, err := run(ctx, "mgr", "dump", "--format", "json")
	if err != nil {
		return ManagerStatus{}, err
	}
	sample, err := decodeManagerMap(data)
	if err != nil {
		return ManagerStatus{}, err
	}
	return sample.status, nil
}

func readDaemonAddresses(ctx context.Context, run cliQuery) (DaemonAddresses, error) {
	var result DaemonAddresses
	mon, err := run(ctx, "mon", "dump", "--format", "json")
	if err != nil {
		return DaemonAddresses{}, fmt.Errorf("read monmap: %w", err)
	}
	mgr, err := run(ctx, "mgr", "dump", "--format", "json")
	if err != nil {
		return DaemonAddresses{}, fmt.Errorf("read mgrmap: %w", err)
	}
	osd, err := run(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return DaemonAddresses{}, fmt.Errorf("read osdmap: %w", err)
	}
	if err := parseMonitorAddresses(mon, &result); err != nil {
		return DaemonAddresses{}, err
	}
	if err := parseManagerAddresses(mgr, &result); err != nil {
		return DaemonAddresses{}, err
	}
	if err := parseOSDAddresses(osd, &result); err != nil {
		return DaemonAddresses{}, err
	}
	return result, nil
}

func readManagerServices(ctx context.Context, run cliQuery) (map[string]string, error) {
	data, err := run(ctx, "mgr", "services", "--format", "json")
	if err != nil {
		return nil, err
	}
	return decodeManagerServices(data)
}

func readBlocklistEntries(ctx context.Context, run cliQuery) ([]BlocklistEntry, error) {
	data, err := run(ctx, "osd", "blocklist", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	return decodeBlocklistEntries(data)
}
