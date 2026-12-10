package kernelclient

import (
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

const (
	sysAdmin     = "CapEff:\t000001ffffffffff\n"
	noSysAdmin   = "CapEff:\t00000000a80425fb\n"
	initialUsers = "         0          0 4294967295\n"
	devtmpfs     = "22 1 0:5 / /dev rw,nosuid shared:2 - devtmpfs udev rw,size=8g\n"
	devTmpfs     = "22 1 0:5 / /dev rw,nosuid - tmpfs tmpfs rw,size=65536k\n"
)

// engine is the part of an engine's /proc and /sys that the probe reads:
// each path is a file with its content, a directory when the content is
// dir, or unreadable when it is unreadable.
type engine map[string]string

const (
	dir        = "\x00dir"
	unreadable = "\x00unreadable"
)

// build writes files under a new root.
func build(t *testing.T, files engine) string {
	t.Helper()
	root := t.TempDir()
	for path, content := range files {
		full := filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		var err error
		switch content {
		case dir, unreadable:
			// A directory where a file is expected cannot be read as one.
			err = os.MkdirAll(full, 0o755)
		default:
			err = os.WriteFile(full, []byte(content), 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// run runs the probe of client under root and parses its output.
func run(t *testing.T, client Client, root string) []Gate {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not available")
	}
	argv := ProbeCommand(client)
	argv[len(argv)-1] = root
	out, err := exec.Command(python, argv[1:]...).Output()
	if err != nil {
		t.Fatalf("probe: %v: %s", err, out)
	}
	parsed, err := Parse(client, out)
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return parsed.Gates
}

// probe runs the probe of client in a root built from files.
func probe(t *testing.T, client Client, files engine) []Gate {
	t.Helper()
	return run(t, client, build(t, files))
}

func gates(states ...string) []Gate {
	var out []Gate
	for i := 0; i < len(states); i += 3 {
		out = append(out, Gate{Key: GateKey(states[i]), State: State(states[i+1]), Cause: Cause(states[i+2])})
	}
	return out
}

// eligible is an engine with both clients registered, built in or as
// modules, seen from a privileged helper that binds the engine's /dev.
func eligible() engine {
	return engine{
		"sys/bus/rbd/add_single_major": "",
		"sys/bus/rbd/add":              "",
		"proc/filesystems":             "nodev\tsysfs\nnodev\ttmpfs\n\text4\nnodev\tceph\n",
		"proc/self/status":             "Name:\tpython3\n" + sysAdmin,
		"proc/self/uid_map":            initialUsers,
		"proc/self/mountinfo":          "21 1 0:20 / / rw - overlay overlay rw\n" + devtmpfs,
	}
}

func with(base engine, changes engine) engine {
	for path, content := range changes {
		if content == "" && path[len(path)-1] == '!' {
			delete(base, path[:len(path)-1])
			continue
		}
		base[path] = content
	}
	return base
}

func TestRBDProbe(t *testing.T) {
	for name, tc := range map[string]struct {
		files engine
		want  []Gate
	}{
		// Registration is read from sysfs alone: a built-in driver, which
		// /proc/modules does not list, is registered all the same.
		"registered": {eligible(), gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "observed", "")},
		"add only": {with(eligible(), engine{"sys/bus/rbd/add_single_major!": ""}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "observed", "")},
		"unregistered": {with(eligible(), engine{"sys/bus/rbd/add_single_major!": "", "sys/bus/rbd/add!": "", "sys/bus/rbd!": "", "sys/bus/nbd": dir}),
			gates("rbd.bus", "unavailable", "absent", "rbd.control", "not-run", "", "rbd.devices", "observed", "", "privileges", "observed", "")},
		// Without a sysfs bus list, a missing RBD bus proves nothing.
		"no sysfs bus list": {with(eligible(), engine{"sys/bus/rbd/add_single_major!": "", "sys/bus/rbd/add!": "", "sys/bus/rbd!": ""}),
			gates("rbd.bus", "unknown", "unreadable", "rbd.control", "not-run", "", "rbd.devices", "observed", "", "privileges", "observed", "")},
		"bus without control": {with(eligible(), engine{"sys/bus/rbd/add_single_major!": "", "sys/bus/rbd/add!": "", "sys/bus/rbd": dir}),
			gates("rbd.bus", "observed", "", "rbd.control", "unknown", "unreadable", "rbd.devices", "observed", "", "privileges", "observed", "")},
		"private /dev": {with(eligible(), engine{"proc/self/mountinfo": devTmpfs}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "unavailable", "not-devtmpfs", "privileges", "observed", "")},
		"unreadable mountinfo": {with(eligible(), engine{"proc/self/mountinfo": unreadable}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "unknown", "unreadable", "privileges", "observed", "")},
		"no /dev mount": {with(eligible(), engine{"proc/self/mountinfo": "21 1 0:20 / / rw - overlay overlay rw\n"}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "unknown", "unreadable", "privileges", "observed", "")},
		"no CAP_SYS_ADMIN": {with(eligible(), engine{"proc/self/status": noSysAdmin}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "unavailable", "no-sys-admin")},
		"rootless": {with(eligible(), engine{"proc/self/uid_map": "0 1000 1\n1 100000 65536\n"}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "unavailable", "user-namespace")},
		"kernel without user namespaces": {with(eligible(), engine{"proc/self/uid_map!": ""}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "observed", "")},
		"unreadable status": {with(eligible(), engine{"proc/self/status": unreadable}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "unknown", "unreadable")},
		"unreadable uid_map": {with(eligible(), engine{"proc/self/uid_map": unreadable}),
			gates("rbd.bus", "observed", "", "rbd.control", "observed", "", "rbd.devices", "observed", "", "privileges", "unknown", "unreadable")},
	} {
		t.Run(name, func(t *testing.T) {
			if got := probe(t, RBD, tc.files); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("gates %+v\nwant  %+v", got, tc.want)
			}
		})
	}
}

// A sysfs bus list that cannot be examined proves no driver missing.
func TestRBDProbeUnreadableBusIsUnknown(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a directory without permissions")
	}
	root := build(t, with(eligible(), engine{"sys/bus/rbd/add_single_major!": "", "sys/bus/rbd/add!": "", "sys/bus/rbd!": "", "sys/bus/nbd": dir}))
	bus := filepath.Join(root, "sys", "bus")
	if err := os.Chmod(bus, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(bus, 0o755) })
	if got := run(t, RBD, root)[:2]; !reflect.DeepEqual(got, gates("rbd.bus", "unknown", "unreadable", "rbd.control", "not-run", "")) {
		t.Fatalf("gates %+v", got)
	}
}

// A control file that the helper may not write, as in a container whose
// sysfs is read-only, refuses the map path.
func TestRBDProbeReadOnlyControl(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes a file without write permission")
	}
	root := build(t, eligible())
	if err := os.Chmod(filepath.Join(root, "sys", "bus", "rbd", "add_single_major"), 0o444); err != nil {
		t.Fatal(err)
	}
	if got := run(t, RBD, root)[1]; got != (Gate{Key: GateRBDControl, State: Unavailable, Cause: CauseReadOnly}) {
		t.Fatalf("control gate %+v", got)
	}
}

func TestCephFSProbe(t *testing.T) {
	for name, tc := range map[string]struct {
		files engine
		want  []Gate
	}{
		"registered": {eligible(), gates("cephfs.filesystem", "observed", "", "privileges", "observed", "")},
		"unregistered": {with(eligible(), engine{"proc/filesystems": "nodev\tsysfs\n\text4\nnodev\tfuse\nnodev\tcephfs-like\n"}),
			gates("cephfs.filesystem", "unavailable", "absent", "privileges", "observed", "")},
		"unreadable": {with(eligible(), engine{"proc/filesystems": unreadable}),
			gates("cephfs.filesystem", "unknown", "unreadable", "privileges", "observed", "")},
		"empty": {with(eligible(), engine{"proc/filesystems": ""}),
			gates("cephfs.filesystem", "unknown", "unreadable", "privileges", "observed", "")},
		"missing": {with(eligible(), engine{"proc/filesystems!": ""}),
			gates("cephfs.filesystem", "unknown", "unreadable", "privileges", "observed", "")},
		"rootless": {with(eligible(), engine{"proc/self/uid_map": "0 1000 1\n"}),
			gates("cephfs.filesystem", "observed", "", "privileges", "unavailable", "user-namespace")},
		"no CAP_SYS_ADMIN": {with(eligible(), engine{"proc/self/status": noSysAdmin}),
			gates("cephfs.filesystem", "observed", "", "privileges", "unavailable", "no-sys-admin")},
	} {
		t.Run(name, func(t *testing.T) {
			if got := probe(t, CephFS, tc.files); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("gates %+v\nwant  %+v", got, tc.want)
			}
		})
	}
}

func TestParseRefusesInconsistentOutput(t *testing.T) {
	for name, tc := range map[string]struct {
		client Client
		data   string
	}{
		"not JSON":            {RBD, "rbd: ok"},
		"other client":        {RBD, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"observed"},{"key":"privileges","state":"observed"}]}`},
		"unknown client":      {"nbd", `{"client":"nbd","gates":[]}`},
		"missing gate":        {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"observed"}]}`},
		"order":               {CephFS, `{"client":"cephfs","gates":[{"key":"privileges","state":"observed"},{"key":"cephfs.filesystem","state":"observed"}]}`},
		"unknown state":       {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"loaded"},{"key":"privileges","state":"observed"}]}`},
		"unavailable no why":  {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"unavailable"},{"key":"privileges","state":"observed"}]}`},
		"foreign cause":       {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"unavailable","cause":"no-sys-admin"},{"key":"privileges","state":"observed"}]}`},
		"unknown as absence":  {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"unknown","cause":"absent"},{"key":"privileges","state":"observed"}]}`},
		"observed with cause": {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"observed","cause":"absent"},{"key":"privileges","state":"observed"}]}`},
		"not-run gate":        {CephFS, `{"client":"cephfs","gates":[{"key":"cephfs.filesystem","state":"not-run"},{"key":"privileges","state":"observed"}]}`},
		"control without bus": {RBD, `{"client":"rbd","gates":[{"key":"rbd.bus","state":"unavailable","cause":"absent"},{"key":"rbd.control","state":"observed"},{"key":"rbd.devices","state":"observed"},{"key":"privileges","state":"observed"}]}`},
		"bus without control": {RBD, `{"client":"rbd","gates":[{"key":"rbd.bus","state":"observed"},{"key":"rbd.control","state":"not-run"},{"key":"rbd.devices","state":"observed"},{"key":"privileges","state":"observed"}]}`},
	} {
		t.Run(name, func(t *testing.T) {
			if probe, err := Parse(tc.client, []byte(tc.data)); err == nil {
				t.Fatalf("accepted %+v", probe)
			}
		})
	}
}

// The probe refuses a client it does not know instead of reporting nothing.
func TestProbeRefusesUnknownClient(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not available")
	}
	argv := ProbeCommand("nbd")
	argv[len(argv)-1] = t.TempDir()
	if out, err := exec.Command(python, argv[1:]...).Output(); err == nil {
		t.Fatalf("probe of an unknown client succeeded: %s", out)
	}
}

// The helper of each client has the configuration of the client container
// that maps or mounts: root, privileged, no network, and for RBD the
// engine's /dev; the CephFS helper does not bind the engine's /dev.
func TestHelperOptions(t *testing.T) {
	for client, binds := range map[Client][]string{RBD: {"/dev:/dev"}, CephFS: nil} {
		var request testcontainers.GenericContainerRequest
		for _, option := range HelperOptions(client) {
			if err := option.Customize(&request); err != nil {
				t.Fatal(err)
			}
		}
		config, host := &container.Config{}, &container.HostConfig{}
		request.ConfigModifier(config)
		request.HostConfigModifier(host)
		if config.User != "0" || !host.Privileged || host.NetworkMode != "none" || !slices.Equal(host.Binds, binds) || !slices.Equal(request.Entrypoint, []string{"sleep"}) {
			t.Errorf("%s: user %q, host %+v, entrypoint %q", client, config.User, host, request.Entrypoint)
		}
	}
}
