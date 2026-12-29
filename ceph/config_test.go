package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestConfigurationRejectsMalformedDuplicateDump(t *testing.T) {
	for _, raw := range []string{"null", `[{"section":"osd","name":"debug_osd","value":"2"},{"section":"osd","name":"debug_osd","value":"3"}]`, `[{"section":"osd","mask":{},"name":"debug_osd"}]`} {
		c := &Container{Container: &configDumpFixture{raw: raw}, settings: options{startupTimeout: time.Second}}
		if _, err := readConfiguration(t.Context(), c.conn().ceph); err == nil {
			t.Fatal("invalid configuration dump accepted")
		}
	}
}

// configDumpFixture answers every command with raw as the output of config
// dump. The override tests of the configuration database live in package
// override.
type configDumpFixture struct {
	testcontainers.Container
	raw string
}

func (ctr *configDumpFixture) Exec(_ context.Context, _ []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	binary.BigEndian.PutUint32(header[4:], uint32(len(ctr.raw)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.WriteString(ctr.raw)
	return 0, &stream, nil
}

// TestConfigNameKeepsLocalizedMGRIdentity covers the three parts of a
// configuration name: an option name and the module and option of an MGR
// module path take underscores for hyphens, while the manager of a localized
// module option is a daemon name that is kept exactly.
func TestConfigNameKeepsLocalizedMGRIdentity(t *testing.T) {
	for _, id := range []string{"node-a", "node_a", "node.a", "NodeA", "7", "a"} {
		name := "mgr/dashboard/" + id + "/ssl_server_port"
		if err := validateDaemonName("MGR", id); err != nil {
			t.Fatalf("%s is not an MGR name: %v", id, err)
		}
		setting, err := normalizeConfigSetting(ConfigSetting{Section: "mgr", Name: name, Value: "8443"})
		if err != nil || setting.Name != name {
			t.Fatalf("%s normalized to %q: %v", name, setting.Name, err)
		}
		dump := fmt.Sprintf(`[{"section":"mgr","mask":"","name":%q,"value":"8443"},{"section":"osd","mask":"","name":"osd_max_backfills","value":"3"}]`, name)
		entries, err := decodeConfiguration([]byte(dump))
		if err != nil || len(entries) != 2 || entries[0].Name != name {
			t.Fatalf("dump with %s: %+v %v", name, entries, err)
		}
	}
	hyphen, _ := normalizeConfigSetting(ConfigSetting{Section: "mgr", Name: "mgr/dashboard/node-a/ssl_server_port"})
	underscore, _ := normalizeConfigSetting(ConfigSetting{Section: "mgr", Name: "mgr/dashboard/node_a/ssl_server_port"})
	if configOverrideKey(hyphen) == configOverrideKey(underscore) {
		t.Fatal("node-a and node_a share one override key")
	}
	if _, err := decodeConfiguration([]byte(`[{"section":"mgr","mask":"","name":"mgr/dashboard/node-a/ssl_server_port","value":"1"},{"section":"mgr","mask":"","name":"mgr/dashboard/node_a/ssl_server_port","value":"2"}]`)); err != nil {
		t.Fatalf("distinct managers' entries refused as duplicates: %v", err)
	}
	for name, want := range map[string]string{
		"osd-max-backfills":                    "osd_max_backfills",
		"mgr/pg-autoscaler/sleep-interval":     "mgr/pg_autoscaler/sleep_interval",
		"mgr/dashboard/node-a/ssl-server-port": "mgr/dashboard/node-a/ssl_server_port",
		"mgr/volumes/max_concurrent_clones":    "mgr/volumes/max_concurrent_clones",
	} {
		setting, err := normalizeConfigSetting(ConfigSetting{Section: "mgr", Name: name})
		if err != nil || setting.Name != want {
			t.Fatalf("%s normalized to %q, want %q: %v", name, setting.Name, want, err)
		}
	}
	for _, name := range []string{
		"Debug_ms", "osd max backfills", "mgr/Dashboard/node-a/ssl_server_port", "mgr/dashboard/node-a/SSL_port",
		"mgr/dashboard/-a/ssl_server_port", "mgr/dashboard/node a/ssl_server_port", "mgr/dashboard//ssl_server_port",
		"mgr/dashboard/" + strings.Repeat("n", maxDaemonNameBytes+1) + "/ssl_server_port", "mgr/dashboard/node.a/x/ssl_server_port",
	} {
		if _, err := normalizeConfigSetting(ConfigSetting{Section: "mgr", Name: name}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("%q accepted: %v", name, err)
		}
	}
	// Stored paths still reject malformed components: hyphenated option
	// spelling and an invalid manager name are not native entries.
	for _, name := range []string{"osd-max-backfills", "mgr/dashboard/node a/ssl_server_port"} {
		if _, err := decodeConfiguration([]byte(fmt.Sprintf(`[{"section":"osd","mask":"","name":%q,"value":"3"}]`, name))); err == nil {
			t.Fatalf("stored %q accepted", name)
		}
	}
}

// decodeConfiguration checks a JSON dump whose names are already exact.
func decodeConfiguration(data []byte) ([]ConfigEntry, error) {
	entries, err := decodeConfigRows(data)
	if err != nil {
		return nil, err
	}
	return entries, validateConfigEntries(entries)
}

func TestConfigurationChecksManagerRowsAgainstPlainDump(t *testing.T) {
	const base = "mgr/dashboard/ssl_server_port"
	const localized = "mgr/dashboard/Node-a/ssl_server_port"
	const dump = `[{"section":"mgr","mask":"class:ssd","name":"` + base + `","level":"advanced","value":" PRIVATE\nvalue  ","can_update_at_runtime":true}]`
	const header = "WHO  MASK       LEVEL     OPTION                                VALUE             RO\n"
	const row = "mgr  class:ssd  advanced  mgr/dashboard/Node-a/ssl_server_port  " + " PRIVATE\nvalue  " + "    \n"
	read := func(json, plain string) ([]ConfigEntry, error) {
		cli := &fakeCLI{replies: map[string][]byte{
			configDumpCmd: []byte(json), "config dump --format plain": []byte(plain),
		}}
		return readConfiguration(t.Context(), cli.run)
	}
	want := ConfigEntry{Section: "mgr", Mask: "class:ssd", Name: localized, Value: " PRIVATE\nvalue  ", Level: "advanced", CanUpdateAtRuntime: true}
	got, err := read(dump, header+row)
	if err != nil || len(got) != 1 || got[0] != want {
		t.Fatalf("lost exact stored option: %v", err)
	}
	for name, plain := range map[string]string{
		"missing": header, "extra": header + row + row, "truncated": header + row[:18],
		"header":   strings.Replace(header, "MASK", "NAME", 1) + row,
		"section":  header + strings.Replace(row, "mgr ", "osd ", 1),
		"mask":     header + strings.Replace(row, "class:ssd", "class:hdd", 1),
		"level":    header + strings.Replace(row, "advanced", "basic   ", 1),
		"option":   header + strings.Replace(row, "ssl_server_port", "ssl_server_addr", 1),
		"manager":  header + strings.Replace(row, "Node-a", "Node a", 1),
		"value":    header + strings.Replace(row, "PRIVATE", "CHANGED", 1),
		"readonly": header + strings.TrimSuffix(row, "  \n") + "* \n",
	} {
		t.Run(name, func(t *testing.T) {
			if entries, err := read(dump, plain); err == nil || entries != nil || strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("mismatched rows accepted or disclosed")
			}
		})
	}
}
