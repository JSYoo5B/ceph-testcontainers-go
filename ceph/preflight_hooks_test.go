package ceph

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// ceph/preflight's host address is NetworkConfig.WithHostAddress's: the
// hook accepts exactly the addresses that the option accepts.
func TestPreflightHostAddressIsTheOptionRule(t *testing.T) {
	for _, address := range []string{"127.0.0.1", "192.0.2.10", "", "0.0.0.0", "255.255.255.255", "224.0.0.1", "::1", "fd00::1", "localhost", "010.0.0.1"} {
		optionErr := NetworkConfig{}.WithHostAddress(address).apply(&options{})
		got, hookErr := preflightHooks{}.HostAddress(address)
		if (optionErr == nil) != (hookErr == nil) {
			t.Errorf("%q: option %v, hook %v", address, optionErr, hookErr)
		}
		if hookErr == nil {
			o := &options{}
			if err := (NetworkConfig{}.WithHostAddress(address)).apply(o); err != nil || o.publicAddress != got {
				t.Errorf("%q: option address %q, hook %q", address, o.publicAddress, got)
			}
		}
	}
}

// The address rule that ceph/preflight runs is the mon-address block of the
// MON bootstrap scripts, and its refusal is classified as the first MON's.
func TestPreflightAddressRuleIsTheBootstrapRule(t *testing.T) {
	argv, err := preflightHooks{}.AddressArgv("ipv6")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"mon", "mon-join"} {
		data, err := scripts.ReadFile("internal/scripts/" + name + ".sh")
		if err != nil {
			t.Fatal(err)
		}
		_, rest, _ := strings.Cut(string(data), "# BEGIN mon-address")
		block, _, _ := strings.Cut(rest, "# END mon-address")
		if !strings.HasPrefix(argv[2], block) {
			t.Errorf("the preflight rule is not the mon-address block of %s.sh", name)
		}
	}
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	for name, tc := range map[string]struct {
		addresses string
		stdout    string
		refusal   error
	}{
		"global IPv6":     {"172.18.0.2 fd00:9::2", "fd00:9::2", nil},
		"link-local only": {"172.18.0.2 fe80::42:acff:fe12:2", "", ErrEnvironmentUnavailable},
		"IPv4 only":       {"172.18.0.2", "", ErrEnvironmentUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			bin := t.TempDir()
			if err := os.WriteFile(filepath.Join(bin, "hostname"), []byte("#!/bin/sh\necho '"+tc.addresses+"'\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), argv[0], argv[1:]...)
			cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
			var stdout, stderr strings.Builder
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			runErr := cmd.Run()
			if strings.TrimSpace(stdout.String()) != tc.stdout {
				t.Fatalf("stdout %q, stderr %q, err %v", stdout.String(), stderr.String(), runErr)
			}
			kind, refused := preflightHooks{}.BootstrapRefusal([]byte(stderr.String()))
			if refused != (tc.refusal != nil) || !errors.Is(kind, tc.refusal) && tc.refusal != nil {
				t.Fatalf("refusal %v %t of %q", kind, refused, stderr.String())
			}
			if first := parseBootstrapRefusal([]byte(stderr.String())); refused && first.kind != kind {
				t.Fatalf("the first MON classifies %v", first.kind)
			}
		})
	}
}

// The listener of ceph/preflight is Run's host port reservation with a
// banner, and its connection is Run's banner probe.
func TestPreflightListenerIsTheHostPortReservation(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-u", "-c", hostPortAllocatorScript, "127.0.0.1", "1", "tc-ceph preflight\n")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	ports, err := parseHostPortLease([]byte(line), 1)
	if err != nil {
		t.Fatal(err)
	}
	hooks := preflightHooks{}
	if err := hooks.ProbeHostBanner(ctx, "127.0.0.1", ports[0], "tc-ceph preflight\n"); err != nil {
		t.Fatalf("the banner probe did not read the listener: %v", err)
	}
	if err := hooks.ProbeHostBanner(ctx, "127.0.0.1", ports[0], monitorBanner); !hooks.ForeignResponder(err) {
		t.Fatalf("another banner is not a foreign responder: %v", err)
	}
}

// The router and agent confinements that ceph/preflight starts are the ones
// the zone boundary starts.
func TestPreflightZoneConfinementIsTheBoundary(t *testing.T) {
	apply := func(option testcontainers.ContainerCustomizer) (container.Config, container.HostConfig) {
		request := testcontainers.GenericContainerRequest{}
		if err := option.Customize(&request); err != nil {
			t.Fatal(err)
		}
		var config container.Config
		var host container.HostConfig
		if request.ConfigModifier != nil {
			request.ConfigModifier(&config)
		}
		request.HostConfigModifier(&host)
		return config, host
	}
	_, router := apply(preflightHooks{}.ZoneRouter())
	if !slices.Equal(router.CapDrop, []string{"ALL"}) || router.Sysctls["net.ipv4.ip_forward"] != "1" || len(router.Sysctls) != 3 {
		t.Fatalf("router %+v", router)
	}
	config, agent := apply(preflightHooks{}.ZoneAgent("container:router"))
	if config.User != "0:0" || agent.NetworkMode != "container:router" || !slices.Equal(agent.CapAdd, []string{"NET_ADMIN"}) || !slices.Equal(agent.CapDrop, []string{"ALL"}) {
		t.Fatalf("agent %+v %+v", config, agent)
	}
}

// The image check executes the bootstrap's own lookup and classifies its
// refusal; a missing executable must not become a supported-image verdict.
func TestPreflightBootstrapToolsUsesOperationLookup(t *testing.T) {
	argv, err := preflightHooks{}.BootstrapToolsArgv()
	if err != nil {
		t.Fatal(err)
	}
	data, err := scripts.ReadFile("internal/scripts/mon.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(data), "# BEGIN image-tools")
	block, _, _ := strings.Cut(rest, "# END image-tools")
	if block == "" || !strings.Contains(argv[2], block) {
		t.Fatal("the probe does not execute the operation's image lookup")
	}
	for _, missing := range []string{"", "ceph-authtool", "monmaptool"} {
		t.Run("missing="+missing, func(t *testing.T) {
			bin := t.TempDir()
			for _, tool := range []string{"ceph-authtool", "monmaptool"} {
				if tool != missing {
					if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
						t.Fatal(err)
					}
				}
			}
			cmd := exec.CommandContext(t.Context(), "/bin/sh", argv[1:]...)
			cmd.Env = append(os.Environ(), "PATH="+bin)
			out, runErr := cmd.CombinedOutput()
			kind, refused := preflightHooks{}.BootstrapRefusal(out)
			if missing == "" {
				if runErr != nil || refused {
					t.Fatalf("present tools: err=%v refused=%t", runErr, refused)
				}
			} else if runErr == nil || !refused || !errors.Is(kind, ErrImageCapability) {
				t.Fatalf("missing tool: err=%v refusal=%v %t", runErr, kind, refused)
			}
		})
	}
}
