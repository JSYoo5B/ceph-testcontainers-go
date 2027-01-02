package ceph

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestReadConfigurationCommandAndDecode(t *testing.T) {
	cli := &fakeCLI{replies: map[string][]byte{configDumpCmd: []byte(`[{"section":"global","name":"osd_pool_default_size","value":"1","mask":"","level":"advanced"}]`)}}
	got, err := readConfiguration(context.Background(), cli.run)
	if err != nil || len(got) != 1 || got[0].Name != "osd_pool_default_size" {
		t.Fatalf("configuration = %+v, %v", got, err)
	}
	if !reflect.DeepEqual(cli.calls, []string{configDumpCmd}) {
		t.Fatalf("calls = %q", cli.calls)
	}
	for name, reply := range map[string]string{"null": `null`, "malformed": `[`} {
		cli := &fakeCLI{replies: map[string][]byte{configDumpCmd: []byte(reply)}}
		if got, err := readConfiguration(context.Background(), cli.run); got != nil || err == nil {
			t.Fatalf("%s: got %v, %v", name, got, err)
		}
	}
}

func TestReadConfigurationRedactsNativeFailure(t *testing.T) {
	native := errors.New("secret-value-from-native-output")
	cli := &fakeCLI{errs: map[string]error{configDumpCmd: native}}
	_, err := readConfiguration(context.Background(), cli.run)
	if err == nil || strings.Contains(err.Error(), "secret-value") || err.Error() != "Ceph configuration command failed; native output is redacted" {
		t.Fatalf("error = %v", err)
	}
}

func TestRunConfigCommandPrefixAndCancellation(t *testing.T) {
	cli := &fakeCLI{replies: map[string][]byte{"config set global k v": []byte("ok")}}
	data, err := runConfigCommand(context.Background(), cli.run, "set", "global", "k", "v")
	if err != nil || string(data) != "ok" || !reflect.DeepEqual(cli.calls, []string{"config set global k v"}) {
		t.Fatalf("data = %q, %v, calls = %q", data, err, cli.calls)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cli = &fakeCLI{errs: map[string]error{"config rm global k": errors.New("native")}}
	if _, err := runConfigCommand(ctx, cli.run, "rm", "global", "k"); !errors.Is(err, context.Canceled) || !strings.HasPrefix(err.Error(), "Ceph configuration command: ") {
		t.Fatalf("cancelled error = %v", err)
	}
}
