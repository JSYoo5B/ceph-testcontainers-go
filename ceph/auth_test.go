package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestClientValidationBeforeCephCommands(t *testing.T) {
	for _, name := range []string{"", "client.", "--admin", "has space", "a/b", "x\n[client.admin]", strings.Repeat("a", 129)} {
		ctr := &authFixtureContainer{}
		if _, err := authFixtureCluster(ctr).CreateClient(t.Context(), name, ClientCaps{Mon: "allow r"}); !errors.Is(err, ErrInvalidRequest) || len(ctr.calls) != 0 {
			t.Fatalf("invalid name reached Ceph: %q", name)
		}
	}
	ctr := &authFixtureContainer{}
	if _, err := authFixtureCluster(ctr).CreateClient(t.Context(), "reader", ClientCaps{OSD: "allow r\nallow *"}); !errors.Is(err, ErrInvalidRequest) || len(ctr.calls) != 0 {
		t.Fatal("control characters reached the capabilities command")
	}
}

func TestCreateClientRejectsExistingWithoutMutation(t *testing.T) {
	ctr := &authFixtureContainer{listing: `{"auth_dump":[{"entity":"client.reader","key":"DO-NOT-LOG"}]}`}
	client, err := authFixtureCluster(ctr).CreateClient(t.Context(), "client.reader", ClientCaps{Mon: "allow r", OSD: "allow *"})
	if !errors.Is(err, ErrInvalidRequest) || client != nil || len(ctr.calls) != 1 || !slices.Contains(ctr.calls[0], "ls") || strings.Contains(err.Error(), "DO-NOT-LOG") {
		t.Fatalf("existing identity was accepted or modified: calls=%v", ctr.calls)
	}
}

func TestClientConfigCopiesCredentialsAndUsesCurrentMonitorConfig(t *testing.T) {
	ctr := &authFixtureContainer{}
	cluster := authFixtureCluster(ctr)
	client, err := cluster.CreateClient(t.Context(), "reader", ClientCaps{Mon: "allow r", OSD: "allow r pool=tenant namespace=blue"})
	if err != nil {
		t.Fatal(err)
	}
	if client.Name() != "client.reader" || client.User() != "reader" || client.KeyringPath() != "/etc/ceph/ceph.client.reader.keyring" {
		t.Fatal("client identity naming is inconsistent")
	}
	cc, err := client.ConnectionConfig()
	config := cc.Conf
	keyring := cc.Keyring
	if err != nil || !bytes.Contains(config, []byte("[client.reader]\nkeyring = "+client.KeyringPath())) {
		t.Fatalf("missing explicit client keyring config: %v", err)
	}
	config[0], keyring[0] = '!', '!'
	cc2, _ := client.ConnectionConfig()
	againConfig := cc2.Conf
	againKeyring := cc2.Keyring
	if againConfig[0] == '!' || againKeyring[0] == '!' {
		t.Fatal("connection configuration aliases private memory")
	}
	for _, format := range []string{"%v", "%+v", "%#v"} {
		for _, descriptor := range []any{client, *client} {
			if fmt.Sprintf(format, descriptor) != "Cephx client client.reader" {
				t.Fatal("formatting descriptor did not redact its private fields")
			}
		}
	}
	cluster.bootstrap.config = []byte("[global]\nmon_host = new-mon\n")
	var request testcontainers.GenericContainerRequest
	if err := client.WithIdentity()(&request); err != nil {
		t.Fatal(err)
	}
	if len(request.Files) != 2 {
		t.Fatal("identity attachment included unexpected credentials")
	}
	for _, file := range request.Files {
		data, err := io.ReadAll(file.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if file.ContainerFilePath == "/etc/ceph/ceph.conf" && !bytes.Contains(data, []byte("new-mon")) {
			t.Fatal("identity attachment used stale MON addresses")
		}
		if file.ContainerFilePath == client.KeyringPath() && file.FileMode != 0o600 {
			t.Fatal("keyring was not private")
		}
		if file.ContainerFilePath == "/etc/ceph/ceph.client.admin.keyring" {
			t.Fatal("restricted client received an admin keyring")
		}
	}
}

func TestClientFailurePreservesDescriptorAndRedactsOutput(t *testing.T) {
	for _, failure := range []string{"auth add client.reader mon allow r", "auth get client.reader"} {
		ctr := &authFixtureContainer{fail: failure}
		client, err := authFixtureCluster(ctr).CreateClient(t.Context(), "reader", ClientCaps{Mon: "allow r"})
		if err == nil || client == nil || client.Name() != "client.reader" || strings.Contains(err.Error(), "PRIVATE-KEY") {
			t.Fatalf("creation failure lost identity or leaked output: err=%v", err)
		}
		if _, err := client.ConnectionConfig(); !errors.Is(err, ErrInvalidRequest) {
			t.Fatal("partial identity returned usable credentials")
		}
		for _, call := range ctr.calls {
			if slices.Contains(call, "del") || slices.Contains(call, "caps") {
				t.Fatalf("partial creation changed or deleted an identity: %v", call)
			}
		}
	}
}

// Remove and the deprecated Delete share one contract; the test runs it
// through both.
func TestDeleteClientOnlyRemovesOwnedUnchangedIdentity(t *testing.T) {
	for name, remove := range map[string]func(*ClientConfig, context.Context) error{
		"Remove": (*ClientConfig).Remove,
		"Delete": (*ClientConfig).Delete,
	} {
		t.Run(name, func(t *testing.T) { testClientRemoval(t, remove) })
	}
}

func testClientRemoval(t *testing.T, remove func(*ClientConfig, context.Context) error) {
	ctr := &authFixtureContainer{}
	cluster := authFixtureCluster(ctr)
	client, err := cluster.CreateClient(t.Context(), "reader", ClientCaps{Mon: "allow r"})
	if err != nil {
		t.Fatal(err)
	}
	other := authFixtureCluster(&authFixtureContainer{})
	// A descriptor belongs to the cluster that created it. One that names the
	// identity for a cluster that did not create it is refused.
	foreign := &ClientConfig{owner: other, name: client.name}
	if err := remove(foreign, t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("another cluster removed an unowned client")
	}
	var request testcontainers.GenericContainerRequest
	if err := foreign.WithIdentity()(&request); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("another cluster attached an unowned client")
	}
	ctr.key = "REPLACEMENT-KEY"
	if err := remove(client, t.Context()); err == nil || ctr.deleted {
		t.Fatal("Remove deleted an externally replaced key")
	}
	ctr.key = "PRIVATE-KEY"
	if err := remove(client, t.Context()); err != nil {
		t.Fatal(err)
	}
	before := len(ctr.calls)
	if err := remove(client, t.Context()); err != nil || len(ctr.calls) != before {
		t.Fatal("repeat removal was not a no-op")
	}
	if err := client.WithIdentity()(&request); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("removed identity was attached to a new client")
	}
}

func TestClientCreationUsesFreshKeyAndRemovesTemporaryKeyring(t *testing.T) {
	ctr := &authFixtureContainer{}
	c := authFixtureCluster(ctr)
	if _, err := c.CreateClient(t.Context(), "reader", ClientCaps{Mon: "allow r"}); err != nil {
		t.Fatal(err)
	}
	if ctr.copyMode != 0o600 || clientKey(ctr.copied, "client.reader") != "PRIVATE-KEY" || !strings.HasPrefix(ctr.copyPath, "/tmp/tc-client-") {
		t.Fatal("a private fresh keyring was not copied")
	}
	var add, cleanup bool
	for _, call := range ctr.calls {
		if len(call) > 4 && call[0] == "auth" && call[1] == "add" {
			add = call[3] == "-i" && call[4] == ctr.copyPath
		}
		if slices.Equal(call, []string{"rm", "-f", ctr.copyPath}) {
			cleanup = true
		}
	}
	if !add || !cleanup {
		t.Fatal("fresh key input or temporary keyring cleanup is missing")
	}
	if strays := c.ledger.authRecords.strayPaths(c.Container); len(strays) != 0 {
		t.Fatalf("a removed temporary keyring stays recorded: %q", strays)
	}
}

// removed reports whether a rm -f command after the first skip calls lists
// path.
func (ctr *authFixtureContainer) removed(skip int, path string) bool {
	for _, call := range ctr.calls[skip:] {
		if len(call) > 2 && call[0] == "rm" && call[1] == "-f" && slices.Contains(call[2:], path) {
			return true
		}
	}
	return false
}

// TestClientCreationRetainsAnUnremovedKeyringForLaterCalls substitutes a
// failing rm -f for the control container's removal of the temporary keyring:
// the path stays recorded, and the next auth call removes it and forgets it
// once the removal is confirmed. Native filesystem state is not observed.
func TestClientCreationRetainsAnUnremovedKeyringForLaterCalls(t *testing.T) {
	ctr := &authFixtureContainer{removeFailures: 1}
	c := authFixtureCluster(ctr)
	client, err := c.CreateClient(t.Context(), "reader", ClientCaps{Mon: "allow r"})
	if err != nil || client == nil || !client.ready {
		t.Fatalf("a failed keyring removal changed the creation: %v", err)
	}
	keyring := ctr.copyPath
	if got := c.ledger.authRecords.strayPaths(c.Container); !slices.Equal(got, []string{keyring}) {
		t.Fatalf("stray key files %q, want the unremoved keyring %q", got, keyring)
	}
	if c.ledger.authRecords.strays[c.Container][keyring] {
		t.Fatal("an unremoved keyring whose copy succeeded is recorded as still copying")
	}
	before := len(ctr.calls)
	if _, err := c.CreateClient(t.Context(), "writer", ClientCaps{Mon: "allow r"}); err != nil {
		t.Fatal(err)
	}
	if !ctr.removed(before, keyring) {
		t.Fatal("the next auth call did not remove the unremoved keyring again")
	}
	if got := c.ledger.authRecords.strayPaths(c.Container); len(got) != 0 {
		t.Fatalf("a confirmed removal left stray key files %q", got)
	}
}

// TestClientCreationRetainsAFailedKeyringCopyForLaterCalls substitutes a
// failing CopyToContainer, after which Docker may still write the file: the
// path stays recorded as copying although its immediate removal succeeds, so
// every later auth call removes it again.
func TestClientCreationRetainsAFailedKeyringCopyForLaterCalls(t *testing.T) {
	ctr := &authFixtureContainer{copyErr: errors.New("copy PRIVATE-KEY failed")}
	c := authFixtureCluster(ctr)
	client, err := c.CreateClient(t.Context(), "reader", ClientCaps{Mon: "allow r"})
	if err == nil || client == nil || client.created || client.ready {
		t.Fatalf("a failed keyring copy returned %v, %v, want the unconfirmed partial client and an error", client, err)
	}
	if strings.Contains(err.Error(), "PRIVATE-KEY") {
		t.Fatalf("the copy failure leaks the key: %v", err)
	}
	keyring := ctr.copyPath
	if !ctr.removed(0, keyring) {
		t.Fatal("the failed copy's keyring was not removed at once")
	}
	if got := c.ledger.authRecords.strayPaths(c.Container); !slices.Equal(got, []string{keyring}) || !c.ledger.authRecords.strays[c.Container][keyring] {
		t.Fatalf("stray key files %q, want the keyring %q recorded as copying", got, keyring)
	}
	ctr.copyErr = nil
	for _, name := range []string{"writer", "auditor"} {
		before := len(ctr.calls)
		if _, err := c.CreateClient(t.Context(), name, ClientCaps{Mon: "allow r"}); err != nil {
			t.Fatal(err)
		}
		if !ctr.removed(before, keyring) {
			t.Fatalf("creating %s did not remove the keyring of the failed copy again", name)
		}
	}
	if got := c.ledger.authRecords.strayPaths(c.Container); !slices.Equal(got, []string{keyring}) {
		t.Fatalf("stray key files %q, want only the copying keyring %q", got, keyring)
	}
}

func authFixtureCluster(ctr testcontainers.Container) *Container {
	return &Container{Container: ctr, bootstrap: bootstrapRecord{config: []byte("[global]\nmon_host = old-mon\n")}, settings: options{startupTimeout: time.Second, hostNetwork: true, publicAddress: "127.0.0.1"}}
}

type authFixtureContainer struct {
	testcontainers.Container
	calls    [][]string
	listing  string
	key      string
	fail     string
	copied   []byte
	copyPath string
	copyMode int64
	caps     map[string]string
	// deleted means that auth del removed the identity.
	deleted bool
	// copyErr is the error of every CopyToContainer, after which Docker may
	// still write the file.
	copyErr error
	// removeFailures is the number of the next rm -f commands that fail.
	removeFailures int
}

func (ctr *authFixtureContainer) CopyToContainer(_ context.Context, content []byte, path string, mode int64) error {
	ctr.copied, ctr.copyPath, ctr.copyMode = bytes.Clone(content), path, mode
	return ctr.copyErr
}

// nativeArgs returns the Ceph command that args run, without the ceph CLI's
// connection options: a supervised command runs its own argv, and
// monitorMutationScript runs its MON command, given here in CLI form.
func (ctr *authFixtureContainer) nativeArgs(args []string) []string {
	if len(args) > 6 && args[0] == "python3" && args[2] == supervised.Script {
		args = args[6:]
	}
	if len(args) >= 5 && args[0] == "python3" && args[2] == monitorMutationScript {
		var command struct {
			Prefix, Entity string
			Caps           []string
		}
		_ = json.Unmarshal([]byte(args[4]), &command)
		switch command.Prefix {
		case "auth rm":
			return []string{"auth", "del", command.Entity}
		case "auth caps":
			return append([]string{"auth", "caps", command.Entity}, command.Caps...)
		}
		return []string{"unsupported MON command", args[4]}
	}
	if args[0] == "ceph" {
		args = args[3:]
	}
	return slices.Clone(args)
}

func (ctr *authFixtureContainer) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	native := ctr.nativeArgs(args)
	code, output := ctr.run(native)
	if len(args) > 6 && args[0] == "python3" && args[2] == supervised.Script {
		stdout, stderr := output, ""
		if code != 0 {
			stdout, stderr = "", output
		}
		return 0, bytes.NewReader(clustertest.QuorumEnvelope([]byte(stdout), []byte(stderr), code, false, false)), nil
	}
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	if code != 0 {
		header[0] = byte(stdcopy.Stderr)
	}
	binary.BigEndian.PutUint32(header[4:], uint32(len(output)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.WriteString(output)
	return code, &stream, nil
}

// run answers one native command with its exit code and output.
func (ctr *authFixtureContainer) run(args []string) (int, string) {
	if len(args) == 5 && args[0] == "sh" {
		// The fake MON clients store no nonce: they never connected.
		return 0, ""
	}
	ctr.calls = append(ctr.calls, args)
	failureArgs := args
	if len(args) > 4 && args[0] == "auth" && args[1] == "add" {
		failureArgs = append(slices.Clone(args[:3]), args[5:]...)
	}
	if strings.Join(failureArgs, " ") == ctr.fail {
		return 1, "PRIVATE-KEY injected failure"
	}
	if args[0] == "rm" && ctr.removeFailures > 0 {
		ctr.removeFailures--
		return 1, "PRIVATE-KEY injected removal failure"
	}
	switch {
	case args[0] == "ceph-authtool":
		return 0, "PRIVATE-KEY\n"
	case len(args) >= 2 && args[0] == "auth" && args[1] == "ls":
		if ctr.listing == "" {
			return 0, `{"auth_dump":[]}`
		}
		return 0, ctr.listing
	case len(args) >= 3 && args[0] == "auth" && args[1] == "get" && ctr.deleted:
		return 2, "Error ENOENT: failed to find " + args[2] + " in keyring"
	case len(args) >= 3 && args[0] == "auth" && args[1] == "get":
		key := ctr.key
		if key == "" {
			key = "PRIVATE-KEY"
		}
		if !slices.Contains(args, "json") {
			return 0, "[" + args[2] + "]\n\tkey = " + key + "\n"
		}
		caps := ctr.caps
		if caps == nil {
			caps = map[string]string{"mon": "allow r", "osd": "allow rw pool=tenant", "mgr": "allow *"}
		}
		data, _ := json.Marshal([]any{map[string]any{"entity": args[2], "key": key, "caps": caps}})
		return 0, string(data)
	case len(args) >= 3 && args[0] == "auth" && args[1] == "caps":
		ctr.caps = map[string]string{}
		for i := 3; i+1 < len(args); i += 2 {
			ctr.caps[args[i]] = args[i+1]
		}
	case len(args) == 3 && args[0] == "auth" && args[1] == "del":
		ctr.deleted = true
	case args[0] == "unsupported MON command":
		return 1, strings.Join(args, " ")
	}
	return 0, ""
}

func TestInvalidHookNilContracts(t *testing.T) {
	// The override hook decorates optional errors. The service hook constructs
	// a refusal even when the caller supplies no underlying cause.
	if err := (overrideHooks{}).Invalid(nil); err != nil {
		t.Fatal(err)
	}
	if err := (serviceHooks{}).Invalid(nil); !errors.Is(err, ErrInvalidRequest) || errors.Unwrap(err) != nil {
		t.Fatalf("service refusal: %v", err)
	}
}
