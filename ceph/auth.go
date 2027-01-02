package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// authStore is the cluster's native auth database view: client auth
// commands, the read of one auth entry and a daemon's key and pending key. It
// holds no state and takes no lock; the records of the calls that change an
// entry stay in authState under Container.mu.
type authStore struct {
	conn cephConn
}

// ClientCaps contains Cephx capability expressions, passed as individual CLI
// arguments. For example, Mon: "allow r" and OSD: "allow rw pool=data
// namespace=tenant-a" restrict RADOS I/O to one pool and namespace. Empty fields
// grant no capabilities for that service. Capabilities are never broadened by
// this helper; Ceph validates their syntax.
type ClientCaps struct {
	Mon string
	OSD string
	MGR string
	MDS string
}

// credentialRedaction makes a record that embeds it print "[REDACTED]" when the
// record itself is formatted, for example by a test or debug message that
// passes a clientRecord or a *bootstrapRecord to fmt. fmt does not call it for
// a record held in an unexported field of a formatted value; Container.Format
// keeps the records of a formatted cluster out of its output.
type credentialRedaction struct{}

func (credentialRedaction) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "[REDACTED]") }

// ClientConfig describes a client identity created by this cluster. Credentials
// remain private; ConnectionConfig returns copies for an external native client.
// The cluster owns the auth database, while callers own attached containers.
type ClientConfig struct {
	owner   *Container
	name    string
	config  []byte
	keyring []byte
	created bool
	ready   bool
	removed bool
	// replacedBy is the descriptor of the key that ClientConfig.ReplaceKey gave the
	// identity in place of this descriptor's key.
	replacedBy *ClientConfig
}

// Name returns the fully qualified Cephx entity, for example client.reader.
//
//purpose:observation
func (client *ClientConfig) Name() string { return client.name }

// User returns the ID without the client. prefix, for APIs such as
// librados rados_create and go-ceph rados.NewConnWithUser.
//
//purpose:observation
func (client *ClientConfig) User() string { return strings.TrimPrefix(client.name, "client.") }

// KeyringPath returns the per-identity path used in an attached client container.
//
//purpose:handoff
func (client *ClientConfig) KeyringPath() string { return "/etc/ceph/ceph." + client.name + ".keyring" }

// String deliberately excludes credentials, including when a descriptor is logged.
func (client ClientConfig) String() string { return "Cephx client " + client.name }

// GoString excludes credentials from formatted Go representations as well.
func (client ClientConfig) GoString() string { return client.String() }

// Format prints only the client label for every verb, including numeric verbs.
func (client ClientConfig) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, client.String()) }

// ConnectionConfig returns independent ceph.conf and keyring copies. The config
// is a snapshot at creation. For the current MON addresses and a check
// that the descriptor is still active, use CurrentConnectionConfig.
// Revocation does not erase already copied credentials or invalidate established
// sessions immediately. Test revoked credentials with a fresh connection.
// On error it returns the zero ConnectionConfig.
//
//purpose:handoff
func (client *ClientConfig) ConnectionConfig() (ConnectionConfig, error) {
	if client == nil || !client.ready || len(client.config) == 0 || len(client.keyring) == 0 {
		return ConnectionConfig{}, invalidRequest("cephx client credentials are unavailable")
	}
	return ConnectionConfig{Conf: bytes.Clone(client.config), Keyring: bytes.Clone(client.keyring)}, nil
}

// ConnectionConfig holds the files that an external native client needs to
// connect: the ceph.conf and the keyring. The fields are named so that the
// two byte slices cannot be swapped by a positional assignment. Each value
// returned by a ConnectionConfig method owns independent copies of the bytes.
// The keyring is a credential: it is not redacted, so do not log the value.
type ConnectionConfig struct {
	// Conf is the content of ceph.conf.
	Conf []byte
	// Keyring is the content of the keyring file.
	Keyring []byte
}

func clientEntity(name string) (string, error) {
	id := strings.TrimPrefix(name, "client.")
	if !naming.ClientID.MatchString(id) {
		return "", invalidRequest("client name must be an ID or client.ID using letters, digits, dots, underscores or hyphens")
	}
	return "client." + id, nil
}

func clientCapArgs(caps ClientCaps) ([]string, error) {
	var args []string
	for _, grant := range []struct{ service, expression string }{
		{"mon", caps.Mon}, {"osd", caps.OSD}, {"mgr", caps.MGR}, {"mds", caps.MDS},
	} {
		if strings.IndexFunc(grant.expression, unicode.IsControl) != -1 {
			return nil, invalidRequest("%s capabilities must not contain control characters", grant.service)
		}
		if grant.expression != "" {
			args = append(args, grant.service, grant.expression)
		}
	}
	return args, nil
}

// CreateClient creates a fresh client with exactly the supplied capabilities.
// Existing identities are rejected before mutation; their keys and caps are
// never updated. A non-nil result with an error identifies an attempted or partial
// creation; inspect auth state or terminate the cluster rather than retrying with
// broader caps. ClientConfig.Remove can revoke a confirmed successful creation.
// The key has the cluster's AuthConfig.KeyType, the release default without
// one, or the type that ClientOptions.WithKeyType selects.
//
// name is an ID or client.ID of letters, digits, dots, underscores or hyphens.
// The identity is created whether or not the MONs allow its key type; whether
// it can authenticate depends on the MonMap's auth_allowed_ciphers.
// CipherAES256K needs an essential image whose ceph-authtool has --key-type;
// without it the call fails before any change.
//
//purpose:construction,handoff
func (c *Container) CreateClient(ctx context.Context, name string, caps ClientCaps, opts ...ClientOptions) (*ClientConfig, error) {
	entity, err := clientEntity(name)
	if err != nil {
		return nil, err
	}
	keyType, err := resolveClientOptions(c.settings.auth.KeyType, opts)
	if err != nil {
		return nil, err
	}
	generate, err := c.generateKeyArgs(keyType)
	if err != nil {
		return nil, err
	}
	capArgs, err := clientCapArgs(caps)
	if err != nil {
		return nil, err
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	control, err := c.conn().controlContainer(ctx)
	if err != nil {
		return nil, err
	}
	if !c.bootstrap.hasConfig() || control == nil {
		return nil, errBootstrapIncomplete
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	client := &ClientConfig{owner: c, name: entity}
	client.config = clientConfigBytes(c.bootstrap.rawConfig(), client)
	return c.authLedger().addClient(ctx, control, client, generate, capArgs)
}

// addClient creates the identity of client, a new descriptor of an admitted
// call, with the fresh key that generate prints in control, the cluster's
// command container, and the caps in capArgs. It refuses an identity that is
// revoked temporarily or exists already, before any change, with a nil
// descriptor; from the key generation on it returns client, which is ready once
// the MONs hold exactly its key. The caller holds c.mu.
func (l authLedger) addClient(ctx context.Context, control testcontainers.Container, client *ClientConfig, generate, capArgs []string) (*ClientConfig, error) {
	entity := client.name
	if err := l.settleClient(ctx, entity); err != nil {
		return nil, err
	}
	if l.authRecords.revocation(entity) != nil {
		return nil, invalidRequest("cephx identity %q is revoked temporarily; call Restore or Remove first", entity)
	}
	data, err := authStore{l.conn}.clientCommand(ctx, "check existing identity", "auth", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	var listing struct {
		AuthDump []struct {
			Entity string `json:"entity"`
		} `json:"auth_dump"`
	}
	if err := json.Unmarshal(data, &listing); err != nil || listing.AuthDump == nil {
		return nil, errors.New("decode Cephx identity listing")
	}
	for _, existing := range listing.AuthDump {
		if existing.Entity == entity {
			return nil, invalid(fmt.Errorf("cephx identity %q already exists", entity))
		}
	}
	// Nothing was sent that changes the entry yet, so a call that ended
	// returns no identity.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	secret, err := command(ctx, control, generate...)
	if err != nil || len(bytes.TrimSpace(secret)) == 0 {
		return client, clientOperationError(ctx, "generate fresh Cephx key: command failed", err)
	}
	l.authRecords.addSecret(string(bytes.TrimSpace(secret)))
	client.keyring = keyringEntry(entity, string(secret))
	keyringPath := "/tmp/tc-client-" + uuid.NewString() + ".keyring"
	// A keyring that this call cannot remove for sure stays recorded, and
	// later auth calls remove it again.
	removeKeyring := func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		if _, err := command(cleanupCtx, control, "rm", "-f", keyringPath); err != nil {
			l.authRecords.addStray(control, keyringPath, false)
		}
	}
	if err := control.CopyToContainer(ctx, client.keyring, keyringPath, 0o600); err != nil {
		// Docker may complete the copy after its request failed, also after
		// the removal below, so later calls remove it again.
		l.authRecords.addStray(control, keyringPath, true)
		removeKeyring()
		return client, clientOperationError(ctx, "copy fresh Cephx keyring to control container failed", err)
	}
	defer removeKeyring()
	// Supplying our fresh key makes Ceph reject a concurrently created identity
	// with another key. An auth-add command without -i can silently reuse it.
	args := append([]string{"auth", "add", entity, "-i", keyringPath}, capArgs...)
	if _, err := (authStore{l.conn}).clientCommand(ctx, "create "+entity, args...); err != nil {
		return client, err
	}
	client.created = true
	l.authRecords.confirmKey(entity, clientKey(client.keyring, entity))
	keyring, err := authStore{l.conn}.clientCommand(ctx, "retrieve "+entity, "auth", "get", entity)
	if err != nil {
		return client, err
	}
	if clientKey(keyring, entity) != clientKey(client.keyring, entity) {
		return client, fmt.Errorf("cephx keyring for %s does not contain the created key", entity)
	}
	client.keyring = bytes.Clone(keyring)
	client.ready = true
	return client, nil
}

func clientConfigBytes(base []byte, client *ClientConfig) []byte {
	return cephconf.AppendSection(base, client.name, "keyring = "+client.KeyringPath())
}

// Auth command output can contain keys, including on failure. Never include it
// in an error returned to test logs; preserve cancellation without secret output.
func (as authStore) clientCommand(ctx context.Context, operation string, args ...string) ([]byte, error) {
	data, err := as.conn.ceph(ctx, args...)
	if err != nil {
		return nil, clientOperationError(ctx, operation+": Ceph command failed", err)
	}
	return data, nil
}

// Native key generation, copies and auth errors can contain credentials. Keep
// only canonical context causes while returning a fixed operation description.
func clientOperationError(ctx context.Context, operation string, native error) error {
	return clusterutil.OperationError(ctx, operation, native)
}

func clientKey(keyring []byte, entity string) string { return clusterutil.KeyringKey(keyring, entity) }
