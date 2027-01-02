// Package gwtest holds the unit-test fixtures that the tests of package rgw
// and its feature packages share: the supervisor framing of radosgw-admin
// calls, canned native user documents, a synthetic cluster, a foundation core
// over a gateway container for the feature packages, which cannot construct
// an rgw.Gateway, and small models of the native zone, placement, period,
// user and account state that the typed operations read and change. Only
// _test.go files import it.
package gwtest

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Argv strips the process supervisor of a radosgw-admin call, so a fake sees
// the radosgw-admin command line.
//
//testdouble:shared-double
func Argv(args []string) []string {
	if len(args) > 6 && args[0] == "python3" && args[2] == supervised.Script {
		return args[6:]
	}
	return args
}

// IsCancel reports the canceler of a supervised call, which a fake confirms:
// its supervisor never ran.
//
//testdouble:shared-double
func IsCancel(args []string) bool {
	return len(args) > 2 && args[0] == "python3" && args[2] == supervised.CancelScript
}

// Reply frames native output as a supervisor envelope for a supervised
// call or returns the original Docker exec stream.
//
//testdouble:shared-double
func Reply(original []string, code int, stream *bytes.Buffer, stopped ...bool) (int, io.Reader, error) {
	if len(original) > 2 && original[2] == supervised.Script {
		var stdout, stderr bytes.Buffer
		if _, err := stdcopy.StdCopy(&stdout, &stderr, stream); err != nil {
			return 0, nil, err
		}
		return 0, bytes.NewReader(clustertest.QuorumEnvelope(stdout.Bytes(), stderr.Bytes(), code, len(stopped) > 0 && stopped[0], false)), nil
	}
	return code, stream, nil
}

// Stream frames data as one Docker exec stream record, on standard error
// when stderr is set and on standard output otherwise.
//
//testdouble:shared-double
func Stream(stderr bool, data []byte) *bytes.Buffer {
	var header [8]byte
	header[0] = byte(stdcopy.Stdout)
	if stderr {
		header[0] = byte(stdcopy.Stderr)
	}
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.Write(data)
	return &stream
}

// UserDocument is the native user information of an ordinary user id with
// the key pair PRIVATE-ACCESS and secret, the suspension and the user quota.
//
//testdouble:shared-double
func UserDocument(id, secret string, suspended bool, quota gwbase.Quota) string {
	suspendedInt := 0
	if suspended {
		suspendedInt = 1
	}
	return fmt.Sprintf(`{"user_id":%q,"type":"rgw","display_name":"Testcontainers","email":"test@example.org","suspended":%d,"admin":false,"system":false,"max_buckets":1000,"caps":[],"keys":[{"access_key":"PRIVATE-ACCESS","secret_key":%q}],"user_quota":{"enabled":%t,"max_size":%d,"max_objects":%d},"bucket_quota":{"enabled":false,"max_size":-1,"max_objects":-1}}`, id, suspendedInt, secret, quota.Enabled, quota.MaxSizeBytes, quota.MaxObjects)
}

// Cluster builds a cluster value whose control container is control and whose
// owned service containers are services.
//
//testdouble:shared-double
func Cluster(control testcontainers.Container, config testhelper.TestConfig, services map[string]testcontainers.Container) *ceph.Container {
	c := testhelper.TestCluster(control, config)
	for name, ctr := range services {
		testhelper.TestRecordService(c, name, ctr)
	}
	return c
}

// Gateway is the foundation core of the synthetic gateway "default" of a
// synthetic cluster, listening on gwbase.BridgeHTTPPort, with the registry state that
// package rgw would inject held in its fields: the gateway container the core
// reads and the registered gateway cores.
//
//testdouble:shared-double
type Gateway struct {
	Core    *gwbase.Core
	Cluster *ceph.Container
	// Container is the gateway container that Core reads; Replace changes it
	// together with the cluster's service.
	Container testcontainers.Container
	// Registered is the registry that Core reads, in name order.
	Registered []*gwbase.Core
	// Release is what the gateway's radosgw --version reports; the command
	// fails when it is empty. ReleaseReads counts those reads.
	Release      string
	ReleaseReads int
}

// releasedContainer answers the release read of its gateway and passes every
// other command to the gateway container, so that the container's own record
// holds only the operation's commands.
type releasedContainer struct {
	testcontainers.Container
	gateway *Gateway
}

func (c *releasedContainer) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if slices.Equal(args, []string{"radosgw", "--version"}) {
		c.gateway.ReleaseReads++
		if c.gateway.Release == "" {
			return 1, Stream(true, []byte("no version\n")), nil
		}
		return 0, VersionReply(c.gateway.Release), nil
	}
	return c.Container.Exec(ctx, args, opts...)
}

// VersionReply is the output of a Ceph program's --version for release.
//
//testdouble:shared-double
func VersionReply(release string) io.Reader {
	return Stream(false, []byte("ceph version "+release+" (0000000000000000000000000000000000000000) stable\n"))
}

// NewGateway returns the registered gateway "default" whose container is ctr,
// of a synthetic cluster whose control container is control and whose
// startup timeout is one minute. The gateway runs Ceph 20.2.6.
//
//testdouble:shared-double
func NewGateway(ctr, control testcontainers.Container) *Gateway {
	g := &Gateway{Cluster: Cluster(control, testhelper.TestConfig{StartupTimeout: time.Minute}, nil), Release: "20.2.6"}
	g.Replace(ctr)
	g.Core = gwbase.NewCore(gwbase.Params{Cluster: g.Cluster, Name: "default", Ports: gwbase.Ports{HTTP: gwbase.BridgeHTTPPort}, Container: &g.Container,
		Gateways: func() []*gwbase.Core { return g.Registered }})
	g.Registered = []*gwbase.Core{g.Core}
	return g
}

// Replace makes ctr the gateway container and the cluster's service.
//
//testdouble:shared-double
func (g *Gateway) Replace(ctr testcontainers.Container) {
	g.Container = &releasedContainer{Container: ctr, gateway: g}
	testhelper.TestRecordService(g.Cluster, "rgw", g.Container)
}

// Foreign returns the core of a gateway "default" of another synthetic cluster
// that registers no gateway, so no gateway serves a handle it created.
//
//testdouble:shared-double
func Foreign() *gwbase.Core {
	return gwbase.NewCore(gwbase.Params{Cluster: Cluster(nil, testhelper.TestConfig{}, nil), Name: "default"})
}

// ConfirmedAccount returns the confirmed identity of an account id with
// tenant, created through origin in scope, with the native metadata version
// tag tag, as package rgw/account records it.
//
//testdouble:shared-double
func ConfirmedAccount(origin *gwbase.Core, scope gwbase.NativeScope, id, tenant, tag string) *gwbase.Account {
	return &gwbase.Account{Origin: origin, Scope: scope, ID: id, Tenant: tenant, State: &gwbase.AccountState{Confirmed: true, VersionTag: tag}}
}

// RootAccount is an account handle over a fabricated identity, which
// satisfies rgw.RootAccount like an account of package rgw/account.
//
//testdouble:shared-double
type RootAccount struct{ gwbase.AccountHandle }

// NewRootAccount returns the handle of a.
//
//testdouble:shared-double
func NewRootAccount(a *gwbase.Account) *RootAccount {
	return &RootAccount{AccountHandle: gwbase.NewAccountHandle(a)}
}
