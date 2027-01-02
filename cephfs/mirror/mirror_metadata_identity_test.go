package mirror

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// metadataCaptureControl supplies the pool catalog used by construction;
// filesystem and operation replies come from the existing lifecycle fixture.
type metadataCaptureControl struct {
	testcontainers.Container
	pools, filesystem string
}

func (c *metadataCaptureControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	a := args
	if len(a) > 3 && a[0] == "ceph" && a[1] == "--connect-timeout" {
		a = a[3:]
	}
	if slices.Equal(a, []string{"osd", "pool", "ls", "detail", "--format", "json"}) {
		return 0, cephFSObserverDraftStream(c.pools), nil
	}
	if c.filesystem != "" && len(a) >= 2 && slices.Equal(a[:2], []string{"fs", "get"}) {
		return 0, cephFSObserverDraftStream(withFilesystemName(c.filesystem, a[2])), nil
	}
	return c.Container.Exec(ctx, args, opts...)
}

func captureMetadataFixture(m *Container, pool int64) (*metadataCaptureControl, *metadataCaptureControl) {
	source := &metadataCaptureControl{Container: m.pair.source.Container, pools: fmt.Sprintf(`[{"pool_id":%d,"pool_name":"source-metadata"}]`, pool)}
	destination := &metadataCaptureControl{Container: m.pair.destination.Container}
	m.pair.source.Container, m.pair.destination.Container = source, destination
	m.pair.identityConfirmed = false
	return source, destination
}

func TestCephFSMirrorExplicitZeroMetadataIdentity(t *testing.T) {
	for _, side := range []string{"source", "destination"} {
		for _, operation := range []string{"addition", "directory removal", "peer removal", "observation"} {
			t.Run(side+"/"+operation, func(t *testing.T) {
				if operation == "observation" {
					m, source, destination, _, _ := newCephFSObserverDraft()
					if side == "source" {
						source.metadataPool = 0
					} else {
						destination.metadataPool = 0
					}
					captureMetadataFixture(m, source.metadataPool)
					if err := m.loadFilesystemIdentity(t.Context()); err != nil || !m.pair.identityConfirmed {
						t.Fatal("capture", err)
					}
					status, err := m.DirectoryStatus(t.Context(), "/owned")
					if err != nil || !status.Ready {
						t.Fatalf("zero metadata pool observation: %+v %v", status, err)
					}
					return
				}
				m, source, destination, _, _ := newDirectoryRemovalFixture()
				m.ops.peerGeneration = 1
				if side == "source" {
					source.pool = 0
				} else {
					destination.pool = 0
				}
				captureMetadataFixture(m, source.pool)
				if err := m.loadFilesystemIdentity(t.Context()); err != nil || !m.pair.identityConfirmed {
					t.Fatal("capture", err)
				}
				var err error
				switch operation {
				case "addition":
					_, err = m.beginDirectoryAddition(t.Context(), "/added", peerRemovalClusterReader)
				case "directory removal":
					_, err = m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
				case "peer removal":
					_, err = m.beginPeerRemoval(t.Context(), m.peer.id, peerRemovalClusterReader)
				}
				if err != nil {
					t.Fatalf("zero metadata pool %s: %v", operation, err)
				}
			})
		}
	}
}

func TestCephFSMirrorMetadataIdentityRequiresConfirmedFields(t *testing.T) {
	for _, scenario := range []string{"source missing", "source null", "source negative", "destination missing", "destination null", "destination negative", "pool catalog missing ID", "pool catalog null ID"} {
		t.Run(scenario, func(t *testing.T) {
			m, _, _, _, _ := newDirectoryRemovalFixture()
			source, destination := captureMetadataFixture(m, 0)
			source.filesystem = `{"id":1,"mdsmap":{"metadata_pool":0}}`
			switch scenario {
			case "source missing":
				source.filesystem = `{"id":1,"mdsmap":{}}`
			case "source null":
				source.filesystem = `{"id":1,"mdsmap":{"metadata_pool":null}}`
			case "source negative":
				source.filesystem = `{"id":1,"mdsmap":{"metadata_pool":-1}}`
			case "destination missing":
				destination.filesystem = `{"id":2,"mdsmap":{}}`
			case "destination null":
				destination.filesystem = `{"id":2,"mdsmap":{"metadata_pool":null}}`
			case "destination negative":
				destination.filesystem = `{"id":2,"mdsmap":{"metadata_pool":-1}}`
			case "pool catalog missing ID":
				source.pools = `[{"pool_name":"source-metadata"}]`
			case "pool catalog null ID":
				source.pools = `[{"pool_id":null,"pool_name":"source-metadata"}]`
			}
			m.pair.identityConfirmed = true
			if err := m.loadFilesystemIdentity(t.Context()); err == nil || m.pair.identityConfirmed {
				t.Fatal("failed recapture retained authority", err)
			}
			if _, err := m.captureOriginalScope(t.Context(), "test", m.peer.id, peerRemovalClusterReader); err == nil {
				t.Fatal("unconfirmed metadata authorized a tracked operation")
			}
		})
	}
	for _, operation := range []string{"addition", "directory removal", "peer removal"} {
		t.Run("unconfirmed/"+operation, func(t *testing.T) {
			m, source, _, _, _ := newDirectoryRemovalFixture()
			m.ops.peerGeneration = 1
			m.pair.identityConfirmed, m.pair.sourceMetadataPoolID, m.pair.destinationMetadataPoolID = false, 0, 0
			var err error
			switch operation {
			case "addition":
				_, err = m.beginDirectoryAddition(t.Context(), "/added", peerRemovalClusterReader)
			case "directory removal":
				_, err = m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
			case "peer removal":
				_, err = m.beginPeerRemoval(t.Context(), m.peer.id, peerRemovalClusterReader)
			}
			if err == nil || source.adds != 0 || source.removals != 0 {
				t.Fatal("unconfirmed identity dispatched a mutation", err)
			}
		})
	}
}

// A pair that lacks one value is refused by every operation that selects a
// native filesystem through it, before any native command.
func TestCephFSMirrorIncompletePairIsRefusedBeforeNativeCommands(t *testing.T) {
	for name, clear := range map[string]func(*cephFSMirrorPair){
		"confirmation":              func(p *cephFSMirrorPair) { p.identityConfirmed = false },
		"source cluster":            func(p *cephFSMirrorPair) { p.source = nil },
		"destination cluster":       func(p *cephFSMirrorPair) { p.destination = nil },
		"source filesystem":         func(p *cephFSMirrorPair) { p.sourceFilesystem = "" },
		"destination filesystem":    func(p *cephFSMirrorPair) { p.destinationFilesystem = "" },
		"source filesystem ID":      func(p *cephFSMirrorPair) { p.sourceFilesystemID = 0 },
		"destination filesystem ID": func(p *cephFSMirrorPair) { p.destinationFilesystemID = 0 },
		"metadata pool":             func(p *cephFSMirrorPair) { p.metadataPool = "" },
		"source pool ID":            func(p *cephFSMirrorPair) { p.sourceMetadataPoolID = -1 },
		"destination pool ID":       func(p *cephFSMirrorPair) { p.destinationMetadataPoolID = -1 },
		"source client":             func(p *cephFSMirrorPair) { p.sourceClient = "" },
	} {
		t.Run(name, func(t *testing.T) {
			for operation, run := range map[string]func(*Container) error{
				"RefreshMonitorConfig": func(m *Container) error {
					return m.refreshMonitorConfig(t.Context(), func(context.Context, testcontainers.Container) error { return nil })
				},
				"RebootstrapPeer": func(m *Container) error { _, err := m.RebootstrapPeer(t.Context()); return err },
				"PeerIDs":         func(m *Container) error { _, err := m.PeerIDs(t.Context()); return err },
				"AddDirectory":    func(m *Container) error { return m.AddDirectory(t.Context(), "/added") },
				"DirectoryStatus": func(m *Container) error { _, err := m.DirectoryStatus(t.Context(), "/owned"); return err },
				"BeginDirectoryRemoval": func(m *Container) error {
					_, err := m.beginDirectoryRemoval(t.Context(), "/owned", peerRemovalClusterReader)
					return err
				},
			} {
				m, source, destination := newCephFSRefreshFixture()
				if !m.pair.confirmed() {
					t.Fatal("the fixture pair is incomplete")
				}
				clear(&m.pair)
				if err := run(m); !IsObservationGuard(err) || !errors.Is(err, ceph.ErrInvalidRequest) || len(source.calls) != 0 || len(destination.calls) != 0 {
					t.Errorf("%s: %v, commands %q %q", operation, err, source.calls, destination.calls)
				}
			}
		})
	}
}

// A receipt's policy check tells a report that does not decode, whose cause it
// keeps, from a complete report of another filesystem.
func TestCephFSOriginalScopePolicyKeepsTheDecodeCause(t *testing.T) {
	const mismatch = "CephFS original filesystem or metadata pool differs"
	for name, test := range map[string]struct {
		filesystem, want string
		refused          bool
	}{
		"malformed": {`{"id":1,"mdsmap":{}}`, mismatch + ": decode CephFS filesystem identity", false},
		"another":   {`{"id":3,"mdsmap":{"metadata_pool":7}}`, mismatch, true},
	} {
		t.Run(name, func(t *testing.T) {
			m, scope := captureOriginalScopeFixture(t)
			source, _ := captureMetadataFixture(m, 7)
			source.filesystem = test.filesystem
			if _, _, err := scope.policy(t.Context()); !IsObservationGuard(err) || err.Error() != test.want || errors.Is(err, ceph.ErrInvalidRequest) != test.refused {
				t.Fatalf("policy = %v, want %q, refused %t", err, test.want, test.refused)
			}
		})
	}
}
