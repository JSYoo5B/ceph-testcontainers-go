package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

type rbdReceiverClusterIdentities struct {
	source, destination               string
	sourceCluster, destinationCluster *ceph.Container
}

type rbdReceiverPeerIdentity struct {
	generation                           uint64
	uuid, site, client, sourceMirrorUUID string
}

// rbdReceiverAuthority is what a namespace view or a pinned cohort is valid
// for: the fixture, its setup clients, the identities that setup captured and
// the peer of one bootstrap generation. All but the generation are compared by
// identity, so an equal copy is a change too.
type rbdReceiverAuthority struct {
	owner                           *Container
	peer                            *rbdReceiverPeerIdentity
	generation                      uint64
	clusters                        *rbdReceiverClusterIdentities
	pools                           *rbdMirrorPoolIdentities
	originalPolicies                *rbdMirrorPolicyIdentities
	sourceClient, destinationClient testcontainers.Container
}

// receiverAuthority returns the fixture's current authority. Container.mu is
// held.
func (m *Container) receiverAuthority() rbdReceiverAuthority {
	return rbdReceiverAuthority{
		owner: m, peer: m.receiver.peer, generation: m.receiver.generation, clusters: m.receiver.clusters,
		pools: m.pair.poolIdentities, originalPolicies: m.pair.policyIdentities,
		sourceClient: m.pair.sourceClient, destinationClient: m.pair.destinationClient,
	}
}

type rbdReceiverObservationError struct {
	message   string
	cause     error
	permanent bool
}

func (e *rbdReceiverObservationError) Error() string { return e.message }
func (e *rbdReceiverObservationError) Unwrap() error { return e.cause }

func (e *rbdReceiverObservationError) Is(target error) bool {
	return e.permanent && target == multicluster.ErrMirrorGuard
}

func rbdReceiverGuard(message string) error {
	return &rbdReceiverObservationError{message: message, permanent: true}
}

func rbdReceiverRefusal(message string) error {
	return &rbdReceiverObservationError{message: message, cause: servicehook.Invalid(errors.New(message)), permanent: true}
}

// Arbitrary transport/native stderr is never retained by this observation.
// Take exactly one caller-context snapshot and preserve both canonical causes.
func rbdReceiverQuery(ctx context.Context, operation string, native error) error {
	ctxErr := ctx.Err()
	var causes []error
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(ctxErr, cause) || errors.Is(native, cause) {
			causes = append(causes, cause)
		}
	}
	message := operation + " failed"
	switch {
	case errors.Is(native, ceph.ErrNativeCommandIncomplete):
		message += ": native command incomplete"
	case len(causes) > 0:
		message += ": " + causes[0].Error()
	}
	return &rbdReceiverObservationError{message: message, cause: clusterutil.Quiet(errors.Join(causes...), native)}
}

// rbdSiteError names the cluster or daemon whose read failed.
type rbdSiteError struct {
	site string
	err  error
}

func (e *rbdSiteError) Error() string { return e.site + ": " + e.err.Error() }
func (e *rbdSiteError) Unwrap() error { return e.err }

func atRBDSite(site string, err error) error {
	if err == nil {
		return nil
	}
	return &rbdSiteError{site: site, err: err}
}

// failedRBDReads names the operation and the site of every failed read in err,
// separated by semicolons. It uses only the texts of this package's observation
// errors, which hold no native output, and skips any other error.
func failedRBDReads(err error) string {
	var reads []string
	var walk func(err error, site string)
	walk = func(err error, site string) {
		var text string
		switch e := err.(type) {
		case nil:
			return
		case *rbdSiteError:
			walk(e.err, site+e.site+": ")
			return
		case *rbdReceiverObservationError:
			text = e.message
		case *rbdImageObservationError:
			if text = e.message; e.scoped {
				text = e.reads
			}
		case interface{ Unwrap() []error }:
			for _, child := range e.Unwrap() {
				walk(child, site)
			}
			return
		default:
			walk(errors.Unwrap(err), site)
			return
		}
		if text = site + text; text != site && !slices.Contains(reads, text) {
			reads = append(reads, text)
		}
	}
	walk(err, "")
	return strings.Join(reads, "; ")
}

// canonicalRBDUUID reports whether value is a non-nil UUID in its canonical
// lower-case form.
func canonicalRBDUUID(value string) bool {
	u, err := uuid.Parse(value)
	return err == nil && u != uuid.Nil && u.String() == value
}

// rbdReceiverBootstrapFSID reads the cluster FSID of the fixture's immutable
// bootstrap snapshot, never a container's potentially edited file, with the
// strict scan that package ceph uses for the same configuration: exactly one
// global mon_host and one explicit, canonical global FSID.
func rbdReceiverBootstrapFSID(config []byte) (string, error) {
	fsid, err := cephconf.ClusterFSID(config)
	if err != nil {
		return "", rbdReceiverGuard("RBD original bootstrap cluster identity is invalid: " + err.Error())
	}
	return fsid, nil
}

func captureRBDReceiverClusters(ctx context.Context, config Config) (*rbdReceiverClusterIdentities, error) {
	ids := &rbdReceiverClusterIdentities{sourceCluster: config.Source, destinationCluster: config.Destination}
	for _, site := range []struct {
		cluster *ceph.Container
		result  *string
	}{{config.Source, &ids.source}, {config.Destination, &ids.destination}} {
		cc, err := site.cluster.ConnectionConfig(ctx)
		configuration := cc.Conf
		if err != nil {
			return nil, rbdReceiverQuery(ctx, "read RBD original bootstrap identity", err)
		}
		fsid, err := rbdReceiverBootstrapFSID(configuration)
		if err != nil {
			return nil, err
		}
		control, err := site.cluster.ControlContainer(ctx)
		if err != nil {
			return nil, rbdReceiverQuery(ctx, "inspect RBD original cluster control", err)
		}
		if control == nil {
			return nil, rbdReceiverGuard("RBD original cluster control is unavailable")
		}
		if err := readRBDReceiverFSID(ctx, control, fsid); err != nil {
			return nil, err
		}
		*site.result = fsid
	}
	if ids.source == ids.destination {
		return nil, rbdReceiverGuard("RBD original clusters must have distinct identities")
	}
	return ids, nil
}

func readRBDReceiverFSID(ctx context.Context, client testcontainers.Container, expected string) error {
	data, err := rbdReceiverRead.exec(ctx, client, "read RBD original cluster identity", "ceph", "--connect-timeout", "5", "fsid")
	if err != nil {
		return err
	}
	actual := strings.TrimSpace(string(data))
	if !canonicalRBDUUID(actual) || actual != expected {
		return rbdReceiverGuard("RBD original cluster identity changed")
	}
	return nil
}

// requireClusters refuses a fixture without the cluster identities that Run
// captures before it creates one.
func (r *rbdReceiverPeer) requireClusters() error {
	if r.clusters == nil {
		return servicehook.Invalid(errors.New("RBD mirror clusters were not captured during setup"))
	}
	return nil
}

func (r *rbdReceiverPeer) checkClusterFSIDs(ctx context.Context, pair *rbdMirrorPair) error {
	ids := r.clusters
	if ids == nil || ids.sourceCluster != pair.config.Source || ids.destinationCluster != pair.config.Destination || !canonicalRBDUUID(ids.source) || !canonicalRBDUUID(ids.destination) || ids.source == ids.destination {
		return rbdReceiverGuard("RBD original cluster identities are not confirmed")
	}
	sites := [2]struct {
		client testcontainers.Container
		fsid   string
	}{{pair.sourceClient, ids.source}, {pair.destinationClient, ids.destination}}
	return checkRBDSites(func(i int) error {
		site := sites[i]
		if site.client == nil {
			return rbdReceiverGuard("RBD owned setup client is unavailable")
		}
		return readRBDReceiverFSID(ctx, site.client, site.fsid)
	})
}

// decodeRBDReceiverPeers reads the peers of a mirrored pool policy: each
// with a distinct canonical UUID, a site, a direction, a client unless it only
// transmits, and a canonical mirror UUID when it has one.
func decodeRBDReceiverPeers(raw json.RawMessage) ([]rbdMirrorPeer, error) {
	var nativePeers []struct {
		UUID      *string `json:"uuid"`
		Direction *string `json:"direction"`
		Site      *string `json:"site_name"`
		Mirror    *string `json:"mirror_uuid"`
		Client    *string `json:"client_name"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &nativePeers) != nil || nativePeers == nil {
		return nil, rbdReceiverGuard("decode RBD receiver pool peers")
	}
	var peers []rbdMirrorPeer
	for _, peer := range nativePeers {
		if peer.UUID == nil || peer.Direction == nil || peer.Site == nil || peer.Mirror == nil || peer.Client == nil {
			return nil, rbdReceiverGuard("decode RBD receiver peer identity fields")
		}
		peers = append(peers, rbdMirrorPeer{UUID: *peer.UUID, Direction: *peer.Direction, SiteName: *peer.Site, MirrorUUID: *peer.Mirror, ClientName: *peer.Client})
	}
	seen := make(map[string]bool)
	for _, peer := range peers {
		if !canonicalRBDUUID(peer.UUID) || seen[peer.UUID] || peer.SiteName == "" || peer.ClientName == "" && peer.Direction != "tx-only" || !slices.Contains([]string{"tx-only", "rx-only", "rx-tx"}, peer.Direction) || peer.MirrorUUID != "" && !canonicalRBDUUID(peer.MirrorUUID) {
			return nil, rbdReceiverGuard("decode RBD receiver peer identity")
		}
		seen[peer.UUID] = true
	}
	return peers, nil
}

// The receiving peer is a pool-level identity, even for named namespaces.
func (p *rbdMirrorPair) checkReceiverPolicies(ctx context.Context) ([]rbdMirrorPeer, error) {
	if p.poolIdentities == nil || p.policyIdentities == nil {
		return nil, rbdReceiverGuard("RBD original receiver pool and policies are not confirmed")
	}
	sites := p.setupSites()
	rawPeers, err := rbdReceiverRead.checkSites(ctx, p.config.Pool, sites, "RBD original receiver namespace policy changed")
	if err != nil {
		return nil, err
	}
	var destinationPeers []rbdMirrorPeer
	for i, site := range sites {
		if site.identity.base.Mode == "disabled" {
			continue
		}
		peers, err := decodeRBDReceiverPeers(rawPeers[i])
		if err != nil {
			return nil, err
		}
		if site.client == p.destinationClient {
			destinationPeers = peers
		}
	}
	return destinationPeers, nil
}

func (r *rbdReceiverPeer) capturePeer(ctx context.Context, pair *rbdMirrorPair, bootstrap rbdBootstrapIdentity) (*rbdReceiverPeerIdentity, error) {
	if err := r.checkClusterFSIDs(ctx, pair); err != nil {
		return nil, err
	}
	if bootstrap.FSID != r.clusters.source {
		return nil, rbdReceiverGuard("RBD bootstrap differs from the original source cluster")
	}
	peers, err := pair.checkReceiverPolicies(ctx)
	if err != nil {
		return nil, err
	}
	var candidate *rbdReceiverPeerIdentity
	for _, peer := range peers {
		if peer.SiteName != pair.config.SourceSite && peer.SiteName != r.clusters.source {
			continue
		}
		if candidate != nil || !slices.Contains([]string{"rx-only", "rx-tx"}, peer.Direction) || peer.ClientName != bootstrap.ClientName || peer.MirrorUUID != "" && peer.MirrorUUID != pair.policyIdentities.source.base.MirrorUUID {
			return nil, rbdReceiverGuard("RBD receiving peer readback conflicts with bootstrap identity")
		}
		candidate = &rbdReceiverPeerIdentity{uuid: peer.UUID, site: peer.SiteName, client: peer.ClientName, sourceMirrorUUID: pair.policyIdentities.source.base.MirrorUUID}
	}
	if candidate == nil {
		return nil, rbdReceiverGuard("RBD receiving peer readback is unavailable")
	}
	if err := r.checkClusterFSIDs(ctx, pair); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, rbdReceiverQuery(ctx, "confirm RBD receiving peer", err)
	}
	return candidate, nil
}

func (r *rbdReceiverPeer) checkIdentities(ctx context.Context, pair *rbdMirrorPair) error {
	if err := r.checkClusterFSIDs(ctx, pair); err != nil {
		return err
	}
	peers, err := pair.checkReceiverPolicies(ctx)
	if err != nil {
		return err
	}
	identity := r.peer
	if identity == nil {
		return rbdReceiverGuard("RBD receiving peer identity is not confirmed")
	}
	found := false
	for _, peer := range peers {
		if peer.UUID != identity.uuid {
			if peer.SiteName == identity.site || peer.SiteName == pair.config.SourceSite || peer.SiteName == r.clusters.source {
				return rbdReceiverGuard("RBD original receiving peer identity changed")
			}
			continue
		}
		if found || peer.SiteName != identity.site || peer.ClientName != identity.client || !slices.Contains([]string{"rx-only", "rx-tx"}, peer.Direction) || peer.MirrorUUID != "" && peer.MirrorUUID != identity.sourceMirrorUUID {
			return rbdReceiverGuard("RBD original receiving peer identity changed")
		}
		found = true
	}
	if !found {
		return rbdReceiverGuard("RBD original receiving peer is missing")
	}
	return r.checkClusterFSIDs(ctx, pair)
}

func rbdReceiverInstance(value string) bool {
	n, err := strconv.ParseUint(value, 10, 64)
	return err == nil && n > 0 && strconv.FormatUint(n, 10) == value
}

func rbdReceiverPermanent(err error) bool {
	return multicluster.AnyNode(err, func(node error) bool {
		observation, ok := node.(*rbdReceiverObservationError)
		return ok && observation.permanent
	})
}

func rbdReceiverContainerID(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, c := range value {
		if c < '0' || c > '9' && c < 'a' || c > 'f' {
			return false
		}
	}
	return true
}

// IsObservationGuard reports whether err contains a permanent RBD or CephFS
// mirror observation failure, including one joined with a query failure.
// Stop polling on a guard. A query failure alone is retryable while the
// context permits. Check cancellation and unrelated errors separately.
//
//purpose:observation
func IsObservationGuard(err error) bool { return errors.Is(err, multicluster.ErrMirrorGuard) }
