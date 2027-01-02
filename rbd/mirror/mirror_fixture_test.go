package mirror

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// newTestLink returns a link as Run leaves it before it provisions policies:
// a normalized config, both setup clients and the identities that Run captures
// first, with the pools read from the clusters. A cluster that config leaves
// out answers as its site's setup client. provisionPolicies or
// capturePolicyIdentities then records the policy identities.
func newTestLink(t *testing.T, source, destination testcontainers.Container, config Config) *Container {
	t.Helper()
	config, err := normalizeRBDMirrorConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	if config.Source == nil {
		config.Source = &ceph.Container{Container: source}
	}
	if config.Destination == nil {
		config.Destination = &ceph.Container{Container: destination}
	}
	pools := &rbdMirrorPoolIdentities{}
	for _, site := range []struct {
		cluster *ceph.Container
		id      *int64
		handle  **ceph.Pool
	}{
		{config.Source, &pools.source, &pools.sourcePool},
		{config.Destination, &pools.destination, &pools.destinationPool},
	} {
		handle, err := site.cluster.Pool(t.Context(), config.Pool)
		if err != nil {
			t.Fatal(err)
		}
		state, err := handle.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		*site.id, *site.handle = state.ID, handle
	}
	return &Container{
		pair: rbdMirrorPair{sourceClient: source, destinationClient: destination, config: config, poolIdentities: pools},
		receiver: rbdReceiverPeer{clusters: &rbdReceiverClusterIdentities{
			source: receiverSourceFSID, destination: receiverDestinationFSID,
			sourceCluster: config.Source, destinationCluster: config.Destination,
		}},
	}
}

// newEnableLink returns a link whose policies are provisioned and whose source
// setup client is client.
func newEnableLink(t *testing.T, client *rbdEnableFixture, config Config) *Container {
	t.Helper()
	client.rbdNamespacePolicyFixture = newRBDNamespacePolicyFixture()
	link := newTestLink(t, client, newRBDNamespacePolicyFixture(), config)
	if err := link.pair.provisionPolicies(t.Context()); err != nil {
		t.Fatal(err)
	}
	return link
}
