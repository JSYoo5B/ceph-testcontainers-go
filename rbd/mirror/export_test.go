package mirror

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// LinkClients returns the setup clients that the link keeps in each cluster.
func LinkClients(m *Container) (source, destination testcontainers.Container) {
	return m.pair.sourceClient, m.pair.destinationClient
}

// RefreshWithAnotherSource refreshes the monitor addresses of a link that
// remembers another mirror UUID for its source pool than the pool has.
func RefreshWithAnotherSource(ctx context.Context, m *Container) error {
	identities := m.pair.policyIdentities
	defer func() { m.pair.policyIdentities = identities }()
	wrong := *identities
	wrong.source.selected.MirrorUUID = uuid.NewString()
	m.pair.policyIdentities = &wrong
	return m.RefreshMonitorConfig(ctx)
}

// EnableImageReachesNative reports whether EnableImage admits name: an
// admitted name reaches the source image read of a
// provisioned link, a refused one sends no image command.
func EnableImageReachesNative(t *testing.T, name string) bool {
	client := &rbdEnableFixture{info: rbdImageStatusInfo("original", "snapshot", "global", true)}
	link := newEnableLink(t, client, Config{Pool: "images", Mode: ModeSnapshot})
	_ = link.EnableImage(t.Context(), name)
	return len(client.calls) != 0
}

// ImageStatusReachesNative reports whether ImageStatus admits name: an
// admitted name reaches the source image read, a refused one reads no image.
func ImageStatusReachesNative(t *testing.T, name string) bool {
	link, source, _, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	_, _ = link.ImageStatus(t.Context(), name)
	return len(source.imageCalls) != 0
}
