package diagnostics

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidencehook"
)

// Redact returns a copy of data in which the secrets that cluster knows, and
// values, are replaced by [REDACTED], as in Collect: keyring keys, service
// credentials, recorded client keys, and the private keys,
// secret assignments and bearer tokens that it recognizes. It is meant for
// output that a test logs or reports; an oracle compares the raw bytes.
// Redaction is best effort. For exact matching, include RBD and CephFS
// mirror client keys and RGW multisite realm system credentials in values.
//
//purpose:evidence
func Redact(ctx context.Context, cluster *ceph.Container, data []byte, values ...string) ([]byte, error) {
	if cluster == nil {
		return nil, invalid(errors.New("the Ceph cluster is nil"))
	}
	inv, err := evidencehook.Inventory(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return []byte(evidence.Redactor(evidence.Secrets(inv, values))(string(data))), nil
}
