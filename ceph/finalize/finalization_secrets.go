package finalize

import (
	"context"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

// redact masks what the collectors mask, the cluster's secrets, the
// configured values and the recognized secret patterns, in an error that the
// manifest keeps.
func (f *Finalization) redact(message string) string {
	message, _ = evidence.BoundText(f.redactor()(message), 64<<10)
	if message == "" {
		message = "?"
	}
	return message
}

// redactor masks the cluster's secrets known so far, the configured values
// and the recognized secret patterns, as the collectors do. It looks nothing
// up, so that a cluster whose mutex a hung step holds costs no redaction a
// wait; refreshSecrets updates the known secrets once per phase.
func (f *Finalization) redactor() func(string) string {
	f.secretsMu.Lock()
	known := slices.Clone(f.knownSecrets)
	f.secretsMu.Unlock()
	return evidence.Redactor(slices.Concat(f.config.Diagnostics.RedactValues, f.config.CrashMetadata.RedactValues, f.config.KernelClients.RedactValues, known))
}

// refreshSecrets looks the cluster's secrets up again, within
// secretLookupTimeout, and adds them to every secret seen so far, so that a
// key generated since the last lookup is masked too and a lookup that times
// out still masks the earlier ones. Each phase that can report an error
// calls it once before it starts.
func (f *Finalization) refreshSecrets() {
	f.refreshSecretsWithin(context.Background())
}

func (f *Finalization) refreshSecretsWithin(parent context.Context) {
	if f.clusterSecrets == nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, secretLookupTimeout)
	fresh := f.clusterSecrets(ctx)
	cancel()
	f.secretsMu.Lock()
	defer f.secretsMu.Unlock()
	for _, secret := range fresh {
		if secret != "" && !slices.Contains(f.knownSecrets, secret) {
			f.knownSecrets = append(f.knownSecrets, secret)
		}
	}
}
