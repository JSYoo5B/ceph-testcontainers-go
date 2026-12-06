package preflight

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/iolimit"
)

func observeIOLimit(ctx context.Context, probes prober, image string, report *Report) []error {
	return observeController(ctx, probes, image, report, controllerProbe{
		key:     CheckKeyIOLimitController,
		helper:  "io.helper",
		options: iolimit.HelperOptions(),
		command: iolimit.ProbeCommand,
		label:   "I/O controller probe",
		parse: func(data []byte) error {
			_, err := iolimit.Parse(data)
			return err
		},
		unavailable: "the operation's I/O controller prerequisites are unavailable",
		guidance:    "allow a privileged root helper with host PID and cgroup namespaces and cgroup v2 io.max; use a Ceph image with Python 3 and sleep",
	})
}
