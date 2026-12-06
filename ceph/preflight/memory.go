package preflight

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/memorylimit"
)

func observeMemoryLimit(ctx context.Context, probes prober, image string, report *Report) []error {
	return observeController(ctx, probes, image, report, controllerProbe{
		key:     CheckKeyMemoryController,
		helper:  "memory.helper",
		options: memorylimit.HelperOptions(),
		command: memorylimit.ProbeCommand,
		label:   "memory controller probe",
		parse: func(data []byte) error {
			_, err := memorylimit.Parse(data)
			return err
		},
		unavailable: "the operation's memory controller prerequisites are unavailable",
		guidance:    "allow a privileged root helper with host PID and cgroup namespaces and cgroup v2 memory.high/max; use a Ceph image with Python 3 and sleep",
	})
}
