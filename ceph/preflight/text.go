package preflight

import (
	"fmt"
	"strings"
)

// String renders the report as concise text with the same conclusions as its
// JSON: the verdict of each capability, the engine facts and each check that
// was not observed, with its reason and guidance.
func (r *Report) String() string {
	if r == nil {
		return "preflight: no report"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "preflight (schema %d, level %s)\n", r.SchemaVersion, r.Level)
	fmt.Fprintf(&b, "process: %s/%s\n", r.Process.OS, r.Process.Architecture)
	e := r.Engine
	fmt.Fprintf(&b, "engine facts: %s/%s, server %s, kernel %s, os %s, transport %s",
		known(e.OSType), known(e.Architecture), known(e.ServerVersion), known(e.KernelVersion), known(e.OperatingSystem), known(e.Transport))
	fmt.Fprintf(&b, ", cgroup %s, cfs quota %s, storage driver %s", known(e.CgroupVersion), fact(e.CPUCFSQuota), known(e.StorageDriver))
	fmt.Fprintf(&b, ", desktop %s, rootless %s, userns %s", fact(e.Desktop), fact(e.Rootless), fact(e.UserNamespaces))
	if e.ClientAPI != "" {
		fmt.Fprintf(&b, ", client API %s", e.ClientAPI)
	}
	if e.Backend != "" {
		fmt.Fprintf(&b, ", backend %s", e.Backend)
	}
	b.WriteString("\n")
	if r.RBD.Mode != "" {
		fmt.Fprintf(&b, "kernel RBD probe: %s", r.RBD.Mode)
		if r.RBD.Filesystem != "" {
			fmt.Fprintf(&b, " %s", r.RBD.Filesystem)
		}
		b.WriteByte('\n')
	}
	b.WriteString("recorded verdicts (check Coverage before reuse):\n")
	for _, capability := range r.Capabilities {
		fmt.Fprintf(&b, "%s: %s\n", capability, r.Verdict(capability))
	}
	for _, check := range r.Checks {
		if check.State == StateObserved {
			continue
		}
		fmt.Fprintf(&b, "  %s: %s", check.Key, check.State)
		if check.Kind != "" {
			fmt.Fprintf(&b, " (%s)", check.Kind)
		}
		if check.Reason != "" {
			fmt.Fprintf(&b, ": %s", check.Reason)
		}
		if check.Guidance != "" {
			fmt.Fprintf(&b, "; %s", check.Guidance)
		}
		b.WriteString("\n")
	}
	for _, h := range r.Helpers {
		fmt.Fprintf(&b, "helper %s: started %t, released %t", h.Name, h.Started, h.Released)
		if h.Cleanup != "" {
			fmt.Fprintf(&b, ", resource %s: %s", known(h.ContainerID+h.NetworkID), h.Cleanup)
		}
		b.WriteString("\n")
	}
	b.WriteString("observed prerequisites do not prove that an operation, its effect or a recovery succeeds\n")
	return b.String()
}

func known(value string) string {
	if value == "" {
		return "unknown"
	}
	return value
}

func fact(value *bool) string {
	switch {
	case value == nil:
		return "unknown"
	case *value:
		return "yes"
	}
	return "no"
}
