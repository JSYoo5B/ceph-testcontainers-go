package ceph

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/testcontainers/testcontainers-go"
)

// refusedMutationErrnos are the error codes with which a MON refuses a command
// that an override sends. They include the refusals of osd pool set and osd
// crush rule create-replicated (OSDMonitor::prepare_command_pool_set and
// CrushWrapper::add_simple_rule_at). EINTR and ETIMEDOUT are left out: the
// CLI reports them itself for a command whose reply it did not get.
var refusedMutationErrnos = []string{"EINVAL", "EPERM", "EACCES", "ENOENT", "ERANGE", "EBUSY", "EOPNOTSUPP", "EEXIST", "ENOSPC"}

// settledMutation reports whether a CLI that returned err can no longer change
// the cluster: the MON replied, or the CLI never connected and sent nothing.
func settledMutation(err error) bool {
	var failure *NativeFailure
	return err == nil || errors.As(err, &failure) &&
		(slices.Contains(refusedMutationErrnos, failure.Errno) || cephConnectTimedOut(failure))
}

// overrideMutation retains a dispatched CLI until its reply, independently of
// caller cancellation. A transport failure keeps restoration fenced because
// neither a stopped local client nor a prior-value read settles a MON write.
func overrideMutation(ctx context.Context, ctr testcontainers.Container, bound time.Duration, args ...string) error {
	return mutation.Run(ctx, bound, func(runCtx context.Context) (bool, error) {
		_, err := controlCLI(runCtx, ctr, args...)
		complete := settledMutation(err)
		if err != nil && len(args) > 0 && args[0] == "config" {
			err = quiet(errors.New("Ceph configuration command failed; native output is redacted"), err)
		}
		return complete, err
	})
}

func (c *Container) overrideCommand(ctx context.Context, args ...string) error {
	ctr, err := c.conn().controlContainer(ctx)
	if err != nil {
		return err
	}
	return overrideMutation(ctx, ctr, c.settings.startupTimeout, args...)
}
