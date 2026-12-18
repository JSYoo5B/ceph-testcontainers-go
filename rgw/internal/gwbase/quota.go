package gwbase

import (
	"errors"
	"maps"
	"reflect"
	"strconv"
)

// QuotaSnapshot pairs a quota with the policy that must survive each write.
type QuotaSnapshot struct {
	Limits Quota
	Policy map[string]any
}

// QuotaPolicy excludes only the quota being replaced.
func QuotaPolicy(doc map[string]any, field string) map[string]any {
	policy := maps.Clone(doc)
	delete(policy, field)
	return policy
}

// TransitionQuota verifies every intermediate state. Individual buckets accept
// limits on enable. User and account scopes need a separate set before enable.
func TransitionQuota(before QuotaSnapshot, to Quota, scope string, selector []string, write func(Quota, Quota, ...string) error, read func() (QuotaSnapshot, error)) error {
	for from := before.Limits; from != to; {
		next, action := to, "set"
		switch {
		case from.Enabled && !to.Enabled:
			next = from
			next.Enabled = false
			action = "disable"
		case to.Enabled && selector[0] == "--bucket":
			action = "enable"
		case !from.Enabled && to.Enabled:
			next.Enabled = false
			if next == from {
				action = "enable"
				next = to
			}
		}
		args := append([]string{"quota", action, "--quota-scope", scope}, selector...)
		if action == "set" || action == "enable" && selector[0] == "--bucket" {
			args = append(args, "--max-size", QuotaSizeArgument(next.MaxSizeBytes), "--max-objects", strconv.FormatInt(next.MaxObjects, 10))
		}
		if err := write(from, next, args...); err != nil {
			return err
		}
		after, err := read()
		if err != nil {
			return err
		}
		if after.Limits != next {
			return errors.New("RGW quota readback differs from requested policy")
		}
		if !reflect.DeepEqual(before.Policy, after.Policy) {
			return errors.New("RGW unrelated policy changed during quota update")
		}
		from = next
	}
	return nil
}
