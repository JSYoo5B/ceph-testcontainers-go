package gwbase

import "encoding/json"

// PeriodPolicy copies a native period without its commit lineage.
func PeriodPolicy(period map[string]any) map[string]any {
	data, _ := json.Marshal(period)
	policy, _ := DecodeObject(data)
	// These fields describe a native fork/commit's lineage rather than policy.
	for _, key := range []string{"id", "epoch", "realm_epoch", "predecessor_uuid"} {
		delete(policy, key)
	}
	if periodMap, ok := policy["period_map"].(map[string]any); ok {
		delete(periodMap, "id")
	}
	return policy
}
