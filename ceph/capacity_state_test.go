package ceph

import (
	"go/ast"
	"testing"
)

// The component is protected by Container.mu; callback preparation is invoked
// only inside registerOSD and monitor startup while that lock is held.
var capacityStateCallers = map[string]stateCaller{
	"startJoiningMonitor":    {"holds", nil},
	"prepareOSDCapacity":     {"holds", []string{"prepare"}},
	"prepareMonitorCapacity": {"holds", []string{"prepare"}},
	"newOSDLaunchRecipe":     {"holds", []string{"volume"}},
	"firstMonitorOptions":    {"holds", []string{"mount"}},
	"startRetained":          {"holds", nil},
	"monitorJoinOptions":     {"holds", []string{"mount"}},
	"exhaustFilesystem":      {"takes", []string{"store"}},
	"terminate":              {"takes", []string{"release"}},
}

func capacityStateUse(sel *ast.SelectorExpr) bool { return sel.Sel.Name == "boundedStores" }
func capacityStateReceiver(fn *ast.FuncDecl) bool { return receiverTypeName(fn) == "capacityStores" }

func TestCapacityStateCallersHoldTopologyLock(t *testing.T) {
	callerAudit{label: "bounded daemon stores", use: capacityStateUse, own: capacityStateReceiver, callers: capacityStateCallers}.check(t)
	fieldAudit{label: "bounded daemon stores", use: capacityStateUse, own: capacityStateReceiver,
		methods: map[string][]string{"prepare": nil, "volume": nil, "mount": nil, "store": nil, "release": nil}}.check(t)
}
