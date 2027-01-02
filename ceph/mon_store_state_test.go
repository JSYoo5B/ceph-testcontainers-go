package ceph

import (
	"go/ast"
	"testing"
)

// monStoreMethods are the methods of monstore.State that package ceph calls;
// the package boundary keeps every other use of its fields out of ceph.
var monStoreMethods = map[string][]string{
	"Begin": nil, "Store": nil, "DiscardFresh": nil, "Retire": nil, "ReleaseStores": nil, "RetryStores": nil,
}

// monStoreCallers lists every function outside the component that calls one
// of its methods in production, and how it holds Container.mu.
var monStoreCallers = map[string]stateCaller{
	"terminate": {"takes", []string{"ReleaseStores", "RetryStores"}},
	// The first generation of a MON's store: Run before the cluster is
	// shared, AddMonitor under the topology lock.
	"startMonitorStore": {"holds", []string{"Begin", "DiscardFresh"}},
	// runMonitor starts the first MON in Run, before the cluster is shared.
	"runMonitor":             {"init", []string{"Store"}},
	"startJoiningMonitor":    {"holds", nil},
	"replaceMonitor":         {"takes", []string{"Store"}},
	"checkGroup":             {"holds", nil},
	"detachMonitors":         {"takes", []string{"Store"}},
	"detachMonitor":          {"holds", []string{"Store"}},
	"currentDetachedMonitor": {"holds", []string{"Store"}},
	// A permanent MON removal retires the removed MON's record.
	"retireMonitor": {"holds", []string{"Retire"}},
}

func monStoreUse(sel *ast.SelectorExpr) bool { return sel.Sel.Name == "monStores" }

func isMonStoreReceiver(fn *ast.FuncDecl) bool { return receiverTypeName(fn) == "monstore.State" }

// TestMonStoreStateFieldsAreOnlyTouchedByItsMethods guards the ownership
// written on monstore.State: outside it, Container.monStores is used only
// as the receiver of one of its methods, and the lock-free FactsOf source does
// not mention it.
func TestMonStoreStateFieldsAreOnlyTouchedByItsMethods(t *testing.T) {
	fieldAudit{label: "Container.monStores", use: monStoreUse, own: isMonStoreReceiver, methods: monStoreMethods, wholeFactsFile: true,
		bound: monitorTopologyBinding}.check(t)
}

// Check the caller list, permitted methods and lock discipline in monStoreCallers.
func TestMonStoreStateCallersHoldTheTopologyLock(t *testing.T) {
	callerAudit{label: "the MON store state", use: monStoreUse, own: isMonStoreReceiver, callers: monStoreCallers}.check(t)
}

// TestTerminateReleasesMonStoresInTheirTwoStagesInOrder guards the Terminate
// order of the component: the first stage after the added and the primary MON
// containers are terminated and before the control plane, the second after the
// labeled-container removal and after the OSD retry stages, before the run
// volume.
func TestTerminateReleasesMonStoresInTheirTwoStagesInOrder(t *testing.T) {
	requireTerminateOrder(t, "lockTopology", "stores.releaseVolume", "first.Terminate", "monStores.ReleaseStores", "controlPlane.terminate",
		"startup.removeLabeledContainers", "stores.retryVolume", "monStores.RetryStores", "runDir.release")
}
