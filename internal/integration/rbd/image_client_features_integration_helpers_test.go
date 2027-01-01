package rbd_test

import (
	_ "embed"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// rbdClientFeatureScript holds the native client recipes whose fixture needs
// docs/guides/rbd.md lists.
var rbdClientFeatureScript = harness.RBDClientFeaturePrelude + rbdClientFeatureScriptBody + harness.RBDClientFeatureEpilogue

//go:embed scripts/client_features.py
var rbdClientFeatureScriptBody string
