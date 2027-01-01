package rbd_test

import _ "embed"

type imageEvidence struct {
	FSID, Seed, Other, Parent string
	Pool                      int64
	Snap, ParentSnap          uint64
	Active, Trash             map[string]string
}

// Only the independent client uses librbd. Reopen images on each call,
// including the inspections after fixture observations.
//
//go:embed scripts/image_identity.py
var imageIdentityClient string
