// Package blockio contains the device-mapper ownership and state primitives
// shared by block I/O fixtures and their integration checks.
package blockio

import _ "embed"

// Script runs the owned keeper control protocol. A dispatched kernel step
// outlives the invocation until its recorded status says that it finished.
// Cancellation is not rollback; callers retain its step identity and poll it.
//
//go:embed control.py
var Script string
