// Package krbdconfig shares the admission criteria for kernel RBD filesystems.
package krbdconfig

// Requirements is installed once by krbd at initialization. Both callers
// import krbd, so its closed set of types and validation stay in one place.
var Requirements func(value any) (kind, formatter, mode string, clone bool, err error)
