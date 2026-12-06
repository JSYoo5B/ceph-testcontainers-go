//go:build !unix

package main

import (
	"os"
	"os/exec"
)

// The engine is pinned for Linux and macOS only; elsewhere the command stops
// before it starts a process, and these keep the package compiling.

func startOptions(*exec.Cmd) {}

func terminateTree(p *os.Process) []int {
	_ = p.Kill()
	return []int{p.Pid}
}

func alive(int) bool { return false }
