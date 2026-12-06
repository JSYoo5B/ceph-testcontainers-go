//go:build unix

package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// startOptions starts a command in its own process group, so a terminal's
// SIGINT reaches only this command, which then terminates the tree itself.
func startOptions(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// terminateTree stops p and every process it started, until no new one
// appears, then kills them all and returns their IDs. Gremlins starts each
// mutant's go test in a process group of its own, so killing p's group alone
// would leave them running.
func terminateTree(p *os.Process) []int {
	stopped := map[int]bool{p.Pid: true}
	_ = syscall.Kill(p.Pid, syscall.SIGSTOP)
	for range 50 {
		added := false
		for _, pid := range descendants(p.Pid) {
			if !stopped[pid] {
				stopped[pid] = true
				added = true
				_ = syscall.Kill(pid, syscall.SIGSTOP)
			}
		}
		if !added {
			break
		}
	}
	pids := make([]int, 0, len(stopped))
	for pid := range stopped {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		_ = syscall.Kill(pid, syscall.SIGCONT)
		pids = append(pids, pid)
	}
	_ = syscall.Kill(-p.Pid, syscall.SIGKILL)
	return pids
}

// descendants lists the processes below root from ps, which Linux and macOS
// both provide.
func descendants(root int) []int {
	out, err := exec.Command("ps", "-A", "-o", "pid=", "-o", "ppid=").Output()
	if err != nil {
		return nil
	}
	children := map[int][]int{}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		if err1 == nil && err2 == nil {
			children[ppid] = append(children[ppid], pid)
		}
	}
	var tree []int
	queue := []int{root}
	for len(queue) > 0 {
		next := queue[0]
		queue = queue[1:]
		for _, c := range children[next] {
			tree = append(tree, c)
			queue = append(queue, c)
		}
	}
	return tree
}

// alive reports whether pid still runs. A zombie, waiting for its parent or
// init to reap it, does not.
func alive(pid int) bool {
	if err := syscall.Kill(pid, 0); err != nil && !errors.Is(err, syscall.EPERM) {
		return false
	}
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return false
	}
	state := bytes.TrimSpace(out)
	return len(state) > 0 && state[0] != 'Z'
}
