package kernelowner

import "testing"

// waitChild forks a child that runs body, whose os.write(w, ...) answers,
// and prepares what the cases of TestWaitChild share.
const waitChild = `
real_sleep, real_kill, real_clock = time.sleep, os.kill, time.monotonic

def fork(body):
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        try:
            os.close(r)
            body(w)
        finally:
            os._exit(0)
    os.close(w)
    return pid, r

def closed(fd):
    try:
        os.fstat(fd)
    except OSError as e:
        return e.errno == errno.EBADF
    return False

def reaped(pid):
    try:
        os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        return True
    return False

def stall(w):
    while True:
        signal.pause()
`

// TestWaitChild covers each result of wait_child. Every case closes the
// pipe.
func TestWaitChild(t *testing.T) {
	for name, code := range map[string]string{
		// The child answers only after the parent waits for it. The parent
		// may sleep for the child's exit, but not before it has the answer.
		"answer": `
answered = []
real_read = os.read
def read_answer(*args):
    data = real_read(*args)
    answered.append(data)
    return data
def sleep(seconds):
    assert answered, "slept before the child answered"
    real_sleep(seconds)
def body(w):
    real_sleep(0.05)
    os.write(w, b"16")
pid, r = fork(body)
os.read, time.sleep = read_answer, sleep
assert wait_child(pid, r, 20) == ("exited", 16)
assert closed(r) and reaped(pid)
`,
		"no answer": `
pid, r = fork(lambda w: None)
assert wait_child(pid, r, 20) == ("exited", errno.EIO)
assert closed(r) and reaped(pid)
`,
		"killed": `
pid, r = fork(stall)
assert wait_child(pid, r, 0.1) == ("timeout", None)
assert closed(r) and reaped(pid)
`,
		// A kill that does not end the child, as in an uninterruptible
		// kernel call, with a clock that only sleeping advances further.
		"pending": `
slept = []
def sleep(seconds):
    slept.append(seconds)
time.sleep, time.monotonic = sleep, lambda: real_clock() + sum(slept)
os.kill = lambda *_: None
pid, r = fork(stall)
how = wait_child(pid, r, 0.1)
real_kill(pid, signal.SIGKILL)
assert how == ("pending", None), how
assert 9 < sum(slept) < 11, sum(slept)
assert closed(r)
`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			newEngine(t).exercise(t, waitChild+code)
		})
	}
}
