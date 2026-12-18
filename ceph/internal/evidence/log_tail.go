package evidence

import (
	"context"
	"errors"
	"strconv"

	mobycl "github.com/moby/moby/client"
)

// LogTailDocker is the part of the Docker client that reads a container's
// log.
type LogTailDocker interface {
	ContainerLogs(context.Context, string, mobycl.ContainerLogsOptions) (mobycl.ContainerLogsResult, error)
}

// ReadLogTail reads the last lines lines of the log of container id, both
// streams, and keeps their newest limit bytes. tty says whether the
// container has a TTY, whose log is not multiplexed. It returns the text,
// whether bytes were dropped to fit limit, and the error of the read, joined
// with ctx's when ctx ended; the text read before an error is kept. The text
// is neither redacted nor checked for UTF-8.
func ReadLogTail(ctx context.Context, docker LogTailDocker, id string, tty bool, lines, limit int) (string, bool, error) {
	reader, err := docker.ContainerLogs(ctx, id, mobycl.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Tail: strconv.Itoa(lines)})
	if err != nil {
		return "", false, err
	}
	defer func() { _ = reader.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = reader.Close() })
	defer stop()
	tail := &logTail{limit: limit}
	err = DemuxLogs(reader, tty, tail, tail)
	return string(tail.data), tail.truncated, errors.Join(err, ctx.Err())
}

// logTail keeps the newest limit bytes written to it.
type logTail struct {
	data      []byte
	limit     int
	truncated bool
}

func (tail *logTail) Write(data []byte) (int, error) {
	n := len(data)
	if len(tail.data)+n > tail.limit {
		tail.truncated = true
	}
	if n >= tail.limit {
		tail.data = append(tail.data[:0], data[n-tail.limit:]...)
	} else {
		if excess := len(tail.data) + n - tail.limit; excess > 0 {
			tail.data = append(tail.data[:0], tail.data[excess:]...)
		}
		tail.data = append(tail.data, data...)
	}
	return n, nil
}
