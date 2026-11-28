package clusterutil

import (
	"fmt"
	"io"
)

// LimitError is the error of a ReadLimited input longer than its limit.
type LimitError struct{ Limit int }

func (e *LimitError) Error() string { return fmt.Sprintf("file exceeds %d bytes", e.Limit) }

// ReadLimited reads reader to its end, refusing more than limit bytes with a
// *LimitError. It reads at most limit+1 bytes.
func ReadLimited(reader io.Reader, limit int) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, &LimitError{Limit: limit}
	}
	return data, nil
}
