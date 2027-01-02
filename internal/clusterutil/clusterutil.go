// Package clusterutil holds small helpers that the cluster implementation and
// the service packages share: context-bounded locks, polling, operation
// errors without native output, keyring parsing, readiness waits, checks of
// image references and daemon versions, bounded reads, files to copy into a
// container and the owner label. It depends on neither of them.
package clusterutil

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/testcontainers/testcontainers-go"
)

// OwnerLabel is the label whose value is the owner ID of the cluster that
// created a container. Terminate removes the containers that carry it, also
// those whose creation reply was lost.
const OwnerLabel = "org.testcontainers.ceph.cluster"

// Poll calls check every half second until it reports success without an
// error or ctx ends. The last error joins the context's error. A check that
// the end of ctx interrupted does not replace the failure of an earlier one.
func Poll(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var last error
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(err, last)
		}
		ok, err := check()
		if err != nil && (last == nil || ctx.Err() == nil || !errors.Is(err, ctx.Err())) {
			last = err
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(err, last)
		}
		if ok && err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-ticker.C:
		}
	}
}

// OperationError names a failed native operation without its output, which
// can contain secrets. It keeps the caller's context error and a native
// cancellation or deadline as causes, and the classification of native
// without its output.
func OperationError(ctx context.Context, operation string, native error) error {
	causes := []error{errors.New(operation)}
	contextErr := ctx.Err()
	if contextErr != nil {
		causes = append(causes, contextErr)
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(native, cause) && !errors.Is(contextErr, cause) {
			causes = append(causes, cause)
		}
	}
	return Quiet(errors.Join(causes...), native)
}

// Quiet returns visible, keeping the classification of native without its
// output. Package ceph registers the function that does so in
// internal/hookreg. Without package ceph in the binary it returns visible
// unchanged, and the error then has no category.
func Quiet(visible, native error) error {
	if hookreg.Quiet == nil {
		return visible
	}
	return hookreg.Quiet(visible, native)
}

// TextFile returns data as a file to copy into a container.
func TextFile(path string, data []byte, mode int64) testcontainers.ContainerFile {
	return testcontainers.ContainerFile{Reader: bytes.NewReader(data), ContainerFilePath: path, FileMode: mode}
}
