package preflight

import (
	"context"
	"fmt"

	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
)

// imageClient is the part of the Docker client that provides a helper's
// image.
//
//testdouble:dependency-port
type imageClient interface {
	ImageInspect(ctx context.Context, image string, opts ...mobycl.ImageInspectOption) (mobycl.ImageInspectResult, error)
	ImagePull(ctx context.Context, image string, opts mobycl.ImagePullOptions) (mobycl.ImagePullResponse, error)
}

// pullError is a helper image that the engine could not provide. It fails
// before any container is created, so a refusal in it, such as a registry
// that denies the pull, is the image's and proves nothing about the
// configuration of the helper.
type pullError struct{ err error }

func (e *pullError) Error() string { return fmt.Sprintf("provide the helper image: %v", e.err) }
func (e *pullError) Unwrap() error { return e.err }

// pullImage makes image present on the engine, pulling it when the engine
// lacks it, so that a helper's start that follows creates and starts a
// container only. Every failure is a *pullError.
func pullImage(ctx context.Context, docker imageClient, image string) error {
	_, err := docker.ImageInspect(ctx, image)
	switch {
	case err == nil:
		return nil
	case !errdefs.IsNotFound(err):
		return &pullError{err}
	}
	response, err := docker.ImagePull(ctx, image, mobycl.ImagePullOptions{})
	if err != nil {
		return &pullError{err}
	}
	defer func() { _ = response.Close() }()
	if err := response.Wait(ctx); err != nil {
		return &pullError{err}
	}
	if _, err := docker.ImageInspect(ctx, image); err != nil {
		return &pullError{err}
	}
	return nil
}
