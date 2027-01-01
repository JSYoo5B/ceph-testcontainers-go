package preflight

import (
	"context"
	"errors"
	"fmt"

	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// imageClient is the part of the engine that provides a helper's image.
// PullImage is testcontainers' own pull, which a fixture's start uses too:
// it looks up the registry credentials of the image as that start does.
//
//testdouble:dependency-port
type imageClient interface {
	ImageInspect(ctx context.Context, image string, opts ...mobycl.ImageInspectOption) (mobycl.ImageInspectResult, error)
	PullImage(ctx context.Context, image string) error
}

// providerImages provides images through the testcontainers provider that
// selects this process's engine.
type providerImages struct {
	provider *testcontainers.DockerProvider
}

func (p providerImages) ImageInspect(ctx context.Context, image string, opts ...mobycl.ImageInspectOption) (mobycl.ImageInspectResult, error) {
	return p.provider.Client().ImageInspect(ctx, image, opts...)
}

func (p providerImages) PullImage(ctx context.Context, image string) error {
	return p.provider.PullImage(ctx, image)
}

// imageEngineError marks an engine failure before any helper configuration
// was submitted. Even a permission denial here says nothing about that configuration.
type imageEngineError struct{ err error }

func (e *imageEngineError) Error() string {
	return "access the image through the engine: " + e.err.Error()
}

func (e *imageEngineError) Unwrap() error { return e.err }

func providingImage(err error) bool {
	return errors.As(err, new(*pullError)) || errors.As(err, new(*imageEngineError))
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
// container only. Only a failed pull or a still absent image is a *pullError.
func pullImage(ctx context.Context, docker imageClient, image string) error {
	_, err := docker.ImageInspect(ctx, image)
	switch {
	case err == nil:
		return nil
	case !errdefs.IsNotFound(err):
		return &imageEngineError{err}
	}
	if err := docker.PullImage(ctx, image); err != nil {
		if mobycl.IsErrConnectionFailed(err) {
			return &imageEngineError{err}
		}
		return &pullError{err}
	}
	if _, err := docker.ImageInspect(ctx, image); err != nil {
		if !errdefs.IsNotFound(err) {
			return &imageEngineError{err}
		}
		return &pullError{err}
	}
	return nil
}
