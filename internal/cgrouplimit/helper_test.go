package cgrouplimit

import (
	"errors"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func TestStartResultPreservesOnlyCreatedHelpers(t *testing.T) {
	failed := errors.New("failed start")
	for _, created := range []*testcontainers.DockerContainer{nil, {}} {
		got, err := startResult(t.Context(), "limit", created, failed)
		if !errors.Is(err, failed) || (created == nil && got != nil) || (created != nil && got != created) {
			t.Fatalf("created %p, got %T, error %v", created, got, err)
		}
	}
}
