package rbd

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/fixturesize"
	"github.com/testcontainers/testcontainers-go"
)

func init() { fixturesize.RBD = func() testcontainers.ContainerCustomizer { return defaultPool() } }
