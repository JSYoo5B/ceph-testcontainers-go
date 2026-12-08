package harness

// The private constant is replaceable only along the fallback path.
const defaultImage = "ghcr.io/example-org/ceph@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func IntegrationImage() string { return defaultImage }

func ExplicitImage() string { return defaultImage }
