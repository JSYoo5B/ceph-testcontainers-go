package harness

import "example.com/images/lib"

// The private constant is replaceable only along the fallback path.
const defaultImage = lib.Published

func IntegrationImage() string { return defaultImage }

func ExplicitImage() string { return defaultImage }
