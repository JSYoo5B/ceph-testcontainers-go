package ceph

import (
	"errors"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

// Every image reference field refuses a reference that Docker cannot parse
// before Run or the operation creates anything: Run is called with a canceled
// context, so an admitted configuration returns context.Canceled before any
// network exists, and a refused one returns ErrInvalidRequest.
func TestEveryImageFieldRefusesWhitespaceAndControlCharacters(t *testing.T) {
	runFields := map[string]func(string) []testcontainers.ContainerCustomizer{
		"ImageSet.Essential": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: img}))}
		},
		"ImageSet.Client": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: "core", Client: img}))}
		},
		"ImageSet.CephFS": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: "core", CephFS: img}))}
		},
		"ImageSet.RBDAux": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: "core", RBDAux: img}))}
		},
		"ImageSet.RGW": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: "core", RGW: img}))}
		},
		"ImageSet.MGR": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{Essential: "core", MGR: img}))}
		},
		"ImageSet.All": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithImageSet(ImageSet{All: img}))}
		},
		"ImageOptions.WithCephFSImage": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithCephFSImage(img))}
		},
		"ImageOptions.WithRGWImage": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithImageOptions(ImageOptions{}.WithRGWImage(img))}
		},
		"ZoneConfig.WithHelperImage": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithZoneConfig(regionalZones().WithHelperImage(img)), WithClusterConfig(regionalLayout("a", "a", "b"))}
		},
		"ClockConfig.WithHelperImage": func(img string) []testcontainers.ContainerCustomizer {
			return []testcontainers.ContainerCustomizer{WithClockConfig(ClockConfig{}.WithHelperImage(img))}
		},
	}
	operationFields := map[string]func(string) error{
		"DaemonOptions.WithImage": func(img string) error {
			_, err := resolveDaemonOptions([]DaemonOptions{DaemonOptions{}.WithImage(img)})
			return err
		},
		"OSDOptions.WithImage": func(img string) error {
			_, err := composeOSDOptions([]OSDOptions{OSDOptions{}.WithImage(img)})
			return err
		},
	}
	runImage := func(name string) string {
		if strings.HasPrefix(name, "ImageSet.") {
			return ""
		}
		return testImage
	}
	for _, image := range []string{"a b", "a\tb", "a\x01b", "a\x7fb", " core", "core\n"} {
		for name, opts := range runFields {
			t.Run(name+" "+image, func(t *testing.T) {
				_, err := admit(t, runImage(name), opts(image)...)
				wantRefused(t, err)
				if !strings.Contains(err.Error(), "whitespace or control characters") {
					t.Fatal(err)
				}
			})
		}
		for name, resolve := range operationFields {
			t.Run(name+" "+image, func(t *testing.T) {
				if err := resolve(image); !errors.Is(err, ErrInvalidRequest) {
					t.Fatalf("%s accepted %q: %v", name, image, err)
				}
			})
		}
	}
	// The same fields admit an ordinary reference.
	for name, opts := range runFields {
		t.Run(name+" valid", func(t *testing.T) {
			_, err := admit(t, runImage(name), opts("quay.io/ceph/ceph:v20.2.4")...)
			wantAdmitted(t, err)
		})
	}
	for name, resolve := range operationFields {
		if err := resolve("quay.io/ceph/ceph:v20.2.4"); err != nil {
			t.Fatalf("%s refused a valid reference: %v", name, err)
		}
	}
}
