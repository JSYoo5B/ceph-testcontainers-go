package multisite

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

func TestDestinationGatewayImageIsCheckedAgainstEachCluster(t *testing.T) {
	cluster := func(essential, gateway string) *ceph.Container {
		return testhelper.TestCluster(nil, testhelper.TestConfig{Images: &ceph.ImageSet{Essential: essential, Client: essential, RGW: gateway}})
	}
	split, aggregate, other := cluster("essential:1", "rgw:1"), cluster("all:2", "all:2"), cluster("all:2", "rgw:1")
	for name, test := range map[string]struct {
		override            string
		source, destination *ceph.Container
		want, refused       string
	}{
		"unset":                         {source: split, destination: split, want: "rgw:1"},
		"equal":                         {override: "rgw:1", source: split, destination: split, want: "rgw:1"},
		"aggregate":                     {override: "all:2", source: split, destination: aggregate, want: "all:2"},
		"custom tag":                    {override: "custom:3", source: split, destination: split, want: "custom:3"},
		"blank":                         {override: " ", source: split, destination: split, refused: "must not be blank"},
		"essential":                     {override: "essential:1", source: split, destination: split, refused: "not its rgw image"},
		"role differs between clusters": {override: "all:2", source: other, destination: aggregate, refused: "not its rgw image"},
	} {
		image, err := rgwDestinationGatewayImage(test.override, "rgw:1", []ZoneConfig{{Cluster: test.source}, {Cluster: test.destination}})
		if test.refused != "" {
			if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), test.refused) {
				t.Errorf("%s: %q, %v", name, image, err)
			}
		} else if err != nil || image != test.want {
			t.Errorf("%s: %q, %v", name, image, err)
		}
	}
}

// The override reaches only the pair's second gateway: a topology has none,
// and the setup image stays its own setting.
func TestDestinationGatewayImageStaysApartFromTheSetupImage(t *testing.T) {
	spec, err := pairSpec(Config{DestinationGatewayImage: "gateway:2"}, "abc")
	if err != nil || spec.destinationGatewayImage != "gateway:2" || spec.SetupImage != "" {
		t.Fatalf("pair with a gateway image: %+v, %v", spec, err)
	}
	spec, err = pairSpec(Config{SetupImage: "setup:1"}, "abc")
	if err != nil || spec.destinationGatewayImage != "" || spec.SetupImage != "setup:1" {
		t.Fatalf("pair with a setup image: %+v, %v", spec, err)
	}
}
