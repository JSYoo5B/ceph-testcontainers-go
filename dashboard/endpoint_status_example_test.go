package dashboard_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/dashboard"
)

// A restarted manager can answer at the same address. Compare the name
// and native GID from each successful EndpointStatus call on one cluster.
func ExampleEndpointStatus() {
	const url = "https://dashboard.test:8443/"
	before := dashboard.EndpointStatus{ActiveName: "a", ActiveGID: 7, AdvertisedURL: url}
	after := dashboard.EndpointStatus{ActiveName: "a", ActiveGID: 12, AdvertisedURL: url}
	fmt.Println("same address:", before.AdvertisedURL == after.AdvertisedURL)
	fmt.Println("same registration:", before.ActiveName == after.ActiveName && before.ActiveGID == after.ActiveGID)
	// Output:
	// same address: true
	// same registration: false
}
