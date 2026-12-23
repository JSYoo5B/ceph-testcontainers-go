//go:build all || integration

package rgw_test

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// pollTimingQualifiedReleases are the radosgw releases that the incremental
// startup timing profile is qualified for.
var pollTimingQualifiedReleases = map[string]bool{"19.2.7": true, "20.2.4": true, "20.2.5": true, "21.2.1": true}

// pollTimingProfileOutcome judges what Run answered for the incremental
// startup timing profile. gatewayRelease is what the radosgw binary of the
// selected gateway image reports: the profile is gated on that binary, so
// neither the cluster's release nor an image name takes part. On a
// qualified release Run must succeed. On any other release Run must refuse,
// naming the profile's qualification and the release it observed, which must
// be the gateway's; refused is then true and the caller ends the test as
// passed. Every other answer is a problem: a refusal of a qualified
// release, a refusal that names another release than the gateway's, another
// error, and above all a success on a release the profile is not qualified
// for.
func pollTimingProfileOutcome(gatewayRelease string, err error) (refused bool, problem error) {
	if gatewayRelease == "" {
		return false, errors.New("the gateway's radosgw release was not observed")
	}
	if pollTimingQualifiedReleases[gatewayRelease] {
		if err != nil {
			return false, fmt.Errorf("startup timing profile on the qualified radosgw %s: %w", gatewayRelease, err)
		}
		return false, nil
	}
	if err == nil {
		return false, fmt.Errorf("Run accepted the startup timing profile on radosgw %s, which it is not qualified for", gatewayRelease)
	}
	var op *ceph.OperationError
	want := ceph.ErrNotImplemented
	major, _, _ := strings.Cut(gatewayRelease, ".")
	if n, e := strconv.Atoi(major); e == nil && n < 18 {
		want = ceph.ErrUnsupported
	}
	if !errors.As(err, &op) || op.Kind != want || op.Version != gatewayRelease || !strings.HasPrefix(op.Target, "rgw.") || op.Target == "rgw." {
		return false, fmt.Errorf("startup timing profile on the unqualified radosgw %s failed otherwise than by its refusal: %w", gatewayRelease, err)
	}
	return true, nil
}
