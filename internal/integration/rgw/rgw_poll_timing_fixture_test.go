//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package rgw_test

import (
	"errors"
	"fmt"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestPollTimingProfileOutcomeFollowsTheGatewayBinary(t *testing.T) {
	refusal := func(observed string) error {
		kind := ceph.ErrNotImplemented
		if observed == "17.2.8" {
			kind = ceph.ErrUnsupported
		}
		return fmt.Errorf("verify RGW zone timing: %w", &ceph.OperationError{Kind: kind, Target: "rgw.west", Version: observed})
	}
	for name, test := range map[string]struct {
		gateway string
		err     error
		refused bool
		problem bool
	}{
		"Quincy":                                    {gateway: "17.2.8", err: refusal("17.2.8"), refused: true},
		"wrong kind":                                {gateway: "17.2.8", err: &ceph.OperationError{Kind: ceph.ErrNotImplemented, Target: "rgw.west", Version: "17.2.8"}, problem: true},
		"qualified gateway accepted":                {gateway: "20.2.4"},
		"qualified gateway refused":                 {gateway: "20.2.4", err: refusal("20.2.4"), problem: true},
		"qualified gateway, other error":            {gateway: "20.2.4", err: errors.New("run RGW zone source: boom"), problem: true},
		"later qualified patch accepted":            {gateway: "20.2.5"},
		"19.2.7":                                    {gateway: "19.2.7"},
		"21.2.1":                                    {gateway: "21.2.1"},
		"later qualified patch refused":             {gateway: "20.2.5", err: refusal("20.2.5"), problem: true},
		"earlier unqualified patch refused":         {gateway: "20.2.3", err: refusal("20.2.3"), refused: true},
		"unqualified gateway refused":               {gateway: "19.2.5", err: refusal("19.2.5"), refused: true},
		"newer unqualified gateway refused":         {gateway: "21.2.0", err: refusal("21.2.0"), refused: true},
		"unqualified gateway accepted":              {gateway: "19.2.5", problem: true},
		"refusal names another release":             {gateway: "19.2.5", err: refusal("21.2.0"), problem: true},
		"refusal names the cluster, not the binary": {gateway: "19.2.5", err: refusal("20.2.4"), problem: true},
		"unqualified gateway, other error":          {gateway: "19.2.5", err: errors.New("run RGW zone source: boom"), problem: true},
		"patch of the qualified minor":              {gateway: "20.2.40", err: refusal("20.2.4"), problem: true},
		"release not observed":                      {gateway: "", err: refusal(""), problem: true},
	} {
		t.Run(name, func(t *testing.T) {
			refused, problem := pollTimingProfileOutcome(test.gateway, test.err)
			if refused != test.refused || (problem != nil) != test.problem {
				t.Fatalf("outcome(%q, %v) = refused %t, problem %v", test.gateway, test.err, refused, problem)
			}
			if refused && problem != nil {
				t.Fatal("a refusal that is a problem")
			}
		})
	}
}
