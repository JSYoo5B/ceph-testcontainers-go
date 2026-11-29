package naming

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

// Each site that reads a UUID names one rule. The table pins, for every
// rule, the expression its sites wrote out before they shared ParseUUID, so
// a site keeps its verdict for each spelling.
func TestUUIDRulesKeepTheVerdictsOfTheirSites(t *testing.T) {
	const valid = "6f1b2c50-8b39-4c39-a0b1-6d4f55e1a3c2"
	inputs := []string{
		valid,
		strings.ToUpper(valid),
		"{" + valid + "}",
		"urn:uuid:" + valid,
		strings.ReplaceAll(valid, "-", ""),
		uuid.Nil.String(),
		"",
		"not-a-uuid",
		valid + " ",
	}
	for _, site := range []struct {
		sites string
		rule  UUIDRule
		old   func(string) bool
	}{
		{
			sites: "ceph.conf FSID, observation session, foreign FSID, MON and MGR watch FSID, cephfs cold FSID, cephfs/mirror peer and scope IDs",
			rule:  CanonicalUUID,
			old: func(s string) bool {
				parsed, err := uuid.Parse(s)
				return err == nil && parsed != uuid.Nil && parsed.String() == s
			},
		},
		{
			sites: "cephfs/mirror destination and bootstrap FSID, rbd/mirror Ceph 19 mirror UUID",
			rule:  CanonicalOrNilUUID,
			old: func(s string) bool {
				parsed, err := uuid.Parse(s)
				return err == nil && parsed.String() == s
			},
		},
		{
			sites: "ceph/expect native identities, watch original FSID, OSD map FSID, OSD registration and native UUIDs",
			rule:  AnyNonNilUUID,
			old: func(s string) bool {
				parsed, err := uuid.Parse(s)
				return err == nil && parsed != uuid.Nil
			},
		},
	} {
		for _, input := range inputs {
			parsed, ok := ParseUUID(input, site.rule)
			if ok != site.old(input) || ValidUUID(input, site.rule) != ok {
				t.Errorf("%s: %q admitted = %v, the sites admitted %v", site.sites, input, ok, site.old(input))
			}
			if ok && parsed != uuid.MustParse(input) {
				t.Errorf("%s: %q parsed as %s", site.sites, input, parsed)
			}
			if !ok && parsed != uuid.Nil {
				t.Errorf("%s: a refused %q returned %s", site.sites, input, parsed)
			}
		}
	}
}
